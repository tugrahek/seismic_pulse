"""Phase 8e prep: the serve stage works from an explicit allowlist of the evidence run ids of the 14 days. The aborted run ids are reported separately ("aborted, ignored") and never
counted; an unknown run id of the experiment stops the stage. No cluster, nothing is run."""
import json
import os
import sys

import pytest

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "scripts"))
import p8_plan as pl  # noqa: E402
import p8_serve as sv  # noqa: E402

DAYS = sv.days()
LISTING = os.path.join(ROOT, "out", "p7g", "i-bounded-0715_seismic_after.txt")


def text(name):
    with open(os.path.join(ROOT, "scripts", name), encoding="utf-8") as f:
        return f.read().replace("\r\n", "\n")


def test_the_map_gives_each_of_the_14_days_exactly_one_live_and_one_bounded_run_id():
    got = sv.resolve()
    assert len(DAYS) == 14 and DAYS[0] == "2019-07-04" and DAYS[-1] == "2019-07-17" and len(got) == 14
    assert got["0704"] == ("p7-exp1b-0704-live", "p7-exp1b-0704-bounded") and got["0706"] == ("p7-exp1b-0706-live", "p7-exp1b-0706-bounded")
    assert got["0707"] == ("p7-exp1c-0707-live", "p7-exp1c-0707-bounded")
    assert got["0708"] == ("p8-0708-live", "p8-0708-bounded") and got["0713"] == ("p8-0713-live", "p8-0713-bounded")
    assert got["0714"] == ("p8-0714-live", "p8b-0714-bounded")           # the bounded run of 07-14 is the rerun
    assert got["0715"] == ("p8b-0715-live", "p8b-0715-bounded")           # the whole day is the rerun
    assert got["0716"] == ("p8-0716-live", "p8-0716-bounded") and got["0717"] == ("p8-0717-live", "p8-0717-bounded")
    ids = [r for pair in got.values() for r in pair]
    assert len(ids) == 28 and len(set(ids)) == 28
    assert all(r.endswith("-live") for r, _ in got.values()) and all(b.endswith("-bounded") for _, b in got.values())


def test_the_range_of_the_serve_map_is_gone_and_the_entries_are_explicit():
    assert "2019-07-08..2019-07-17" not in sv.EVIDENCE_MAP
    assert sv.EVIDENCE_MAP.count("2019-07-14") == 2 and "2019-07-14:bounded=p8b-" in sv.EVIDENCE_MAP and "2019-07-15=p8b-" in sv.EVIDENCE_MAP
    m = pl.parse_prefix_map(sv.EVIDENCE_MAP)
    assert [m[pl.mmdd(d)] for d in DAYS] == ["p7-exp1b-"] * 3 + ["p7-exp1c-"] + ["p8-"] * 6 + ["p8-", "p8b-", "p8-", "p8-"]
    assert pl.parse_bounded_overrides(sv.EVIDENCE_MAP) == {"0714": "p8b-"}
    assert pl.prefixes(m, sv.UC3_PREFIX, pl.parse_bounded_overrides(sv.EVIDENCE_MAP)) == ["p7-exp1b-", "p7-exp1c-", "p8-", "p8b-"]
    assert pl.like_condition(["p7-exp1b-", "p7-exp1c-", "p8-", "p8b-"]).count("LIKE") == 4


def test_the_allowlist_has_30_evidence_ids_and_no_aborted_id():
    allow = sv.allowlist()
    assert len(allow) == 30 and allow[-2:] == ["p7-exp1c-uc3-live", "p7-exp1c-uc3-bounded"]
    assert not set(allow) & set(sv.ABORTED)
    assert set(sv.ABORTED) == {"p6-lat-m64-a", "p7-exp1-0704-live", "p7-exp1-0704-bounded", "p7-exp1b-0707-live", "p8-0714-bounded", "p8-0715-live"}
    for aborted, replacement in sv.ABORTED.items():
        assert replacement in allow or aborted == "p6-lat-m64-a"                    # every aborted id of the 14 days has its replacement in the allowlist
    with pytest.raises(ValueError):                                                 # a map that would count an aborted run as evidence is refused
        sv.allowlist(sv.EVIDENCE_MAP.replace("2019-07-15=p8b-", "2019-07-15=p8-"))
    with pytest.raises(ValueError):
        sv.allowlist(sv.EVIDENCE_MAP.replace(",2019-07-14:bounded=p8b-", ""))


def test_an_aborted_id_is_ignored_and_never_counted_and_an_unknown_id_fails():
    counts = {"p8-0713-live": 100, "p8b-0714-bounded": 50, "p8-0714-bounded": 40, "p8-0715-live": 30, "p7-exp1b-0707-live": 20, "p2-uc1-live": 7}
    r = sv.classify(counts)
    assert r["ok"] and r["evidence"] == {"p8-0713-live": 100, "p8b-0714-bounded": 50}
    assert r["aborted, ignored"] == {"p7-exp1b-0707-live": 20, "p8-0714-bounded": 40, "p8-0715-live": 30} and r["other"] == {"p2-uc1-live": 7} and r["UNKNOWN"] == {}
    for unknown in ("p8-0718-live", "p8b-0716-live", "p8-0716-bounded2", "p7-exp1b-0708-live"):
        r = sv.classify({**counts, unknown: 3})
        assert not r["ok"] and r["UNKNOWN"] == {unknown: 3}, unknown


def test_the_command_line_fails_on_an_unknown_id_in_hive_output_and_in_an_export(tmp_path, capsys):
    tsv = tmp_path / "q.tsv"
    tsv.write_text("hive> SELECT\nrun_id\t_c1\np8-0716-live\t10\np8-0714-bounded\t4\np8-9999-live\t1\n")
    assert sv.main(["p8_serve.py", "classify", "--hive", str(tsv)]) == 1
    out = json.loads(capsys.readouterr().out)
    assert out["UNKNOWN"] == {"p8-9999-live": 1} and out["aborted, ignored"] == {"p8-0714-bounded": 4} and out["evidence"] == {"p8-0716-live": 10}
    tsv.write_text("p8-0716-live\t10\np8-0714-bounded\t4\n")
    assert sv.main(["p8_serve.py", "classify", "--hive", str(tsv)]) == 0
    capsys.readouterr()
    d = tmp_path / "export" / "live" / "triggers_avro" / "dt=2019-07-16"
    d.mkdir(parents=True)
    for n in ("part-p8-0716-live-b000001.avro", "part-p8-0715-live-b000001.avro", "part-p8-0716-live-s20261222T1.avro"):
        (d / n).write_bytes(b"")
    assert sv.export_run_ids(str(tmp_path / "export")) == {"p8-0716-live": 2, "p8-0715-live": 1}
    assert sv.main(["p8_serve.py", "scan-export", "--export", str(tmp_path / "export")]) == 0
    capsys.readouterr()
    (d / "part-p8-0720-live-b000001.avro").write_bytes(b"")
    assert sv.main(["p8_serve.py", "scan-export", "--export", str(tmp_path / "export")]) == 1
    assert "p8-0720-live" in capsys.readouterr().out


def test_require_refuses_an_aborted_or_unknown_id(capsys):
    ok = ",".join(sv.allowlist())
    assert sv.main(["p8_serve.py", "require", "--ids", ok]) == 0
    capsys.readouterr()
    assert sv.main(["p8_serve.py", "require", "--ids", "p8-0716-live,p8-0715-live"]) == 1
    assert json.loads(capsys.readouterr().out)["not_in_allowlist"] == ["p8-0715-live"]
    assert sv.main(["p8_serve.py", "require", "--ids", "p8-0716-live,p8-0716-wrong"]) == 1


def test_the_serve_stage_calls_the_allowlist_checks_and_keeps_its_old_lines():
    t = text("p7g.ps1")
    assert '$groups[$m] = @("$dp$m-live", "$dp$m-bounded")' in t and 'if ($dayPrefix.ContainsKey("$m`:bounded"))' in t                       # as they were
    assert "scripts\\p8_serve.py require --ids ($allIds -join ',')" in t and "scripts\\p8_serve.py scan-export --export $seismicExport" in t
    assert t.index("p8_serve.py require") < t.index("$o = & $py -B scripts\\p7g_subset.py") < t.index("p8_serve.py classify")      # before the subsets are made and before any count
    assert "Stop-All \"a run id of the serve stage is not in the allowlist" in t and "neither evidence nor aborted" in t
    assert t.count("p8_serve.py classify --hive") == 1 and "Say \"run ids in Hive $($s.k) (rows; aborted ids are ignored, not counted)" in t


@pytest.mark.skipif(not os.path.exists(LISTING), reason="the listing after block i is local (out/p7g)")
def test_against_the_real_listing_every_evidence_id_has_its_row_and_every_run_id_of_the_experiment_is_classified():
    ids, with_row = {}, set()
    for ln in open(LISTING, encoding="utf-8", errors="replace"):
        ln = ln.rstrip("\r\n")
        if ln.startswith("== checksums"):
            break
        if not ln.startswith("-"):
            continue
        p = ln.split()[-1]
        m = sv.PART.match(p.rsplit("/", 1)[1])
        if m:
            ids[m.group(1)] = ids.get(m.group(1), 0) + 1
            if "/experiment_runs/" in p:
                with_row.add(m.group(1))
    r = sv.classify(ids)
    assert r["ok"] and r["UNKNOWN"] == {}
    missing = set(sv.allowlist()) - set(r["evidence"])                                                                    # before block B4 the days 07-16 and 07-17 are not in /seismic yet
    assert missing in (set(), {"p8-0716-live", "p8-0716-bounded", "p8-0717-live", "p8-0717-bounded"})
    assert set(r["evidence"]) <= set(sv.allowlist()) and set(r["evidence"]) <= with_row                                   # each evidence id has its experiment_runs row
    assert r["aborted, ignored"] == {"p7-exp1-0704-bounded": 118, "p7-exp1-0704-live": 518, "p7-exp1b-0707-live": 281, "p8-0714-bounded": 140, "p8-0715-live": 458}
    assert not set(r["aborted, ignored"]) & with_row                                                                       # none of them has a row
