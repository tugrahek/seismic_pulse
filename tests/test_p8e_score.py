"""Phase 8e prep: the new switches of the serve stage (scripts/p7g.ps1: -ExportTimeoutSec, -SkipScorer, -ExportName; defaults unchanged) and the host-side scoring and the derived
14-day set (scripts/p8e_score.py). No cluster; the scorer of the tests is a stub, the course scorer is never edited."""
import json
import os
import shutil
import subprocess
import sys

import pytest

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "scripts"))
import p8_serve as sv  # noqa: E402
import p8e_score as sc  # noqa: E402

LIVE = {m: ids[0] for m, ids in sv.resolve().items()}
BOUNDED = {m: ids[1] for m, ids in sv.resolve().items()}


def text(name):
    with open(os.path.join(ROOT, "scripts", name), encoding="utf-8") as f:
        return f.read().replace("\r\n", "\n")


# ---------------------------------------------------------------------------------------------------- p7g.ps1
def test_defaults_of_the_serve_stage_are_unchanged_when_the_new_switches_are_not_given():
    t = text("p7g.ps1")
    assert "[int]$ExportTimeoutSec = 2400, [switch]$SkipScorer, [string]$ExportName = '', [switch]$Tiebreak, [double]$MinFreeGB = 0)" in t           # 2400 = the default of Export-Guarded; the old end of the list is as it was
    assert "[int]$TimeoutSec = 2400" in text("p7f-guard.ps1")
    assert "$exp = if ($smoke) { \"p7g-smk-$Tag\" } else { 'p7g-exp1' }" in t and "if ($RunPrefix -and -not $smoke) { $exp = 'p7g-' + $RunPrefix.TrimEnd('-') }" in t
    assert t.index("if ($RunPrefix -and -not $smoke)") < t.index("if ($ExportName) { $exp = $ExportName }")      # a given name wins, nothing else changes
    assert "'serve' { (Get-SamplerSeconds 'serve') + 3600 + [math]::Max(0, $ExportTimeoutSec - 2400) }" in t       # +0 s at the default
    # the old lines of the stage are as they were
    assert "$json = & $py -B course-assets-v1\\scorer\\scorer.py --export \"$subRoot\\$g\\seismic\" --assets course-assets-v1\\data --run-id $r --uc $ucs @win" in t
    assert "Start-Sampler 'serve' '' (Get-SamplerSeconds 'serve')" in t and "$seismicExport = \"out\\export\\$exp\\seismic\"" in t
    assert "[IO.File]::WriteAllText((Join-Path $root \"out\\p7g\\$Tag-scorer_$r.json\")" in t
    assert "& \"$PSScriptRoot\\compose.ps1\" stop *> \"$log`_compose_stop.txt\"" in t and "compose.ps1\" down" not in t


def test_the_export_timeout_is_passed_to_the_guarded_export_and_the_vm_sampler_is_lengthened_by_the_same_time():
    t = text("p7g.ps1")
    assert "Export-Guarded -Path $outRoot -Name $exp -TimeoutSec $ExportTimeoutSec" in t and t.count("Export-Guarded -Path") == 2      # the second one is the diag, untouched
    assert "Export-Guarded -Path \"$diagRoot/seismic\" -Name \"p7g-diag-$tp-$Label\"" in t
    # 5400 s: the VM sampler (7,800 s by default) covers the longer export: 4,200 + 3,600 + 3,000 = 10,800 s
    assert 4200 + 3600 + max(0, 5400 - 2400) == 10800 and 4200 + 3600 + max(0, 2400 - 2400) == 7800
    # the container sampler of the stage starts after the export and covers the Hive stage (4,200 s) as before
    assert t.index("Export-Guarded -Path $outRoot") < t.index("Start-Sampler 'serve'")
    assert "Get-SamplerSeconds" in text("p7f-guard.ps1") and "'serve' { 3600 }" in text("p7f-guard.ps1")


def test_skip_scorer_ends_the_stage_after_hive_and_reconcile():
    t = text("p7g.ps1")
    assert "if ($SkipScorer) { Say 'the course scorer is not run in this session (-SkipScorer)" in t
    assert "foreach ($g in @($groups.Keys | Where-Object { -not $SkipScorer })) {" in t
    assert "if ($smoke -and -not $SkipScorer) {" in t                                  # the smoke compares scorer files: not without them
    assert t.index("src\\replay\\reconcile.py") < t.index("-not $SkipScorer }")        # reconcile stays in the session
    assert t.index("Start-Hive\n") < t.index("src\\replay\\reconcile.py")
    assert "Stop-VmMon" in t and "compose.ps1\" stop" in t                            # the session still ends with compose stop


def test_export_name_must_be_new_and_old_exports_are_never_deleted():
    t = text("p7g.ps1")
    guard = 'if ($ExportName -and $Kind -eq \'serve\' -and -not $SkipExport) {'
    assert guard in t and "use a new -ExportName (an old export is never deleted)" in t
    assert t.index(guard) < t.index("& \"$PSScriptRoot\\compose.ps1\" start namenode datanode kafka")      # before anything is started
    assert "Remove-Item" not in t.split(guard)[1].split("Check-Rules 'before'")[0]
    export_dir = os.path.join(ROOT, "out", "export")
    names = os.listdir(export_dir) if os.path.isdir(export_dir) else []
    for new in ("p8e-k", "p8e-k-sub"):                                   # the names of the serve of tag k collide with no folder of 7g or any earlier phase
        assert new not in names
    assert not any(n.startswith("p8e-") for n in names) or not os.path.isdir(export_dir)
    assert "p7g-exp1" != "p8e-k" and "p7g-exp1-sub" != "p8e-k-sub"


@pytest.mark.skipif(shutil.which("powershell") is None, reason="Windows PowerShell")
def test_p7g_parses():
    cmd = "$e=$null; [void][System.Management.Automation.Language.Parser]::ParseFile('%s',[ref]$null,[ref]$e); $e.Count" % os.path.join(ROOT, "scripts", "p7g.ps1")
    out = subprocess.run(["powershell", "-NoProfile", "-Command", cmd], capture_output=True, text=True, timeout=120)
    assert out.stdout.strip() == "0", out.stdout + out.stderr


# ---------------------------------------------------------------------------------------------------- p8e_score.py: ids, jobs, the pool
def test_aborted_and_unknown_ids_fail_and_only_per_day_evidence_ids_are_scored():
    sc.check_ids(list(LIVE.values()) + list(BOUNDED.values()))
    for bad in ("p8-0715-live", "p8-0714-bounded", "p7-exp1b-0707-live", "p8-0720-live", "p8-0716-liv", "p7-exp1c-uc3-live", "p9-0716-live"):
        with pytest.raises(ValueError):
            sc.check_ids(["p8-0716-live", bad])
    assert sc.main(["p8e_score.py", "score", "--sub-root", "x", "--out-dir", "y", "--ids", "p8-0715-live"]) == 2          # nothing is started
    assert sc.window("0716") == ("2019-07-16T00:00:00Z", "2019-07-17T00:00:00Z") and sc.window("0717")[1] == "2019-07-18T00:00:00Z"
    assert (sc.AGG_START, sc.AGG_END, sc.UCS) == ("2019-07-04T00:00:00Z", "2019-07-18T00:00:00Z", "1,2,4")


def _valid(path, run_id, start, end):
    with open(path, "w", encoding="utf-8") as f:
        json.dump({"run_id": run_id, "window": [start, end], "scorer_version": "1.0.0", "uc1": {}, "uc2": {}, "uc4": {}}, f)


def test_jobs_use_the_unmodified_course_scorer_and_a_finished_valid_json_is_not_computed_again(tmp_path):
    ids = ["p8-0716-live", "p8-0717-live", "p8-0716-bounded"]
    s16, e16 = sc.window("0716")
    _valid(tmp_path / "scorer_p8-0716-live.json", "p8-0716-live", s16, e16)                       # finished
    (tmp_path / "scorer_p8-0717-live.json").write_text('{"run_id": "p8-0717-live", "uc1"', encoding="utf-8")      # cut off: computed again
    todo, skipped = sc.build_jobs("sub", str(tmp_path), ids, "agg", "python")
    assert [j["run_id"] for j in skipped] == ["p8-0716-live"] and [j["run_id"] for j in todo] == [sc.AGG_ID, "p8-0717-live", "p8-0716-bounded"]     # the aggregate first
    j = todo[1]
    assert j["cmd"][1:] == ["-B", sc.SCORER, "--export", os.path.abspath(os.path.join("sub", "0717", "seismic")), "--assets", sc.ASSETS, "--run-id", "p8-0717-live",
                            "--uc", "1,2,4", "--start", "2019-07-17T00:00:00Z", "--end", "2019-07-18T00:00:00Z"]
    assert sc.SCORER == os.path.join("course-assets-v1", "scorer", "scorer.py")
    a = todo[0]
    assert a["derived"] and a["cmd"][-4:] == ["--start", "2019-07-04T00:00:00Z", "--end", "2019-07-18T00:00:00Z"] and a["cmd"][a["cmd"].index("--uc") + 1] == "1,2,4"
    wrong = tmp_path / "scorer_p8-0717-live.json"                       # a valid JSON of another window / run id is not a finished result
    _valid(wrong, "p8-0717-live", s16, e16)
    assert not sc.valid_result(str(wrong), "p8-0717-live", *sc.window("0717")) and not sc.valid_result(str(wrong), "p8-0716-live", s16, e16)


class FakeProc:
    running = 0
    peak = 0

    def __init__(self, polls, rc=0):
        self.left, self.rc = polls, rc
        FakeProc.running += 1
        FakeProc.peak = max(FakeProc.peak, FakeProc.running)

    def poll(self):
        if self.left > 0:
            self.left -= 1
            return None
        FakeProc.running -= 1
        self.left = -10 ** 6
        return self.rc


def test_the_pool_never_runs_more_than_three_scorers_at_a_time_and_reports_every_result():
    FakeProc.running = FakeProc.peak = 0
    jobs = [{"name": f"j{i}"} for i in range(11)]
    done = sc.run_pool(jobs, lambda j: FakeProc(2 + int(j["name"][1:]) % 4, rc=1 if j["name"] == "j4" else 0), sleep=lambda s: None)
    assert FakeProc.peak == 3 and len(done) == 11 and {j["name"] for j in done} == {j["name"] for j in jobs}
    assert [j["name"] for j in done if j["rc"] != 0] == ["j4"]                        # the failed one is in the result with its exit code
    for n in (0, 4, 10):
        with pytest.raises(ValueError):
            sc.run_pool([], lambda j: None, max_procs=n)
    assert sc.main(["p8e_score.py", "score", "--sub-root", "x", "--out-dir", "y", "--max-procs", "4"]) == 2          # more than 3 is refused before anything starts


STUB = """import json, sys
a = sys.argv
run = a[a.index('--run-id') + 1]
if run.endswith('0717-live'):
    print('boom', file=sys.stderr); sys.exit(1)
if run.endswith('0716-bounded'):
    print('not json'); sys.exit(0)
print(json.dumps({'run_id': run, 'window': [a[a.index('--start') + 1], a[a.index('--end') + 1]], 'scorer_version': '1.0.0', 'uc1': {}, 'uc2': {}, 'uc4': {}}, indent=1))
"""


def test_score_writes_valid_results_and_reports_every_failed_scorer(tmp_path, monkeypatch, capsys):
    stub = tmp_path / "stub_scorer.py"
    stub.write_text(STUB, encoding="utf-8")
    monkeypatch.setattr(sc, "SCORER", str(stub))
    for m in ("0716", "0717"):
        os.makedirs(tmp_path / "sub" / m / "seismic")
    rc = sc.main(["p8e_score.py", "score", "--sub-root", str(tmp_path / "sub"), "--out-dir", str(tmp_path / "res"), "--ids", "p8-0716-live,p8-0717-live,p8-0716-bounded",
                  "--python", sys.executable])
    out = capsys.readouterr().out
    assert rc == 1
    assert (tmp_path / "res" / "scorer_p8-0716-live.json").exists() and "scorer p8-0716-live: scored" in out
    assert "scorer p8-0717-live: FAILED (exit 1" in out and "scorer p8-0716-bounded: FAILED" in out               # reported, not hidden
    assert not (tmp_path / "res" / "scorer_p8-0717-live.json").exists() and not (tmp_path / "res" / "scorer_p8-0716-bounded.json").exists()
    assert b"\r" not in (tmp_path / "res" / "scorer_p8-0716-live.json").read_bytes()
    assert '"failed": 2' in out
    # a second call computes nothing again for the finished one
    sc.main(["p8e_score.py", "score", "--sub-root", str(tmp_path / "sub"), "--out-dir", str(tmp_path / "res"), "--ids", "p8-0716-live", "--python", sys.executable])
    assert "scorer p8-0716-live: skipped (a finished valid JSON exists)" in capsys.readouterr().out


# ---------------------------------------------------------------------------------------------------- p8e_score.py: the derived 14-day set
SCHEMA = {"type": "record", "name": "r", "fields": [{"name": "run_id", "type": "string"}, {"name": "candidate_id", "type": "string"}, {"name": "v", "type": "long"},
                                                      {"name": "tags", "type": {"type": "array", "items": "string"}}, {"name": "opt", "type": ["null", "string"], "default": None}]}


def avro(path, rows, codec="deflate"):
    import fastavro
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as f:
        fastavro.writer(f, SCHEMA, rows, codec=codec)


def make_subsets(root, collide=False):
    """Per-day subsets as scripts/p7g_subset.py makes them: the live and the bounded files of the day, experiment_runs and the segments as parquet."""
    for m, live in LIVE.items():
        base = root / m / "seismic"
        cands = [{"run_id": live, "candidate_id": f"c{m}{i}", "v": i, "tags": ["a", "b"], "opt": None if i else "x"} for i in range(3)]
        cands.append({**cands[0], "v": 99})                                          # a second version of the first candidate, the same day
        avro(str(base / "live" / "candidates_avro" / "rule_version=v1" / f"part-{live}-b000001.avro"), cands)
        avro(str(base / "live" / "triggers_avro" / "rule_version=v1" / f"part-{live}-b000001.avro"), [{"run_id": live, "candidate_id": f"t{m}{i}", "v": i, "tags": []} for i in range(5)])
        avro(str(base / "live" / "predictions_avro" / "model_name=eew_magnitude" / "dt=2019-07-04" / f"part-{live}-b000002.avro"), [{"run_id": live, "candidate_id": f"c{m}0", "v": 1, "tags": []}])
        avro(str(base / "side" / "candidate_transitions_avro" / "rule_version=v1" / f"part-{live}-b000001.avro"), [{"run_id": live, "candidate_id": f"c{m}0", "v": 2, "tags": []}] * 2)
        avro(str(base / "bounded" / "candidates_avro" / "rule_version=v1" / f"part-{BOUNDED[m]}-b000001.avro"), [{"run_id": BOUNDED[m], "candidate_id": f"c{m}0", "v": 7, "tags": []}])
        for rel in (f"bounded/experiment_runs/part-{live}.parquet", f"side/experiment_run_segments/part-{live}-s20261217T200932682942.parquet"):
            os.makedirs(os.path.dirname(str(base / rel)), exist_ok=True)
            (base / rel).write_bytes(b"PAR1")
    if collide:
        avro(str(root / "0709" / "seismic" / "live" / "candidates_avro" / "rule_version=v1" / f"part-{LIVE['0709']}-b000009.avro"),
             [{"run_id": LIVE["0709"], "candidate_id": "c07040", "v": 1, "tags": []}])      # a candidate id of 07-04 again on 07-09


def read_rows(folder):
    import fastavro
    out = {}
    for d, _x, names in os.walk(folder):
        for n in names:
            if n.endswith(".avro"):
                with open(os.path.join(d, n), "rb") as fh:
                    out.setdefault(os.path.relpath(d, folder).split(os.sep)[1], []).extend(fastavro.reader(fh))
    return out


def test_the_aggregate_relabels_run_id_only_and_keeps_every_row(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(sc, "OUT_ROOT", str(tmp_path))
    sub = tmp_path / "sub"
    make_subsets(sub)
    out = tmp_path / "agg14"
    assert sc.main(["p8e_score.py", "aggregate", "--sub-root", str(sub), "--out", str(out)]) == 0
    said = capsys.readouterr().out
    assert said.count(sc.LABEL) >= 2 and "derived from 14 per-day runs, no state across midnight" in said and "no experiment_runs row is written" in said
    src = {}
    for m in LIVE:
        for t, rows in read_rows(sub / m / "seismic").items():
            src.setdefault(t, []).extend(r for r in rows if r["run_id"] == LIVE[m])
    got = read_rows(out / "seismic")
    assert set(got) == set(src) == {"candidates_avro", "triggers_avro", "predictions_avro", "candidate_transitions_avro"}
    for t in src:
        assert len(got[t]) == len(src[t])                                                   # row counts preserved
        assert {r["run_id"] for r in got[t]} == {sc.AGG_ID}
        assert [{**r, "run_id": "x"} for r in got[t]] == [{**r, "run_id": "x"} for r in src[t]]       # nothing but run_id changed (values, order, nulls, arrays)
    assert len(got["candidates_avro"]) == 14 * 4 and len(got["triggers_avro"]) == 14 * 5
    assert not any(LIVE[m] in n or BOUNDED[m] in n for d, _x, names in os.walk(out) for n in names for m in LIVE)           # no old run id in a name
    assert not any("experiment_run" in d for d, _x, _n in os.walk(out))                       # no experiment_runs row, no segments
    assert not any(n.endswith(".parquet") for _d, _x, names in os.walk(out) for n in names)
    names = [os.path.join(os.path.relpath(d, out), n) for d, _x, ns in os.walk(out) for n in ns if n.endswith(".avro")]
    assert len(names) == len(set(names)) == 14 * 4 + 0 and all(f"part-p8-14d-live-{m}-" in " ".join(names) for m in LIVE)
    # the partition folders below the table are kept (the scorer takes them from the path)
    assert os.path.isdir(out / "seismic" / "live" / "predictions_avro" / "model_name=eew_magnitude" / "dt=2019-07-04")
    man = json.loads((out / "aggregate_manifest.json").read_text(encoding="utf-8"))
    assert man["label"] == sc.LABEL and man["run_id"] == "p8-14d-live" and man["rows_per_table"]["candidates_avro"] == 14 * 4 and "none written" in man["experiment_runs_row"]
    assert sorted(man["live_run_ids"].values()) == sorted(LIVE.values()) and man["candidate_ids_in_more_than_one_day"] == 0
    assert sc.main(["p8e_score.py", "aggregate", "--sub-root", str(sub), "--out", str(out)]) == 2          # an existing folder is never reused


def test_a_candidate_id_in_two_days_stops_the_aggregate_and_nothing_is_written(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(sc, "OUT_ROOT", str(tmp_path))
    make_subsets(tmp_path / "sub", collide=True)
    assert sc.main(["p8e_score.py", "aggregate", "--sub-root", str(tmp_path / "sub"), "--out", str(tmp_path / "agg14")]) == 3
    said = capsys.readouterr().out
    assert "STOPPED" in said and "c07040" in said and "no new ids invented" in said and sc.LABEL in said
    assert not (tmp_path / "agg14").exists()
    assert sc.check_candidates({"0704": {"a", "b"}, "0705": {"b"}, "0706": {"c"}}) == {"b": ["0704", "0705"]}


def test_the_aggregate_refuses_an_aborted_or_unknown_id_a_foreign_row_and_an_output_outside_out(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(sc, "OUT_ROOT", str(tmp_path))
    make_subsets(tmp_path / "sub")
    aborted_map = sv.EVIDENCE_MAP.replace("2019-07-15=p8b-", "2019-07-15=p8-")                      # the live id of 07-15 would be the aborted p8-0715-live
    assert sc.main(["p8e_score.py", "aggregate", "--sub-root", str(tmp_path / "sub"), "--out", str(tmp_path / "a1"), "--map", aborted_map]) == 3
    assert not (tmp_path / "a1").exists()
    unknown_map = sv.EVIDENCE_MAP.replace("2019-07-16..2019-07-17=p8-", "2019-07-16..2019-07-17=p9-")
    assert sc.main(["p8e_score.py", "aggregate", "--sub-root", str(tmp_path / "sub"), "--out", str(tmp_path / "a2"), "--map", unknown_map]) == 3
    assert "not a per-day run id" in capsys.readouterr().out          # a prefix outside the experiment is refused too
    # a row of another run id in a live file
    bad = tmp_path / "sub" / "0710" / "seismic" / "live" / "triggers_avro" / "rule_version=v1" / f"part-{LIVE['0710']}-b000001.avro"
    avro(str(bad), [{"run_id": "p8-0710-bounded", "candidate_id": "x", "v": 1, "tags": []}])
    assert sc.main(["p8e_score.py", "aggregate", "--sub-root", str(tmp_path / "sub"), "--out", str(tmp_path / "a3")]) == 3
    assert not (tmp_path / "a3").exists()
    monkeypatch.setattr(sc, "OUT_ROOT", str(tmp_path / "only_here"))
    assert sc.main(["p8e_score.py", "aggregate", "--sub-root", str(tmp_path / "sub"), "--out", str(tmp_path / "a4")]) == 2          # not below out/
    assert not (tmp_path / "a4").exists()


def test_the_tool_never_starts_the_cluster_or_writes_to_hdfs_and_the_course_scorer_is_not_edited():
    src = open(os.path.join(ROOT, "scripts", "p8e_score.py"), encoding="utf-8").read()
    code = src.split('"""', 2)[2]
    assert "docker" not in code and "compose" not in code and "rmtree" not in code and "os.remove" not in code and "os.unlink" not in code
    assert "course-assets-v1" in code and "scorer.py" in code
    assert LIVE["0704"] == "p7-exp1b-0704-live" and len(LIVE) == 14
    assert sc.LABEL == "derived from 14 per-day runs, no state across midnight"
