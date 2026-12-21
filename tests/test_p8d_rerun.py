"""Phase 8d4, rerun of an aborted bounded session (B3 aborted `p8-0714-bounded`, tag g): the plan of a block whose first day is the BOUNDED session only, on the topics of the
live session of another tag, with another run id prefix (p8b-); the prefix map and the Hive filter know the new prefix. No cluster."""
import json
import os
import shutil
import subprocess
import sys

import pytest

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "scripts"))
import p8_plan as pl  # noqa: E402

STATIONS = [f"CI.S{i:02d}..HHZ" for i in range(40)]


def text(name: str) -> str:
    with open(os.path.join(ROOT, "scripts", name), encoding="utf-8") as f:
        return f.read().replace("\r\n", "\n")


def expected(days):
    return {"stations": STATIONS, "days": {d: {"files": {s: 80_990 + i for i, s in enumerate(STATIONS)}, "gaps": []} for d in days}}


def plan(spec=""):
    p = pl.block_plan(["2019-07-14", "2019-07-15"], "h", expected(["2019-07-14", "2019-07-15"]))
    return pl.apply_rerun(p, spec, "h") if spec else p


def test_a_plan_without_a_rerun_is_as_it_was():
    p = plan()
    assert [x["sessions"] for x in p] == [["live-0714", "bounded-0714"], ["live-0715", "bounded-0715"]] and "rerun" not in p[0]
    assert pl.format_plan(p, "h")[0].startswith("block tag h: 2 days, 4 sessions")


def test_the_rerun_day_is_the_bounded_session_only_on_the_topics_of_the_live_session_with_the_new_prefix():
    p = plan("2019-07-14=g:p8b-")
    d = p[0]
    assert d["sessions"] == ["bounded-0714"] and d["bounded_run"] == "p8b-0714-bounded" and d["live_run"] == "p8-0714-live"
    assert d["wave_topic"] == "p6.p7g-g-0714.waveform.chunks" and d["catalog_topic"] == "p6.p7g-g-0714.catalog.feed"
    assert d["bounded_triggers"] == "p6.p7g-h-0714.bounded.triggers"                      # a new triggers topic: the one of the aborted run keeps its partial data
    assert d["rerun"] == {"tag": "g", "prefix": "p8b-", "live_marker": "out/p7g/g-live-0714_done.txt"}
    assert p[1]["sessions"] == ["live-0715", "bounded-0715"] and p[1]["wave_topic"] == "p6.p7g-h-0715.waveform.chunks" and "rerun" not in p[1]
    lines = pl.format_plan(p, "h")
    assert lines[0].startswith("block tag h: 2 days, 3 sessions")
    assert any("RERUN of the bounded session only" in ln and "p8b-0714-bounded" in ln for ln in lines)
    assert "  session bounded-0714: listing FULL (block start) before, light after" in lines and not any("session live-0714" in ln for ln in lines)
    assert "  session bounded-0715: listing light before, FULL (block end) after" in lines


@pytest.mark.parametrize("spec", ["2019-07-14", "2019-07-14=g", "2019-07-14=g:", "=g:p8b-", "2019-07-14=h:p8b-", "2019-07-14=g:p8-", "2019-07-20=g:p8b-", "2019-07-14=g:p8b- x"])
def test_a_bad_rerun_is_refused(spec):
    with pytest.raises(ValueError):
        plan(spec)


MAP = "2019-07-04..2019-07-06=p7-exp1b-,2019-07-07=p7-exp1c-,2019-07-08..2019-07-17=p8-,2019-07-14:bounded=p8b-"


def test_the_prefix_map_gives_the_bounded_run_of_a_day_its_own_prefix_and_the_filter_covers_it():
    assert pl.parse_prefix_map(MAP)["0714"] == "p8-" and len(pl.parse_prefix_map(MAP)) == 14       # the day keeps the prefix of its live run
    o = pl.parse_bounded_overrides(MAP)
    assert o == {"0714": "p8b-"}
    assert pl.prefixes(pl.parse_prefix_map(MAP), "p7-exp1c-", o) == ["p7-exp1b-", "p7-exp1c-", "p8-", "p8b-"]
    assert pl.like_condition(pl.prefixes(pl.parse_prefix_map(MAP), "p7-exp1c-", o)).endswith("OR run_id LIKE 'p8b-%')")


def test_a_map_without_overrides_gives_what_it_gave_before():
    m = "2019-07-04..2019-07-06=p7-exp1b-,2019-07-07=p7-exp1c-,2019-07-08..2019-07-17=p8-"
    assert pl.parse_bounded_overrides(m) == {} and pl.prefixes(pl.parse_prefix_map(m), "p7-exp1c-") == ["p7-exp1b-", "p7-exp1c-", "p8-"]


def test_a_bounded_override_needs_its_day_and_is_for_one_day_once():
    with pytest.raises(ValueError):
        pl.parse_bounded_overrides("2019-07-08=p8-,2019-07-14:bounded=p8b-")                  # 07-14 is not in the map
    with pytest.raises(ValueError):
        pl.parse_bounded_overrides("2019-07-08..2019-07-17=p8-,2019-07-14..2019-07-15:bounded=p8b-")
    with pytest.raises(ValueError):
        pl.parse_bounded_overrides("2019-07-08..2019-07-17=p8-,2019-07-14:bounded=a-,2019-07-14:bounded=b-")


def test_the_command_line_prints_the_override_and_the_prefix_list(capsys):
    assert pl.main(["x", "prefix-map", "--map", "2019-07-14=p8-,2019-07-14:bounded=p8b-"]) == 0
    assert capsys.readouterr().out.split("\n")[:2] == ["0714 p8-", "0714:bounded p8b-"]
    assert pl.main(["x", "prefixes", "--map", "2019-07-14=p8-,2019-07-14:bounded=p8b-"]) == 0
    assert capsys.readouterr().out.strip() == "p8-,p8b-"


def test_the_serve_stage_takes_the_bounded_prefix_of_a_day_from_the_map():
    t = text("p7g.ps1")
    assert '$groups[$m] = @("$dp$m-live", "$dp$m-bounded")' in t                                   # as it was
    assert 'if ($dayPrefix.ContainsKey("$m`:bounded")) { $groups[$m] = @("$dp$m-live", "$($dayPrefix["$m`:bounded"])$m-bounded") }' in t


def test_p7g_has_the_rerun_switches_for_the_bounded_session_only_and_keeps_the_defaults():
    t = text("p7g.ps1")
    assert "[string]$TopicTag = '', [string]$LiveRunPrefix = ''" in t
    assert '$script:wave = "p6.p7g-$tp-$mmdd.waveform.chunks"; $script:catalog = "p6.p7g-$tp-$mmdd.catalog.feed"' in t                  # the default is as it was
    assert '$script:wave = "p6.p7g-$TopicTag-$mmdd.waveform.chunks"; $script:catalog = "p6.p7g-$TopicTag-$mmdd.catalog.feed"' in t
    assert 'p7g_${TopicTag}_${mmdd}_wave_log.jsonl' in t and 'p7g_${tp}_${mmdd}_wave_log.jsonl' in t
    assert '$trigBounded = "p6.p7g-$tp-$mmdd.bounded.triggers"' in t                         # a fresh triggers topic of this tag
    assert '$script:work = "$workBase/$mmdd"' in t and '$workBase = "/spike/phase7/p7g-$tp"' in t         # fresh checkpoints and staging of this tag
    assert '$liveTag = if ($TopicTag) { $TopicTag } else { $Tag }' in t and 'out\\p7g\\$liveTag-live-$mmdd`_done.txt' in t
    assert '$liveRun = "$prefix$mmdd-live"; $boundedRun = "$prefix$mmdd-bounded"' in t and '$liveRun = "$LiveRunPrefix$mmdd-live"' in t
    assert "-and $Kind -ne 'bounded') { Say '-TopicTag and -LiveRunPrefix are for the bounded session only: stopped'; exit 2 }" in t
    assert "if ($TopicTag -and $TopicTag -eq $Tag)" in t
    assert "files of $boundedRun exist in /seismic already: stopped, nothing is overwritten" in t        # the new run id is checked in the listing as before


def test_the_driver_passes_the_rerun_to_the_plan_and_to_the_bounded_session_and_lists_both_prefixes_at_the_end():
    t = text("p8d.ps1")
    assert "[string]$Rerun = ''" in t and "@('--rerun', $Rerun)" in t and t.count("@rerunArgs") == 2
    assert t.count("'-TopicTag', $rr.Value.tag, '-LiveRunPrefix', $RunPrefix") == 2        # the dry run and the real session
    assert "$isRerun = [bool]$p.PSObject.Properties['rerun']" in t and "if (-not $isRerun -and -not (Run-Session 'live'" in t
    assert "Run-Session 'bounded' $p ($isRerun -and $i -eq 0)" in t                         # the bounded rerun is the first session of the block: full listing before
    assert "--new-prefix $newPrefixes" in t and "$firstKind-$first`_seismic_before.txt" in t
    assert "$rr = $p.PSObject.Properties['rerun']" in t.split("# ---- the block")[0]            # the dry run knows it too


def powershell():
    return shutil.which("powershell") or shutil.which("pwsh")


@pytest.mark.skipif(not powershell() or not os.path.exists(os.path.join(ROOT, ".venv", "Scripts", "python.exe")), reason="needs PowerShell and the project venv")
def test_the_dry_run_prints_the_rerun_session_first_with_the_full_listing_and_the_previous_listing(tmp_path):
    exp = tmp_path / "e.json"
    exp.write_text(json.dumps(expected(["2019-07-14", "2019-07-15"])))
    man = tmp_path / "m.json"
    man.write_text(json.dumps({"files": [{"file": f"X{s}{2019195 + i}.ms", "seed_id": s, "ok": True} for i in range(2) for s in STATIONS]}))
    r = subprocess.run([powershell(), "-NoProfile", "-File", os.path.join(ROOT, "scripts", "p8d.ps1"), "-Days", "2019-07-14,2019-07-15", "-Tag", "t", "-ExpectedHead", "abcdef0",
                        "-Expected", str(exp), "-Manifest", str(man), "-PrevListingFile", "out/p7g/prev.txt", "-MinFreeGB", "4", "-Rerun", "2019-07-14=g:p8b-", "-DryRun"],
                       capture_output=True, text=True, timeout=120, cwd=ROOT)
    assert r.returncode == 0, r.stdout + r.stderr
    sessions = [ln.strip() for ln in r.stdout.splitlines() if "scripts\\p7g.ps1" in ln]
    assert len(sessions) == 3
    assert sessions[0] == ("scripts\\p7g.ps1 -Kind bounded -Day 2019-07-14 -Tag t -RunPrefix p8b- -ExpectedHead abcdef0 -LightListing -MinFreeGB 4 -TopicTag g -LiveRunPrefix p8- "
                           "-FullBefore -PrevListingFile out/p7g/prev.txt")
    assert "-Kind live -Day 2019-07-15" in sessions[1] and "-TopicTag" not in sessions[1] and "-ExpectedMessages " in sessions[1] and "-FullBefore" not in sessions[1]
    assert "-Kind bounded -Day 2019-07-15" in sessions[2] and sessions[2].endswith("-FullAfter") and "-RunPrefix p8- " in sessions[2]
    assert not os.path.exists(os.path.join(ROOT, "out", "p8d", "t_block.txt"))
