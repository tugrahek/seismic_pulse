"""Phase 8d prep: the harness of the blocks of whole days (no cluster): the expected message count of a day from its files with the gaps subtracted, the block
plan and its dry run, the prefix map and the Hive filter of the serve stage, the light and the full /seismic listing, and p8-data.ps1 (gap handling, -Manifest honoured)."""
import json
import os
import shutil
import subprocess
import sys

import pytest

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "scripts"))
import p7g_listing_diff as ld  # noqa: E402
import p8_expected as ex  # noqa: E402
import p8_plan as pl  # noqa: E402


def text(name: str) -> str:
    with open(os.path.join(ROOT, "scripts", name), encoding="utf-8") as f:
        return f.read().replace("\r\n", "\n")


STATIONS = [f"CI.S{i:02d}..HHZ" for i in range(40)]


def expected_json(days=("2019-07-08", "2019-07-09", "2019-07-10"), gap_days=()):
    out = {"stations": STATIONS, "days": {}}
    for d in days:
        files = {s: 80_990 + i for i, s in enumerate(STATIONS)}
        gaps = []
        if d in gap_days:
            gaps = [STATIONS[5]]
            del files[STATIONS[5]]
        out["days"][d] = {"files": files, "gaps": gaps}
    return out


# ------------------------------------------------------------------------------------------------ the expected count
def test_the_heartbeats_are_twelve_partitions_times_a_day_of_seconds_and_the_count_is_chunks_plus_heartbeats():
    assert ex.HEARTBEATS_PER_DAY == 1_036_800
    # 07-04 of Experiment 1: 3,239,681 chunks and 4,276,481 messages (producer log), 07-06: 3,197,778 and 4,234,578
    assert 3_239_681 + ex.HEARTBEATS_PER_DAY == 4_276_481 and 3_197_778 + ex.HEARTBEATS_PER_DAY == 4_234_578
    m = ex.day_messages({s: 10 for s in STATIONS}, [], STATIONS)
    assert m["messages"] == 400 + 1_036_800 and m["files"] == 40 and m["gaps"] == []


def test_a_source_missing_station_day_is_a_gap_that_lowers_the_count_and_is_listed():
    full = ex.day_messages({s: 100 for s in STATIONS}, [], STATIONS)
    gap = ex.day_messages({s: 100 for s in STATIONS[:5] + STATIONS[6:]}, [STATIONS[5]], STATIONS)
    assert gap["messages"] == full["messages"] - 100 and gap["gaps"] == [STATIONS[5]] and gap["files"] == 39


def test_a_station_with_neither_file_nor_gap_or_with_both_is_refused():
    with pytest.raises(ValueError, match="neither a file nor a listed gap"):
        ex.day_messages({s: 1 for s in STATIONS[1:]}, [], STATIONS)
    with pytest.raises(ValueError, match="both a gap and has a file"):
        ex.day_messages({s: 1 for s in STATIONS}, [STATIONS[0]], STATIONS)
    with pytest.raises(ValueError, match="outside the set"):
        ex.day_messages({**{s: 1 for s in STATIONS}, "CI.X..HHZ": 1}, [], STATIONS)


def test_the_counted_files_must_be_the_files_of_the_manifest_of_the_download():
    exp = expected_json(("2019-07-08",))
    files = [{"file": f"X{s}_2019189.ms".replace("_2019189", "2019189"), "seed_id": s, "ok": True} for s in STATIONS]
    assert ex.check_against_manifest(exp, {"files": files}, "2019-07-08") == []
    files[3]["ok"] = False
    del files[4]
    problems = ex.check_against_manifest(exp, {"files": files}, "2019-07-08")
    assert any("not ok" in p for p in problems) and any("counted but not in the manifest" in p for p in problems)


# ------------------------------------------------------------------------------------------------ the plan
def test_the_plan_of_block_b1_names_days_run_ids_counts_and_topics():
    plan = pl.block_plan(["2019-07-08", "2019-07-09", "2019-07-10"], "e", expected_json())
    assert [p["live_run"] for p in plan] == ["p8-0708-live", "p8-0709-live", "p8-0710-live"]
    assert plan[1]["bounded_run"] == "p8-0709-bounded"
    assert plan[0]["wave_topic"] == "p6.p7g-e-0708.waveform.chunks" and plan[0]["catalog_topic"] == "p6.p7g-e-0708.catalog.feed"
    assert plan[0]["live_triggers"] == "p6.p7g-e-0708.live.triggers" and plan[0]["bounded_triggers"] == "p6.p7g-e-0708.bounded.triggers"
    assert plan[0]["expected_messages"] == sum(80_990 + i for i in range(40)) + 1_036_800
    assert plan[0]["expected_messages"] != 4_276_481            # never the 07-04 default


def test_the_plan_refuses_gaps_in_the_day_list_repeats_and_unknown_days():
    exp = expected_json(("2019-07-08", "2019-07-09", "2019-07-10"))
    with pytest.raises(ValueError, match="consecutive"):
        pl.block_plan(["2019-07-08", "2019-07-10"], "e", exp)
    with pytest.raises(ValueError, match="twice"):
        pl.block_plan(["2019-07-08", "2019-07-08"], "e", exp)
    with pytest.raises(KeyError):
        pl.block_plan(["2019-07-11"], "e", exp)
    with pytest.raises(ValueError):
        pl.block_plan([], "e", exp)


def test_a_day_with_a_gap_shows_its_gap_and_a_lower_count_in_the_printed_plan():
    plan = pl.block_plan(["2019-07-08", "2019-07-09"], "e", expected_json(("2019-07-08", "2019-07-09"), gap_days=("2019-07-09",)))
    assert plan[1]["expected_messages"] < plan[0]["expected_messages"] and plan[1]["gaps"] == [STATIONS[5]]
    lines = "\n".join(pl.format_plan(plan, "e"))
    assert "gaps CI.S05..HHZ" in lines and "p8-0709-bounded" in lines and "FULL (block start)" in lines and "FULL (block end)" in lines


def test_no_day_starts_after_two_and_a_half_hours_of_block_time():
    assert pl.may_start_day(0) and pl.may_start_day(149.9) and not pl.may_start_day(150) and not pl.may_start_day(170)
    assert pl.START_LIMIT_MIN == 150 and pl.BLOCK_LIMIT_MIN == 180


def test_the_command_line_plan_checks_the_manifest(tmp_path, capsys):
    exp = tmp_path / "e.json"
    exp.write_text(json.dumps(expected_json(("2019-07-08",))))
    files = [{"file": f"X{s}2019189.ms", "seed_id": s, "ok": True} for s in STATIONS]
    man = tmp_path / "m.json"
    man.write_text(json.dumps({"files": files}))
    assert pl.main(["x", "plan", "--days", "2019-07-08", "--tag", "e", "--expected", str(exp), "--manifest", str(man)]) == 0
    assert "p8-0708-live" in capsys.readouterr().out
    man.write_text(json.dumps({"files": files[1:]}))
    assert pl.main(["x", "plan", "--days", "2019-07-08", "--tag", "e", "--expected", str(exp), "--manifest", str(man)]) == 1


# ------------------------------------------------------------------------------------------------ the serve stage: prefix map and Hive filter
MAP = "2019-07-04..2019-07-06=p7-exp1b-,2019-07-07=p7-exp1c-,2019-07-08..2019-07-17=p8-"


def test_the_prefix_map_gives_every_day_its_prefix():
    m = pl.parse_prefix_map(MAP)
    assert m["0704"] == m["0706"] == "p7-exp1b-" and m["0707"] == "p7-exp1c-" and m["0708"] == m["0717"] == "p8-" and len(m) == 14
    assert pl.prefixes(m, "p7-exp1c-") == ["p7-exp1b-", "p7-exp1c-", "p8-"]


def test_the_prefix_map_refuses_overlaps_and_bad_entries():
    with pytest.raises(ValueError, match="twice"):
        pl.parse_prefix_map("2019-07-04..2019-07-06=a-,2019-07-06=b-")
    with pytest.raises(ValueError):
        pl.parse_prefix_map("2019-07-06..2019-07-04=a-")
    with pytest.raises(ValueError):
        pl.parse_prefix_map("2019-07-04")
    with pytest.raises(ValueError):
        pl.parse_prefix_map("2019-07-04=")


def test_the_hive_filter_is_one_condition_over_all_prefixes_for_one_group_by_query():
    cond = pl.like_condition(pl.prefixes(pl.parse_prefix_map(MAP), "p7-exp1c-"))
    assert cond == "(run_id LIKE 'p7-exp1b-%' OR run_id LIKE 'p7-exp1c-%' OR run_id LIKE 'p8-%')"
    for bad in ("a'b-", "a%", "a b", "x_y"):
        with pytest.raises(ValueError):
            pl.like_condition([bad])


def test_the_command_line_of_the_prefix_map(capsys):
    assert pl.main(["x", "prefix-map", "--map", "2019-07-07=p7-exp1c-,2019-07-08=p8-"]) == 0
    assert capsys.readouterr().out.split("\n")[:2] == ["0707 p7-exp1c-", "0708 p8-"]
    assert pl.main(["x", "like", "--map", MAP, "--uc3", "p7-exp1c-"]) == 0
    assert "run_id LIKE 'p8-%'" in capsys.readouterr().out


def test_the_serve_stage_of_p7g_uses_the_map_only_when_it_is_given_and_keeps_the_single_prefix_path():
    t = text("p7g.ps1")
    assert "$dp = if ($OtherPrefix -and ($otherDays -contains $d)) { $OtherPrefix } else { $prefix }" in t          # the 7g path is still there
    assert "WHERE run_id LIKE '$($prefix.Substring(0, 7))%' GROUP BY run_id" in t and "$prefix = $prefix.Substring(0, 7)" in t
    assert "p8_plan.py prefix-map" in t and "p8_plan.py like" in t and "p8_plan.py prefixes" in t
    assert t.count("SELECT run_id, count(*) FROM $ht WHERE") == 2                                                                       # one query per table, in either branch
    assert "$dayPrefix[$m]" in t and "is not in -PrefixMap" in t and "${Uc3Prefix}uc3-live" in t


# ------------------------------------------------------------------------------------------------ the listings
BEFORE = """== listing
drwxr-xr-x 0 2026-12-17 20:24 /seismic/live
-rw-r--r-- 100 2026-12-17 20:24 /seismic/live/a/part-p7-exp1b-0704-live-b1.avro
== checksums
/seismic/live/a/part-p7-exp1b-0704-live-b1.avro\tMD5-of-0MD5-of-512CRC32C\taaaa
"""
LIGHT = BEFORE.split("== checksums")[0]
AFTER_NEW = BEFORE + "-rw-r--r-- 7 2026-12-18 10:00 /seismic/live/a/part-p8-0708-live-b1.avro\n"


def diff(before, after, prefix="p8-", checksums="always"):
    return ld.diff(ld.parse(before.splitlines()), ld.parse(after.splitlines()), prefix, checksums)


def test_a_light_listing_against_a_full_one_changes_nothing_with_auto_and_is_a_difference_with_always():
    assert diff(BEFORE, LIGHT, checksums="auto")["ok"]
    assert not diff(BEFORE, LIGHT)["ok"] and diff(BEFORE, LIGHT)["changed"]            # the default of 7g is unchanged: a missing checksum is a change
    assert diff(LIGHT, LIGHT, checksums="auto")["ok"]
    assert diff(BEFORE, BEFORE, checksums="auto")["ok"]


def test_with_auto_a_changed_checksum_is_still_found_when_both_listings_have_one_and_size_and_time_always():
    other = BEFORE.replace("aaaa", "bbbb")
    assert not diff(BEFORE, other, checksums="auto")["ok"]
    assert diff(BEFORE, other, checksums="never")["ok"]
    smaller = BEFORE.replace("/seismic/live/a/part-p7-exp1b-0704-live-b1.avro", "/seismic/live/a/part-p7-exp1b-0704-live-b1.avro").replace(" 100 ", " 99 ")
    assert not diff(LIGHT, smaller.split("== checksums")[0], checksums="auto")["ok"]


def test_new_files_of_several_prefixes_are_accepted_and_a_file_of_nobody_is_foreign():
    r = diff(BEFORE, AFTER_NEW, prefix="p7-exp1b-,p7-exp1c-,p8-")
    assert r["ok"] and r["new_files"] == 1 and r["added"][0]["run_id"] == "p8-0708-live"
    r = diff(BEFORE, AFTER_NEW + "-rw-r--r-- 7 2026-12-18 10:00 /seismic/live/a/part-zz-0708-live-b1.avro\n", prefix="p7-exp1b-,p8-")
    assert not r["ok"] and len(r["foreign"]) == 1
    assert diff(BEFORE, AFTER_NEW, prefix="p7-exp1b-")["foreign"]                      # one prefix behaves as before


def test_the_light_listing_script_has_no_checksum_section_and_the_client_accepts_it():
    light = text("list-seismic-light.sh")
    assert "== listing" in light and "checksum" not in light.replace("no checksum per file", "") and "hdfs dfs -count /seismic" in light
    assert "'list-seismic-light.sh'" in text("hdfs-client.ps1")
    assert "== checksums" in text("list-seismic.sh")                                       # the full listing is as it was


def test_p7g_takes_the_light_listing_only_when_asked_and_keeps_the_defaults():
    t = text("p7g.ps1")
    assert "[switch]$LightListing, [switch]$FullBefore, [switch]$FullAfter, [string]$PrevListingFile = ''" in t
    assert "$sumMode = if ($LightListing) { 'auto' } else { 'always' }" in t and "--checksums $sumMode" in t
    assert 'Seismic-Listing "$log`_seismic_before.txt" -Light:$lightBefore' in t and 'Seismic-Listing "$log`_seismic_after.txt" -Light:$lightAfter' in t
    assert "$lightBefore = $LightListing -and -not $FullBefore; $lightAfter = $LightListing -and -not $FullAfter" in t
    assert "$prevRead = if ($PrevListingFile) { $PrevListingFile } else { $prevListing }" in t and "Copy-Item -Force \"$log`_seismic_after.txt\" $prevListing" in t


def test_p7g_checks_an_explicit_message_count_against_the_topic_right_after_the_producer():
    t = text("p7g.ps1")
    assert "$expectedGiven = $PSBoundParameters.ContainsKey('ExpectedMessages')" in t
    live = t.split("if ($stage -in 'live', 'both') {")[1].split("if ($stage -eq 'bounded') {")[0]
    assert live.index("$total = End-Offsets $script:wave") < live.index("if ($expectedGiven) {") < live.index("Wait-Until { $job1.HasExited -or (Consumed")
    assert "not the $ExpectedMessages derived from the files of the day" in live
    assert "'1000000' $Kind" in t                                                          # the minimum of 7g stays beside it


# ------------------------------------------------------------------------------------------------ the block driver
def test_the_driver_runs_live_then_bounded_per_day_stops_at_the_first_failure_and_never_retries():
    t = text("p8d.ps1")
    body = t.split("for ($i = 0; $i -lt $plan.Count; $i++) {\n    $p = $plan[$i]\n    $elapsed")[1].split("if ($script:failed)")[0]
    assert body.index("Run-Session 'live'") < body.index("Run-Session 'bounded'")
    assert body.count("-not (Run-Session") == 2 and body.count("break") >= 3                  # a failed session leaves the loop: no later day starts
    assert "Stop-Block" in t and "ABORTED" in t and "files stay in /seismic" in t
    assert "retry" not in t.lower().replace("nothing is repeated", "") or "nothing is retried" in t
    assert "$startLimitMin = 150" in t and "$blockLimitMin = 180" in t
    assert str(pl.START_LIMIT_MIN) in t and str(pl.BLOCK_LIMIT_MIN) in t
    assert "-ExpectedMessages" in t and "-LightListing" in t and "-FullBefore" in t and "-FullAfter" in t and "-PrevListingFile" in t
    assert "experiment_runs row of $run" in t and "block listing diff" in t and "--checksums always" in t


def test_the_dry_run_touches_neither_docker_nor_git_nor_files():
    t = text("p8d.ps1")
    dry = t.split("if ($DryRun) {")[1].split("# ---- the block")[0]
    assert "docker" not in dry.lower() and "git " not in dry and "Set-Content" not in dry and "Add-Content" not in dry
    assert "if (-not $DryRun) { for" in t                                                     # the log is not written in a dry run
    assert dry.rstrip().endswith("exit 0\n}".strip()) or "exit 0" in dry


def powershell():
    return shutil.which("powershell") or shutil.which("pwsh")


@pytest.mark.skipif(not powershell() or not os.path.exists(os.path.join(ROOT, ".venv", "Scripts", "python.exe")), reason="needs PowerShell and the project venv")
def test_the_dry_run_prints_the_plan_of_the_block(tmp_path):
    exp = tmp_path / "e.json"
    exp.write_text(json.dumps(expected_json(gap_days=("2019-07-09",))))
    man = tmp_path / "m.json"
    man.write_text(json.dumps({"files": [{"file": f"X{s}{2019189 + i}.ms", "seed_id": s, "ok": True} for i in range(3) for s in STATIONS if not (i == 1 and s == STATIONS[5])]}))
    r = subprocess.run([powershell(), "-NoProfile", "-File", os.path.join(ROOT, "scripts", "p8d.ps1"), "-Days", "2019-07-08,2019-07-09,2019-07-10", "-Tag", "t",
                        "-ExpectedHead", "abcdef0", "-Expected", str(exp), "-Manifest", str(man), "-DryRun"], capture_output=True, text=True, timeout=120, cwd=ROOT)
    assert r.returncode == 0, r.stdout + r.stderr
    out = r.stdout
    for needle in ("DRY RUN", "p8-0708-live", "p8-0710-bounded", "p6.p7g-t-0709.waveform.chunks", "gaps CI.S05..HHZ", "-Kind live -Day 2019-07-08", "-FullBefore", "-FullAfter"):
        assert needle in out, needle
    assert not os.path.exists(os.path.join(ROOT, "out", "p8d", "t_block.txt"))


# ------------------------------------------------------------------------------------------------ p8-data.ps1
def test_p8_data_reports_source_missing_station_days_as_gaps_instead_of_failing_the_row_count():
    t = text("p8-data.ps1")
    assert "$missingRows = @($all | Where-Object { $seeds -contains $_.seed_id -and $Dates -contains $_.date -and $_.status -eq 'missing' })" in t
    assert "source-missing station-day (a gap, not downloaded)" in t
    assert "$expectedRows = $seeds.Count * $Dates.Count - $missingRows.Count" in t and "if ($rows.Count -ne $expectedRows)" in t
    assert "-and $_.status -ne 'missing'" in t                                                # missing days are not downloaded
    original = text("p7g-data.ps1")
    assert "$expectedRows = $seeds.Count * $Dates.Count\n" in original and "$missingRows" not in original      # the original stays as it was: it would fail on a gap


def test_p8_data_honours_the_manifest_path_everywhere():
    t = text("p8-data.ps1")
    assert "p7g_manifest.json" not in t.replace("data\\p7g_manifest.json whatever", "") and "p7g_files.txt" not in t and "/data/p7g" not in t
    assert "[string]$Manifest = (Join-Path (Split-Path -Parent $PSScriptRoot) 'data\\p8_manifest.json')" in t
    assert '-v "${manDir}:/data"' in t and "/data/$listName /data/$manName" in t and "$manName = Split-Path -Leaf $Manifest" in t
    assert 'python /v/validate.py /cache /data/$listName /data/$manName' in t
    assert "data\\p7g_manifest.json" in text("p7g-data.ps1")                                    # the original is unchanged (it ignores -Manifest)


@pytest.mark.skipif(not powershell(), reason="needs PowerShell")
@pytest.mark.parametrize("name", ["p8-data.ps1", "p8d.ps1", "p8c.ps1", "p7g.ps1", "hdfs-client.ps1"])
def test_the_scripts_parse_without_errors(name):
    cmd = ("$e = $null; [void][System.Management.Automation.Language.Parser]::ParseFile('" + os.path.join(ROOT, "scripts", name).replace("'", "''") +
           "', [ref]$null, [ref]$e); if ($e.Count) { $e | ForEach-Object { $_.Message }; exit 1 }")
    r = subprocess.run([powershell(), "-NoProfile", "-Command", cmd], capture_output=True, text=True, timeout=120)
    assert r.returncode == 0, r.stdout + r.stderr


def test_p8c_and_its_report_are_in_the_repo_and_do_not_touch_seismic():
    t = text("p8c.ps1")
    assert "p8c-" in t and "/spike/phase7/p8c-" in t and "'/seismic'" not in t.replace("never /seismic", "")
    assert os.path.exists(os.path.join(ROOT, "scripts", "p8c_report.py"))
