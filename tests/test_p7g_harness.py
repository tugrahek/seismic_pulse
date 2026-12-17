"""Phase 7g prep: text checks of the harness scripts/p7g.ps1 and of the download script (the harness itself needs the cluster; its smoke is part of 7g prep)."""
import os
import re

from conftest import ROOT


def text_of(*parts: str) -> str:
    with open(os.path.join(ROOT, *parts), encoding="utf-8") as f:
        return f.read()


RUNNER = text_of("scripts", "p7g.ps1")


def test_the_runner_assigns_no_variable_that_has_the_name_of_a_parameter():
    """PowerShell variable names are case-insensitive (7f: $hive collided with the -Hive switch)."""
    params = {m.lower() for m in re.findall(r"\]\s*\$(\w+)", RUNNER.split("param(")[1].split(")\n$ErrorActionPreference")[0])}
    assert {"kind", "expectedhead", "tag", "day", "days", "skipexport", "msckbatch"} <= params
    assigned = re.findall(r"(?:^|[;{(]\s*)\s*\$(\w+)\s*=(?!=)", RUNNER, re.M)
    clashes = sorted({a for a in assigned if a.lower() in params and a != "Days"})     # $Days = @(... -split ',') normalises the parameter itself
    assert clashes == []


def test_the_expected_head_is_required_and_checked_against_origin_main():
    assert "[Parameter(Mandatory)][string]$ExpectedHead" in RUNNER
    assert "$head.StartsWith($ExpectedHead)" in RUNNER and "(& git rev-parse origin/main) -ne (& git rev-parse HEAD)" in RUNNER


def test_the_guards_of_7f_are_reused_not_copied():
    assert ". (Join-Path $PSScriptRoot 'p7f-guard.ps1')" in RUNNER and ". (Join-Path $PSScriptRoot 'p6e-watchdog.ps1')" in RUNNER
    for name in ("Get-SamplerSeconds", "Get-Uc1GuardVerdict", "Read-OomScan", "Get-WatchdogVerdict"):
        assert name in RUNNER
    assert "function Get-Uc1GuardVerdict" not in RUNNER and "function Get-SamplerSeconds" not in RUNNER
    assert RUNNER.count("Test-Uc1Guard $what") == 1 and "if ($v.Abort) { Stop-All" in RUNNER      # checked inside Wait-Until
    assert "SetThreadExecutionState" in RUNNER and "p7f_vmsample.py" in RUNNER and "$rulesHash = '83a631c1e2ae6823a228f4bf08264567c45968c11eba6e773eabe88b00586eb3'" in RUNNER


def test_run_ids_topics_and_roots_of_experiment_1():
    assert "$prefix = if ($smoke) { 'p7-smk-' } else { 'p7-exp1-' }" in RUNNER
    assert "$outRoot = if ($smoke) { \"/spike/phase7/p7g-smoke-$Tag/seismic\" } else { '/seismic' }" in RUNNER
    assert '$liveRun = "$prefix$mmdd-live"; $boundedRun = "$prefix$mmdd-bounded"' in RUNNER
    assert '"${prefix}uc3-live"' in RUNNER and '"${prefix}uc3-bounded"' in RUNNER
    assert "p6.p7g-$tp-$mmdd.waveform.chunks" in RUNNER and "p5.catalog-d1.feed" in RUNNER
    assert "--work-root', $script:work" in RUNNER and '$workBase = "/spike/phase7/p7g-$tp"' in RUNNER       # checkpoints and staging outside /seismic
    assert "seis.*" in RUNNER and "p6.p7g-" in RUNNER
    assert "'--speed', 'max'" in RUNNER


def test_nothing_in_the_session_is_repeated_or_tuned():
    assert "RepeatOnce" not in RUNNER and "-Retry" not in RUNNER
    assert RUNNER.count("MSCK REPAIR") == 0                       # the statement comes from p7g_hive.py (batch size set first)
    assert "p7g_hive.py statements" in RUNNER and "p7g_hive.py verdict" in RUNNER and "p7g_hive.py expected" in RUNNER and "p7g_hive.py counts" in RUNNER
    assert "does not equal the export" in RUNNER and "-NoStop" in RUNNER
    assert "REPLAY_MEMORY is set" in RUNNER                          # producers and jobs run with the defaults of the code
    assert "down" not in re.findall(r"compose\.ps1\" (\w+)", RUNNER)


def test_hive_is_started_after_the_live_work_and_the_export_is_made_once():
    serve = RUNNER.split("function Run-Serve")[1].split("# ---------------------------------------------------------------------------------------------- start of a session")[0]
    assert serve.index("export-hdfs.ps1") < serve.index("Start-Hive")
    assert serve.count("export-hdfs.ps1") == 1 and "-Path $outRoot -Name $exp" in serve
    assert "Start-Hive" not in RUNNER.split("function Run-Serve")[0].split("function Start-Hive")[0]
    assert "Cgroup 'seismic-hiveserver2-1' 'hs2'; Cgroup 'seismic-metastore-1' 'metastore'" in serve
    assert "Start-Hive" not in RUNNER.split("function Run-Day")[1].split("function Run-Serve")[0]          # no HiveServer2 during the live work


def test_the_listing_of_seismic_is_taken_before_and_after_and_diffed_in_every_session_and_over_the_whole_experiment():
    assert RUNNER.count("Seismic-Listing \"$log`_seismic_before.txt\"") == 1 and RUNNER.count("Seismic-Listing \"$log`_seismic_after.txt\"") == 1
    assert "p7g_listing_diff.py" in RUNNER and "'/seismic changed between the sessions'" in RUNNER and "$prevListing" in RUNNER
    assert "experiment_diff.json" in RUNNER and "the serve stage changed /seismic" in RUNNER
    assert "list-seismic.sh -Out \"$log`_abort_seismic_listing.txt\"" in RUNNER                         # an abort lists what was written
    assert "files of $prefix$mmdd-* exist in /seismic already" in RUNNER


def test_reconcile_and_scorer_run_on_subsets_per_day_and_per_run_id_and_a_difference_is_reported_not_hidden():
    assert "--live-run-id $ids[0] --bounded-run-id $ids[1] --uc4" in RUNNER and "--uc3" in RUNNER
    assert "scorer.py --export \"$subRoot\\$g\\seismic\"" in RUNNER and "--run-id $r --uc $ucs" in RUNNER
    assert "$script:exitCode = 1" in RUNNER and "exit $script:exitCode" in RUNNER
    assert "scorer on the whole export equals the scorer on the subset" in RUNNER


def test_the_smoke_never_writes_to_seismic_and_runs_uc3_short():
    assert "'--stop-at-offset-sum', \"$stopAt\"" in RUNNER and "$stopAt = if ($smoke) { 20000 } else { $total }" in RUNNER
    assert "the smoke wrote to /seismic" in RUNNER and "spike.p7g_" in RUNNER and "uc3big" in RUNNER


def test_the_download_script_checks_the_limit_before_the_first_byte_and_validates_with_obspy_in_the_container():
    s = text_of("scripts", "p7g-data.ps1")
    assert "[int64]$LimitBytes = 1500000000" in s
    assert s.index("exceeds the limit") < s.index("if (-not $ValidateOnly)")
    assert "seismic-replay:1" in s and "p7g_validate.py" in s and "-split ','" in s
    v = text_of("scripts", "p7g_validate.py")
    assert "from obspy import read" in v and "sha256" in v and "[100.0]" in v


def test_no_absolute_user_or_drive_paths_in_the_new_scripts():
    for name in ("p7g.ps1", "p7g-data.ps1", "p7g_hive.py", "p7g_listing_diff.py", "p7g_subset.py", "p7g_validate.py"):
        t = text_of("scripts", name)
        assert not re.search(r"[A-Za-z]:\\\\?(Users|seismic_pulse)|/Users/|C:/|D:/", t), name
