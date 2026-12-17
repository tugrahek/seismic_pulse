"""Phase 7g revision (diagnostics of the bounded UC1 memory): the row comparison of two bounded runs and the diagnostic stage of the harness."""
import os
import re
import sys

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "scripts"))
import p7g_compare_bounded as cmp  # noqa: E402


def rows(run, n=3, **extra):
    return [{"run_id": run, "trigger_id": f"t{i}", "emitted_wall_ms": 1000 + i, "trigger_event_ts": "x", "station_wall_ms": 5, "value": i, **extra} for i in range(n)]


def test_runs_that_differ_only_in_run_id_and_wall_clock_columns_are_equal():
    a, b = rows("run-a"), rows("run-b")
    for r in b:
        r["emitted_wall_ms"] += 777
        r["station_wall_ms"] += 1
        r["trigger_event_ts"] = "y"
    r = cmp.compare_rows(a, "run-a", list(reversed(b)), "run-b")       # the order of rows does not matter
    assert r == {"a": 3, "b": 3, "equal": True, "only_a": 0, "only_b": 0}


def test_a_changed_value_a_missing_row_and_rows_of_another_run_are_differences():
    a = rows("run-a")
    b = rows("run-b")
    b[1]["value"] = 99
    r = cmp.compare_rows(a, "run-a", b, "run-b")
    assert r["equal"] is False and r["only_a"] == 1 and r["only_b"] == 1
    r = cmp.compare_rows(a, "run-a", b[:2] + rows("other"), "run-b")        # rows of another run id are not counted
    assert r["b"] == 2 and r["equal"] is False


def test_the_diagnostic_stage_runs_bounded_uc1_alone_on_a_scratch_root_and_changes_nothing_in_seismic():
    with open(os.path.join(ROOT, "scripts", "p7g.ps1"), encoding="utf-8") as f:
        runner = f.read()
    assert "'diag'" in runner and "function Run-Diag" in runner
    diag = runner.split("function Run-Diag")[1].split("# ------")[0]
    assert "'--mode', 'bounded'" in diag and "'--live-trigger-seconds'" not in diag                 # bounded only, no live run in the stage
    assert 'diagRoot = "/spike/phase7/p7g-$tp/diag-$Label"' in diag and "'/seismic'" not in diag and "$outRoot" not in diag   # scratch output root
    assert "run_producer', 'waveform'" in diag and "run_producer', 'catalog'" not in diag             # one producer: the waveform topic
    assert "the diagnostic stage changed /seismic" in runner
    assert "Start-Hive" not in diag and "uc4_magnitude" not in diag
    assert "[int]$BoundedMaxOffsets = 0" in runner and "if ($BoundedMaxOffsets -gt 0) { $a += '--bounded-max-offsets-per-trigger'" in diag   # D2 only when asked


def test_the_rerun_prefix_is_a_parameter_and_the_defaults_of_the_first_run_stay():
    with open(os.path.join(ROOT, "scripts", "p7g.ps1"), encoding="utf-8") as f:
        runner = f.read()
    assert "$prefix = if ($smoke) { 'p7-smk-' } else { 'p7-exp1-' }" in runner and "if ($RunPrefix) { $prefix = $RunPrefix }" in runner
    assert "[string]$RunPrefix = ''" in runner
