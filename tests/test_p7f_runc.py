"""Phase 7f run C: the results of a serve stage that ran its reconcile and scorer by hand after an abort are read into the report."""
import json
import os
import sys

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "scripts"))
import p7f_report as report  # noqa: E402


def test_the_host_results_of_a_serve_stage_are_read_from_the_reconcile_and_scorer_files(tmp_path):
    (tmp_path / "c-a-reconcile_chain.json").write_text(json.dumps({"equal": True, "differences": 0, "tables": {"triggers": {"live": 3, "bounded": 3}}}), encoding="utf-8")
    (tmp_path / "c-a-scorer_uc3.json").write_text(json.dumps({"uc3": {"v1/2019": {"n": 5}}}), encoding="utf-8")
    (tmp_path / "c-a-scorer_chain.json").write_text("", encoding="utf-8")        # an empty scorer file is ignored
    out = report.host_results({}, "c", "a", str(tmp_path))
    assert out["reconcile_chain"]["equal"] is True and out["reconcile_chain"]["differences"] == 0 and out["reconcile_chain"]["tables"]["triggers"]["live"] == 3
    assert out["scorer_uc3"]["uc3"]["v1/2019"]["n"] == 5 and "scorer_chain" not in out and "reconcile_uc3" not in out


def test_the_runner_assigns_no_variable_that_has_the_name_of_a_parameter():
    """PowerShell variable names are case-insensitive: the serve stage once assigned the path of hive.ps1 to $hive, which is the -Hive switch (7f run C, first
    serve attempt); every Hive query then logged 'ok' without running."""
    import re
    with open(os.path.join(ROOT, "scripts", "p7f.ps1"), encoding="utf-8") as f:
        runner = f.read()
    params = {m.lower() for m in re.findall(r"\[[^\]]+\]\s*\$(\w+)", runner.split("param(")[1].split(")\n$ErrorActionPreference")[0])}
    assert {"name", "tag", "kind", "hive", "day"} <= params
    assigned = re.findall(r"(?:^|[;{(]\s*)\s*\$(\w+)\s*=(?!=)", runner, re.M)
    clashes = sorted({a for a in assigned if a.lower() in params and a != "expectedHead"})   # $expectedHead = $ExpectedHead is the same value
    assert clashes == []


def test_the_serve_stage_can_use_existing_exports_and_repeats_only_a_failed_msck_once():
    """Serve pass 3 of run C: the exports of the earlier pass are complete; the first MSCK of 730 partitions failed with a RetryException (as in 5d)."""
    with open(os.path.join(ROOT, "scripts", "p7f.ps1"), encoding="utf-8") as f:
        runner = f.read()
    assert "[switch]$SkipExport" in runner and "if ($SkipExport) {" in runner and "(-SkipExport)" in runner
    assert "function Query([string]$qtag, [string]$sql, [switch]$RepeatOnce)" in runner
    assert "if ($rc -ne 0 -and $RepeatOnce) {" in runner
    assert runner.count(" -RepeatOnce\n") == 1   # the one call (MSCK); no other query is repeated
    assert runner.count("MSCK REPAIR TABLE") == 1 and "MSCK REPAIR TABLE spike.p7f_$nm`_$k\" -RepeatOnce" in runner
    repeat = runner.split("if ($rc -ne 0 -and $RepeatOnce) {")[1].split("@(\"hive> $sql\")")[0]
    assert repeat.count("& $hiveClient -Query $sql") == 1      # one repeat, not a loop
