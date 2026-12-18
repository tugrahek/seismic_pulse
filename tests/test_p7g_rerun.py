"""Phase 7g revision 2: the harness can read the waveform topic of an earlier tag (scratch proof of 07-07), counts the rows of a day without a run to compare with, and the
serve stage takes the run ids of 07-04 to 07-06 (p7-exp1b-*) and of 07-07 (p7-exp1c-*) from two prefixes."""
import json
import os
import sys

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "scripts"))
import p7g_compare_bounded as cmp  # noqa: E402


def runner() -> str:
    with open(os.path.join(ROOT, "scripts", "p7g.ps1"), encoding="utf-8") as f:
        return f.read()


def test_the_diagnostic_stage_can_read_the_topic_of_an_earlier_tag_without_a_producer_and_checks_its_size():
    text = runner()
    diag = text.split("function Run-Diag")[1].split("# ------")[0]
    assert "[string]$ReuseTag = ''" in text and "[long]$ExpectedMessages = 4276481" in text
    assert 'if ($ReuseTag) {\n        $total = End-Offsets $script:wave' in diag.replace("\r\n", "\n")
    assert "if ($total -ne $ExpectedMessages) { Stop-All" in diag and "is missing: the topic to reuse has no producer log" in diag
    assert diag.count("run_producer', 'waveform'") == 1 and "'--stations', 'all'" in diag      # one producer, only when no topic is reused


def test_a_day_without_a_run_to_compare_with_reports_its_row_counts(tmp_path, capsys):
    rows = [{"run_id": "r", "trigger_id": f"t{i}"} for i in range(3)] + [{"run_id": "other", "trigger_id": "x"}]
    n = len(cmp.canonical(rows, "r"))
    assert n == 3
    with open(os.path.join(ROOT, "scripts", "p7g_compare_bounded.py"), encoding="utf-8") as f:
        text = f.read()
    assert "without --b-export and --b-run only the row counts of run A are reported" in text and '"equal": n > 0' in text


def test_the_serve_stage_takes_two_prefixes_a_baseline_listing_and_counts_all_p7_exp1_run_ids_in_hive():
    text = runner()
    assert "[string]$OtherPrefix = ''" in text and "[string[]]$OtherPrefixDays = @()" in text and "[string]$BaselineListing = ''" in text
    assert "$dp = if ($OtherPrefix -and ($otherDays -contains $d)) { $OtherPrefix } else { $prefix }" in text
    assert '$groups[$m] = @("$dp$m-live", "$dp$m-bounded")' in text
    assert "WHERE run_id LIKE '$($prefix.Substring(0, 7))%' GROUP BY run_id" in text         # p7-exp1, so that the run ids of both prefixes are counted
    assert text.count("if ($BaselineListing) { $baseline = $BaselineListing }") == 2
    assert "$prefix = $prefix.Substring(0, 7)" in text                                      # the whole-experiment listing diff accepts both prefixes
