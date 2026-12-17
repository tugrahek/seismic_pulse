"""Phase 7g revision: the day is split into a live session and a bounded session of its own, and every UC1 stage reports its tmpfs block files and mixed
G1 collections."""
import json
import os
import re
import sys

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "scripts"))
import p7g_session_stats as st  # noqa: E402


def runner() -> str:
    with open(os.path.join(ROOT, "scripts", "p7g.ps1"), encoding="utf-8") as f:
        return f.read()


def test_the_kinds_are_live_and_bounded_not_day_and_each_is_a_session_of_its_own():
    text = runner()
    assert "[ValidateSet('live', 'bounded', 'uc3', 'serve', 'smoke', 'diag')][string]$Kind" in text and "'day'" not in text
    assert "if ($Kind -in 'live', 'bounded') {" in text and "Run-Day $Day $w[0] $w[1] '1000000' $Kind" in text
    assert '$sessionName = if ($Kind -in \'live\', \'bounded\') { "$Kind-"' in text           # own log prefix, own listing before and after
    assert "if ($stage -in 'live', 'both') {" in text and "if ($stage -in 'bounded', 'both') {" in text
    assert "Run-Day $sd $SmokeFrom $smokeEnd '1000'" in text                                   # the smoke keeps both parts in one session


def test_the_bounded_session_starts_only_after_its_live_session_is_done_and_on_the_topics_the_live_session_left():
    text = runner()
    part = text.split("if ($stage -eq 'bounded') {")[1].split("if ($stage -in 'bounded', 'both') {")[0]
    assert "$liveDone" in part and "has not finished" in part                                  # the done marker of the live session
    assert "experiment_runs/part-$liveRun.parquet" in part                                    # the live run is finalized
    assert "are not as the live session left them" in part and "files of $boundedRun exist in /seismic already" in part
    assert part.index("Stop-All") < part.index("Say \"topics of $d as the live session left them")
    live = text.split("if ($stage -in 'live', 'both') {")[1].split("if ($stage -eq 'bounded') {")[0]
    assert "finalize_live" in live and "Set-Content $liveTopics" in live and "finalize_bounded" not in live and "Uc1Args $boundedRun" not in live
    bounded = text.split("if ($stage -in 'bounded', 'both') {")[1].split("$script:jobName = $null")[0]
    assert "finalize_bounded" in bounded and "run_producer" not in bounded and "finalize_live" not in bounded


def test_the_serve_stage_takes_the_listing_before_the_first_live_session_and_the_prefix_of_the_run():
    text = runner()
    assert text.count('$Tag-live-$($Days[0].Substring(5).Replace(\'-\', \'\'))_seismic_before.txt') == 2
    assert "-day-" not in text
    assert 'Listing-Diff $baseline "$log`_seismic_after.txt" $prefix ' in text                   # p7-exp1b- for the rerun, not the literal of the aborted run


def test_every_uc1_stage_reports_its_figures():
    text = runner()
    assert 'Stage-Stats "$mmdd`_live"' in text and 'Stage-Stats "$mmdd`_bounded"' in text and "p7g_session_stats.py" in text


def sample(uc1, uc4, kafka, blockmgr_kb=None, anon=0):
    d = {"stats": {"seismic-uc1-p7g-0704-live": uc1, "seismic-uc4-p7g-0704-live": uc4, "seismic-kafka-1": kafka, "p7f-vmmon": 6.0, "agitated": 9999.0}}
    if blockmgr_kb is not None:
        d["detail"] = {"stat": {"anon": anon * 1048576}, "tmp_kb": {"/tmp": 5, "/tmp/spark-local": 7, "/tmp/spark-local/blockmgr-abc": blockmgr_kb,
                                                                       "/tmp/spark-local/blockmgr-abc/0e": 3 * 10 ** 6}}
    return json.dumps(d)


def test_the_figures_of_the_samples_are_peaks_the_stack_without_monitors_and_the_blockmgr_folder_itself():
    lines = [sample(100, 50, 800), sample(1700.5, 1400, 900, blockmgr_kb=307200, anon=1300), sample(1650, 1450, 850, blockmgr_kb=102400, anon=1350), ""]
    out = st.sample_figures(lines)
    assert out["uc1_peak_mib"] == 1700.5 and out["uc2_uc4_peak_mib"] == 1450 and out["samples"] == 3
    assert out["stack_peak_mib"] == round(1700.5 + 1400 + 900)                                    # seismic-* only: not p7f-vmmon, not a foreign name
    assert out["blockmgr_max_mib"] == 300 and out["anon_max_mib"] == 1350                  # the folder, not the subfolders below it


def test_the_figures_of_the_job_count_mixed_collections_pauses_and_batches():
    log = ["[0.1s] GC(0) Pause Young (Normal) (G1 Evacuation Pause) 24M->18M(35M) 3.980ms",
           "[0.4s] GC(1) Pause Young (Prepare Mixed) (G1 Evacuation Pause) 27M->22M(67M) 1.493ms",
           "[0.5s] GC(2) Pause Young (Mixed) (G1 Evacuation Pause) 24M->23M(67M) 1.530ms",
           "[0.6s] GC(3) Concurrent Mark Cycle 3.993ms",
           'BATCH {"batch": 0}', 'BATCH {"batch": 1}']
    out = st.job_figures(log)
    assert out == {"batches": 2, "gc_pauses": 3, "gc_mixed": 2, "gc_per_batch": 1.5}      # 'Prepare Mixed' and 'Mixed' count (as in the diagnostic); a concurrent cycle is no pause
    assert st.job_figures([])["gc_per_batch"] is None


def test_no_absolute_paths_in_the_new_scripts():
    for name in ("p7g_session_stats.py", "p7g_compare_bounded.py"):
        with open(os.path.join(ROOT, "scripts", name), encoding="utf-8") as f:
            assert not re.search(r"[A-Za-z]:\\|/Users/|C:/|D:/", f.read()), name
