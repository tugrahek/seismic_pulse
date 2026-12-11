"""Phase 4g: the helpers of the day verdict (scripts/check_p4g.py)."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "scripts"))
import check_p4g as c  # noqa: E402


def test_scores_are_compared_without_run_id_and_provenance():
    a = {"run_id": "p3-live-dev-a", "runs": [{"job": "uc1"}], "uc2": {"candidates": 986}}
    b = {"run_id": "p4-live-dev-a", "runs": [{"job": "finalize"}], "uc2": {"candidates": 986}}
    assert c.comparable(a) == c.comparable(b)
    b["uc2"]["candidates"] = 985
    assert c.comparable(a) != c.comparable(b)


def test_files_per_leaf_folder_and_per_run():
    dirs = {"/seismic", "/seismic/live", "/seismic/live/t/dt=1", "/seismic/live/t/dt=2", "/seismic/live/t"}
    files = {"/seismic/live/t/dt=1/part-r1-b0.avro": 1, "/seismic/live/t/dt=1/part-r1-b1.avro": 1,
             "/seismic/live/t/dt=1/part-r2-b0.avro": 1, "/seismic/live/t/dt=2/part-r2.parquet": 1}
    assert c.leaf_file_counts(files, dirs) == {"/seismic/live/t/dt=1": 3, "/seismic/live/t/dt=2": 1}
    assert c.run_file_counts(files, "r1") == {"/seismic/live/t/dt=1": 2}
    assert c.run_file_counts(files, "r2") == {"/seismic/live/t/dt=1": 1, "/seismic/live/t/dt=2": 1}
    assert c.run_file_counts(files, "r") == {}      # a run id is not a prefix match


def test_ts_row():
    row = ["run", "10", "10", "0", "0", "1", "2", "a", "b", "10", "0", "0", "1", "2", "a", "b"]
    assert c.ts_row_ok(row, 2, 10)
    assert not c.ts_row_ok(row, 2, 11)                   # row count differs
    bad = list(row); bad[3] = "1"                        # one mismatch to the millisecond
    assert not c.ts_row_ok(bad, 2, 10)
    assert not c.ts_row_ok(row[:9], 2, 10)               # a column missing


def test_project_peak_ignores_foreign_containers(tmp_path):
    csv = tmp_path / "stats.csv"
    csv.write_text("t1,seismic-kafka-1,500MiB / 1.25GiB\nt1,seismic-namenode-1,1GiB / 768MiB\nt1,python-x,2GiB / 4GiB\n"
                   "t2,seismic-kafka-1,300MiB / 1.25GiB\n", encoding="ascii")
    r = c.project_stack(str(csv))
    assert r["project_peak_gib"] == 1.49 and r["daemon_peak_gib"] == 3.49 and r["at"] == "t1"


def test_namenode_peak_uses_usage_minus_inactive_file(tmp_path):
    f = tmp_path / "cg.txt"
    f.write_text(f"1 {800 * 1024 ** 2} {300 * 1024 ** 2}\n2 {600 * 1024 ** 2} {50 * 1024 ** 2}\nnoise\n", encoding="ascii")
    r = c.namenode_report(str(f))
    assert r["peak_usage_mib"] == 550 and r["peak_memory_current_mib"] == 800 and r["samples"] == 2
