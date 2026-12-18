"""Phase 7h: the pure parts of scripts/p7h_report.py (batch figures, windows, memory and CPU figures, row equality, bytes by table, query times, the library bench)."""
import os
import sys

import pytest

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "scripts"))
import p7h_report as r  # noqa: E402


def batch(n, rows, ms, ts):
    return {"batch": n, "rows": rows, "ms": ms, "ts": ts}


def test_batch_figures_use_the_batches_that_read_rows_and_a_span_from_the_first_start_to_the_last_end():
    b = [batch(0, 50000, 16000, "2026-12-19T10:00:00.000Z"), batch(1, 50000, 4000, "2026-12-19T10:00:16.000Z"), batch(2, 0, 100, "2026-12-19T10:00:20.000Z"),
         batch(3, 28000, 2000, "2026-12-19T10:00:20.500Z")]
    f = r.batch_figures(b)
    assert f["batches"] == 3 and f["batch_ms_median"] == 4000 and f["batch_ms_p95"] == 16000
    assert f["span_seconds"] == 22.5 and f["msg_per_s_span"] == round(128000 / 22.5, 1) and f["msg_per_s_busy"] == round(128000 / 22.0, 1)
    assert r.batch_figures([batch(0, 0, 5, "2026-12-19T10:00:00.000Z")]) == {"batches": 0}


def test_percentile_is_a_measured_value_not_an_interpolation():
    assert r.percentile([3, 1, 2], 0.5) == 2 and r.percentile([1, 2, 3, 4], 0.95) == 4 and r.percentile([], 0.5) is None


def test_a_window_keeps_the_samples_between_start_and_end_and_gives_the_peaks_and_the_mean_cpu():
    samples = [{"t": f"2026-12-19T10:00:0{i}.000Z", "stats": {"seismic-uc1-x": 1000.0 + i, "seismic-kafka-1": 800.0, "other": 99.0}} for i in range(6)]
    w = r.window(samples, "2026-12-19T10:00:01.000Z", "2026-12-19T10:00:03.500Z")
    assert len(w) == 3
    m = r.memory_figures(w, "seismic-uc1-x")
    assert m["container_peak_mib"] == 1003.0 and m["stack_peak_mib"] == 1803 and m["samples"] == 3        # the stack is the seismic-* containers, not 'other'
    assert r.memory_figures(w, "absent")["container_peak_mib"] is None
    vm = [{"host_cpu_percent": 10.0, "vm_cpu_percent": 20.0}, {"host_cpu_percent": 30.0, "vm_cpu_percent": 40.0}]
    assert r.cpu_figures(vm) == {"host_cpu_mean": 20.0, "host_cpu_max": 30.0, "vm_cpu_mean": 30.0, "cpu_samples": 2}


def test_row_equality_leaves_out_the_run_id_and_the_wall_clock_columns_and_finds_a_difference():
    a = {"triggers_avro": [{"run_id": "A", "trigger_id": 1, "v": 1, "emitted_wall_ms": 5}, {"run_id": "A", "trigger_id": 2, "v": 2, "emitted_wall_ms": 6}, {"run_id": "other", "trigger_id": 9}]}
    b = {"triggers_avro": [{"run_id": "B", "trigger_id": 2, "v": 2, "emitted_wall_ms": 99}, {"run_id": "B", "trigger_id": 1, "v": 1, "emitted_wall_ms": 98}]}
    res = r.tables_equal(a, "A", b, "B")
    assert res["triggers_avro"] == {"baseline": 2, "run": 2, "equal": True, "only_baseline": 0, "only_run": 0}
    b["triggers_avro"][0]["v"] = 3
    res = r.tables_equal(a, "A", b, "B")
    assert res["triggers_avro"]["equal"] is False and res["triggers_avro"]["only_baseline"] == 1 and res["triggers_avro"]["only_run"] == 1


LISTING = """\
drwxr-xr-x 0 2026-12-17 20:24 /seismic/bounded
-rw-r--r-- 1000 2026-12-17 20:24 /seismic/live/triggers_avro/rule_version=v1/dt=2019-07-04/part-p7-exp1b-0704-live-b000000.avro
-rw-r--r-- 500 2026-12-17 20:24 /seismic/live/triggers_avro/rule_version=v1/dt=2019-07-04/part-p7-exp1b-0704-live-b000001.avro
-rw-r--r-- 300 2026-12-17 20:24 /seismic/bounded/triggers_avro/rule_version=v1/dt=2019-07-04/part-p7-exp1b-0704-bounded-b000000.parquet
-rw-r--r-- 77 2026-12-17 20:24 /seismic/live/triggers_avro/rule_version=v1/dt=2019-07-04/part-p7-exp1-0704-live-b000000.avro
-rw-r--r-- 9 2026-12-17 20:24 /seismic/bounded/experiment_runs/part-p7-exp1b-0704-live.parquet
"""


def test_bytes_by_table_counts_only_the_listed_run_ids_and_the_format_of_their_side():
    out = r.bytes_by_table(LISTING.splitlines(), {"p7-exp1b-0704-live"}, {"p7-exp1b-0704-bounded"})
    assert out == {"triggers_avro": {"avro": {"bytes": 1500, "files": 2}, "parquet": {"bytes": 300, "files": 1}}}      # the aborted p7-exp1-0704-live is not counted


def test_query_times_drop_the_warm_up_and_give_the_median_minus_the_client_call():
    q = [{"query": "select1", "format": "none", "rep": i, "seconds": s} for i, s in enumerate([9.0, 4.0, 5.0, 6.0])]
    q += [{"query": "triggers", "format": f, "rep": i, "seconds": s} for f, vals in (("avro", [20, 8, 9, 10]), ("pq", [20, 7, 6, 8])) for i, s in enumerate(vals)]
    t = r.query_times(q)
    assert t["select1_median_s"] == 5.0
    assert t["triggers"]["avro"]["median_s"] == 9.0 and t["triggers"]["avro"]["median_minus_select1_s"] == 4.0 and t["triggers"]["pq"]["median_s"] == 7.0


def test_the_library_bench_writes_and_reads_the_same_rows_in_both_formats(tmp_path):
    pytest.importorskip("fastavro"), pytest.importorskip("pyarrow")
    rows = [{"a": i, "b": float(i) / 3, "c": f"s{i}", "d": i % 2 == 0} for i in range(500)]
    res = r.library_bench(rows, str(tmp_path), repeats=2)
    assert res["rows"] == 500 and res["avro"]["bytes"] > 0 and res["parquet"]["bytes"] > 0 and len(res["avro"]["write_s"]) == 2


def test_the_figures_are_drawn_from_a_result_file(tmp_path):
    pytest.importorskip("matplotlib")
    cfg = {}
    for what, fmt in (("uc1 live", "avro"), ("uc1 bounded", "parquet")):
        for cores, v in ((1, 4000.0), (2, 6000.0), (4, 7000.0)):
            cfg[f"{what}|{fmt}|local[{cores}]"] = {"what": what, "format": fmt, "cores": cores, "msg_per_s_job": [v, v + 100], "wall_s": [40.0], "container_peak_mib": [1500.0, 1520.0]}
    cfg["uc3 bounded|parquet|local[1]"] = {"what": "uc3 bounded", "format": "parquet", "cores": 1, "msg_per_s_job": [], "wall_s": [400.0], "container_peak_mib": [1700.0]}
    result = {"hour_messages": 178200, "configs": cfg, "format": {"bytes_by_table": {"triggers_avro": {"avro": {"bytes": 2000000}, "parquet": {"bytes": 1000000}}},
              "queries": {"select1_median_s": 5.0, "triggers": {"avro": {"median_s": 9.0}, "pq": {"median_s": 7.0}}}}}
    made = r.figures(result, str(tmp_path))
    assert sorted(os.path.basename(p) for p in made) == ["avro_against_parquet.png", "memory_peak_by_parallelism.png", "uc1_throughput_by_parallelism.png", "uc3_wall_time_by_parallelism.png"]
    assert all(os.path.getsize(p) > 5000 for p in made)


def test_a_table_that_may_be_empty_does_not_fail_the_equality_but_an_empty_contract_table_does(monkeypatch):
    rows = {"candidates_avro": [{"run_id": "R", "candidate_id": 1}], "uc4_unscored": []}
    monkeypatch.setattr(r, "load_table", lambda export, table: [dict(x, run_id="R") for x in rows[table]])
    run = {"export_dir": "e", "run_id": "R"}
    assert r.uc1_equality(run, run, ("candidates_avro", "uc4_unscored"))["equal"] is True
    rows["candidates_avro"] = []
    assert r.uc1_equality(run, run, ("candidates_avro", "uc4_unscored"))["equal"] is False
