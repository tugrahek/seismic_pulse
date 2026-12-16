"""Phase 7c: the report's readers on made-up log lines (no cluster, no run files)."""
import json
import os
import sys

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "scripts"))
import p7c_report as report  # noqa: E402


def test_batches_below_the_target_and_the_first_batch_are_left_out():
    batches = [{"batch": 0, "rows": 500, "ms": 9000}, {"batch": 1, "rows": 493, "ms": 4000}, {"batch": 2, "rows": 100, "ms": 100}, {"batch": 3, "rows": 0, "ms": 5}]
    out = report.batch_summary(batches, [], 500)
    assert (out["batches"], out["used"], out["ms_median"]) == (4, 1, 4000)


def test_a_broken_line_is_skipped():
    text = 'BATCH {"batch": 1}\nBATCH {"batch": 2[0.1s] GC(1)\nPROGRESS {"batchId": 1}\n'
    assert report.tagged(text, "BATCH") == [{"batch": 1}] and report.tagged(text, "PROGRESS") == [{"batchId": 1}]


def test_the_heap_after_each_collection_is_read_from_the_gc_lines():
    lines = [f"[{t}.000s] GC({t}) Pause Young (Normal) (G1 Evacuation Pause) 300M->{100 + t}M(500M) 5.0ms" for t in range(10)]
    lines.append("[99.0s] GC(99) Pause Remark 164M->164M(468M) 13.7ms")
    out = report.gc_summary("\n".join(lines))
    assert out["collections"] == 10 and out["heap_after_gc_floor_mib_by_fifth"] == [100, 102, 104, 106, 108]
    assert out["heap_committed_max_mib_by_fifth"] == [500] * 5


def test_native_memory_summaries_are_split_by_capture_and_category(tmp_path):
    (tmp_path / "n.txt").write_text("== half 2026-12-16T20:00:00.000Z\n9:\nTotal: reserved=2000KB, committed=1024KB\n"
                                    "-                 Java Heap (reserved=900KB, committed=512KB)\n", encoding="ascii")
    out = report.nmt_summaries(str(tmp_path / "n.txt"))
    assert out == [{"when": "half", "t": "2026-12-16T20:00:00.000Z", "committed_mib": {"Total": 1.0, "Java Heap": 0.5}}]


def smaps(start: int, size_kb: int, perms: str, rss_kb: int, path: str = "") -> str:
    return f"{start:012x}-{start + size_kb * 1024:012x} {perms} 00000000 00:00 0 {path}\nSize: {size_kb} kB\nRss: {rss_kb} kB\nAnonymous: {rss_kb} kB\n"


def test_an_allocator_arena_is_a_64_mib_block_of_a_readable_part_and_the_rest():
    base = 0x7f0000000000
    text = (smaps(base, 1024, "rw-p", 1000) + smaps(base + 1024 * 1024, 65536 - 1024, "---p", 0)
            + smaps(base + 65536 * 1024, 2048, "rw-p", 2048) + smaps(0x600000000000, 65536, "rw-p", 3000, "/lib/x.so"))
    out = report.arena_summary(report.mappings(text))
    assert out["arena_like_blocks"] == 1 and out["arena_rss_mib"] == round(1000 / 1024, 1)


def test_the_time_of_a_batch_is_split_by_what_each_execution_does(tmp_path):
    def start(i, root, t):
        return {"Event": "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart", "executionId": i, "sparkPlanInfo": {"nodeName": root}, "time": t}

    def end(i, t):
        return {"Event": "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd", "executionId": i, "time": t}

    def job(i):
        return {"Event": "SparkListenerJobStart", "Job ID": i, "Properties": {"spark.sql.execution.id": str(i), "streaming.sql.batchId": "5"}}

    events = [start(1, "WholeStageCodegen (2)", 0), job(1), end(1, 2000), start(2, "WholeStageCodegen (2)", 2000), job(2), end(2, 2050),
              start(3, "Execute SaveIntoDataSourceCommand", 2050), job(3), end(3, 2100), start(4, "Execute InsertIntoHadoopFsRelationCommand", 2100), job(4), end(4, 2400)]
    (tmp_path / "events_1_x").write_text("\n".join(json.dumps(e) for e in events), encoding="utf-8")
    out = report.job_times(str(tmp_path))["events_1_x"]["ms_per_batch_median"]
    assert out == {"first count: stateful operator and state commit": 2000, "later counts, one per table": 50,
                   "Kafka publish of triggers and clocks": 50, "table file write": 300}


def test_the_result_has_the_proofs_and_a_verdict_for_every_hypothesis():
    with open(os.path.join(ROOT, "docs", "results", "p7c-probe.json"), encoding="utf-8") as f:
        d = json.load(f)
    assert d["flag_off_proof"]["equal"] and d["overhead"]["ok"] and d["s0_download"]["not_ok"] == 0
    assert sorted(d["hypotheses"]) == ["H1_tmpfs", "H2_jvm_heap", "H3_python", "H4_rocksdb_native", "H5_page_cache", "H6_fixed_cost_per_batch", "H7_state_per_station"]
    assert all(h["verdict"] in ("CONFIRMED", "RULED OUT", "OPEN") for h in d["hypotheses"].values())
    for name, session in d["sessions"].items():
        if "aborted" not in session:
            assert session["done"] and session["rules_hash_before_and_after"] and session["seismic_listing_identical"]
            assert session["no_service_restart"] and session["oom_events_zero"] and session["minutes"] <= 40, name
