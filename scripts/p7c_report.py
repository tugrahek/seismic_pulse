"""Phase 7c: the readings of the UC1 probe, computed from the logs of scripts/p7c.ps1 (nothing is rerun).

  python -B scripts/p7c_report.py --out docs/results/p7c-probe.json

Inputs (out/p7c, local): per run the job's output (BATCH and PROGRESS lines, the JVM's GC lines), the sampler's JSON lines, the native
memory summaries; the sessions' event logs; the flag-off comparison, the download manifest, the 40-station dry run; for s2b the Spark
event log exported from HDFS. Verdicts follow the thresholds of the approved probe design (docs/results/p7b-uc1-analysis.json)."""
import argparse
import glob
import hashlib
import json
import os
import re
import statistics
import subprocess
import sys
from datetime import datetime, timezone

sys.dont_write_bytecode = True
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(ROOT, "out", "p7c")
UC1 = "seismic-uc1-p7c-"
# (session-tag, run name, messages per batch, instrumented)
RUNS = [("s1-a", "r17-plain", 17, False), ("s1-a", "r17", 17, True), ("s1-a", "r136", 136, True), ("s2-a", "r500", 500, True),
        ("s2-a", "r1000", 1000, True), ("s2b-a", "r17-ev", 17, True), ("s2b-a", "r1000-ev", 1000, True), ("s3-a", "live5", None, True),
        ("s4a-a", "st10", 136, True), ("s4b-a", "st20", 136, True)]
CODE_FILES = ("src/seismic/launch.py", "scripts/spark-submit.ps1", "scripts/p7c.ps1", "scripts/p7c_sample.py", "scripts/p7c_report.py", "scripts/p7c_flagoff.py",
              "scripts/p7c_container.py")
CODE_NOTE = ("launch.py and spark-submit.ps1 are unchanged since the flag-off run; p7c.ps1 grew between sessions (path fix after base-a, the s2b and s4 sessions, the mapping "
             "dump from s3 on) and p7c_sample.py got its du fix before s1; the hashes are of the final files")
MESSAGES_PER_SECOND_5 = 61200 / 3600
MIB = 1024 * 1024


def read(path: str) -> str:
    with open(path, encoding="utf-8", errors="replace") as f:
        return f.read()


def epoch(text: str) -> float:
    d = datetime.fromisoformat(text.replace("Z", "+00:00"))
    return (d if d.tzinfo else d.replace(tzinfo=timezone.utc)).timestamp()


def tagged(text: str, tag: str) -> list:
    out = []
    for line in text.splitlines():
        if line.startswith(tag + " {"):
            try:
                out.append(json.loads(line[len(tag) + 1:]))
            except ValueError:  # a line broken by another process writing to the same pipe
                pass
    return out


def read_event_log(path: str) -> str:
    """Spark 4 compresses its event log with zstd by default; pyarrow reads it without another package."""
    if not path.endswith(".zstd"):
        return read(path)
    import pyarrow as pa

    with pa.input_stream(path, compression="zstd") as f:
        return f.read().decode("utf-8", errors="replace")


def median(values: list):
    return statistics.median(values) if values else None


def p95(values: list):
    s = sorted(values)
    return s[min(len(s) - 1, int(0.95 * (len(s) - 1) + 0.5))] if s else None


GC_LINE = re.compile(r"\[([\d.]+)s\] GC\((\d+)\) Pause (Young|Full|Remark|Cleanup)[^\n]*? (\d+)M->(\d+)M\((\d+)M\)")


def gc_summary(text: str) -> dict:
    """Heap after each collection (the live set plus what survived) and the committed heap, by fifths of the run."""
    rows = [(float(m[1]), m[3], int(m[5]), int(m[6])) for m in GC_LINE.finditer(text) if m[3] in ("Young", "Full")]
    if not rows:
        return {}
    t0, t1 = rows[0][0], rows[-1][0]
    fifths = [[] for _ in range(5)]
    for t, _, after, committed in rows:
        fifths[min(4, int((t - t0) / max(t1 - t0, 1e-9) * 5))].append((after, committed))
    return {"collections": len(rows), "full_collections": sum(1 for r in rows if r[1] == "Full"),
            "heap_after_gc_floor_mib_by_fifth": [min(a for a, _ in f) for f in fifths if f],
            "heap_after_gc_median_mib_by_fifth": [median([a for a, _ in f]) for f in fifths if f],
            "heap_committed_max_mib_by_fifth": [max(c for _, c in f) for f in fifths if f]}


def nmt_summaries(path: str) -> list:
    """[{when, t, total_mib, heap_mib, ...}] committed memory of the JVM by NMT category."""
    if not os.path.exists(path):
        return []
    out = []
    for line in read(path).splitlines():
        m = re.match(r"== (\S+) (\S+)", line)
        if m:
            out.append({"when": m[1], "t": m[2], "committed_mib": {}})
            continue
        m = re.match(r"(?:-\s*)?([A-Za-z ]+?):?\s*\(?reserved=\d+KB, committed=(\d+)KB", line.strip())
        if m and out:
            out[-1]["committed_mib"].setdefault(m[1].strip().lstrip("- "), round(int(m[2]) / 1024, 1))
    return out


ARENA_KB = 65536  # glibc reserves 64 MiB, 64 MiB aligned, for every allocator arena beyond the first


def mappings(text: str) -> list:
    """/proc/<pid>/smaps as [(start, end, perms, path, rss_kb, anonymous_kb)]."""
    out = []
    for line in text.splitlines():
        m = re.match(r"([0-9a-f]+)-([0-9a-f]+) (\S{4}) \S+ \S+ (\d+)\s*(.*)", line)
        if m:
            out.append([int(m[1], 16), int(m[2], 16), m[3], m[5].strip(), 0, 0])
        elif out and line.startswith("Rss:"):
            out[-1][4] = int(line.split()[1])
        elif out and line.startswith("Anonymous:"):
            out[-1][5] = int(line.split()[1])
    return out


def arena_summary(maps: list) -> dict:
    """Unnamed mappings that fill exactly one 64 MiB aligned block are the allocator's arenas (a readable part followed by the unused rest);
    the rest of the unnamed memory is the Java heap, the JVM's own areas and other native allocations."""
    unnamed = [m for m in maps if not m[3]]
    arenas, rss = 0, 0
    for i, (start, end, perms, _, r, _) in enumerate(unnamed):
        if start % (ARENA_KB * 1024) or not perms.startswith("rw"):
            continue
        size, extra, j = end - start, r, i + 1
        while size < ARENA_KB * 1024 and j < len(unnamed) and unnamed[j][0] == start + size:
            size += unnamed[j][1] - unnamed[j][0]
            extra += unnamed[j][4]
            j += 1
        if size == ARENA_KB * 1024:
            arenas += 1
            rss += extra
    total = sum(m[4] for m in unnamed)
    return {"arena_like_blocks": arenas, "arena_rss_mib": round(rss / 1024, 1), "unnamed_mappings_rss_mib": round(total / 1024, 1),
            "all_mappings_rss_mib": round(sum(m[4] for m in maps) / 1024, 1),
            "rocksdb_library_rss_mib": round(sum(m[4] for m in maps if "rocksdb" in m[3]) / 1024, 1)}


def memory_summary(samples_path: str, container: str, nmt: list, progress_times: list) -> dict:
    """The container's memory as docker stats counts it, and its components at the highest in-container reading. Samples taken while jcmd ran
    (its own small JVM sits in the container) are left out."""
    skip = [(epoch(n["t"]) - 1, epoch(n["t"]) + 7) for n in nmt]
    records = [json.loads(line) for line in read(samples_path).splitlines() if line.strip()]
    records = [r for r in records if not any(a <= epoch(r["t"]) <= b for a, b in skip)]
    series = [(epoch(r["t"]), r["stats"][container]) for r in records if container in r.get("stats", {})]
    if not series:
        return {}
    others = {}
    for r in records:
        for name, value in r.get("stats", {}).items():
            if name != container:
                others[name] = max(value, others.get(name, 0))
    out = {"samples": len(series), "peak_mib": max(v for _, v in series), "first_mib": series[0][1], "other_containers_peak_mib": others}
    detail = [(epoch(r["t"]), r["detail"]) for r in records if "detail" in r and r["detail"]["current"]]
    if not detail:
        return out

    def parts(d: dict) -> dict:
        st = d["stat"]
        kind = lambda k, f: sum(p[f] for p in d["procs"] if p["kind"] == k) / 1024
        total = (d["current"] - st.get("inactive_file", 0)) / MIB
        shmem = st.get("shmem", 0) / MIB
        p = {"total_mib": total, "jvm_anon_mib": kind("jvm", "anon_kb"), "python_anon_mib": kind("python_worker", "anon_kb") + kind("python_driver", "anon_kb"),
             "jvm_pss_mib": kind("jvm", "pss_kb"), "python_pss_mib": kind("python_worker", "pss_kb") + kind("python_driver", "pss_kb"),
             "tmpfs_shmem_mib": shmem, "active_file_mib": st.get("active_file", 0) / MIB, "kernel_mib": st.get("kernel", 0) / MIB,
             "anon_mib": st.get("anon", 0) / MIB, "tmp_du_mib": d["tmp_kb"].get("/tmp", 0) / 1024,
             "python_processes": sum(1 for x in d["procs"] if x["kind"].startswith("python")),
             "python_worker_rss_mib": kind("python_worker", "rss_kb")}
        p["sum_of_parts_mib"] = p["jvm_anon_mib"] + p["python_anon_mib"] + p["tmpfs_shmem_mib"] + p["active_file_mib"] + p["kernel_mib"]
        p["unattributed_percent"] = 100 * (total - p["sum_of_parts_mib"]) / total
        return {k: round(v, 1) for k, v in p.items()}

    all_parts = [(t, parts(d)) for t, d in detail]
    # the JVM's own memory at the moment of each native summary (the last reading before it), to compare like with like
    out["jvm_anon_at_native_summary_mib"] = {}
    for n in nmt:
        before = [p for t, p in all_parts if t <= epoch(n["t"]) - 1]
        if before:
            out["jvm_anon_at_native_summary_mib"][n["when"]] = before[-1]["jvm_anon_mib"]
    first_batch = min(progress_times) if progress_times else None
    working = [p for _, p in all_parts if p["python_anon_mib"] > 0]
    out["at_peak"] = max((p for _, p in all_parts), key=lambda p: p["total_mib"])
    out["first_reading_with_the_job_up"] = working[0] if working else None
    idle = [p for t, p in all_parts if first_batch and t < first_batch]
    out["idle_before_the_first_batch"] = {k: median([p[k] for p in idle]) for k in idle[0]} if idle else None
    n = len(all_parts)
    out["median_by_fifth"] = [{k: round(median([p[k] for _, p in all_parts[i * n // 5:(i + 1) * n // 5]]), 1)
                               for k in ("total_mib", "jvm_anon_mib", "python_anon_mib", "tmpfs_shmem_mib", "active_file_mib")}
                              for i in range(5) if all_parts[i * n // 5:(i + 1) * n // 5]]
    out["max_of"] = {k: max(p[k] for _, p in all_parts)
                     for k in ("jvm_anon_mib", "python_anon_mib", "tmpfs_shmem_mib", "tmp_du_mib", "active_file_mib", "python_worker_rss_mib")}
    return out


PHASES = ("triggerExecution", "addBatch", "queryPlanning", "latestOffset", "getBatch", "walCommit", "commitOffsets")
ROCKS = ("rocksdbCommitCheckpointLatency", "rocksdbCommitFlushLatency", "rocksdbCommitFileSyncLatencyMs", "rocksdbCommitCompactLatency",
         "rocksdbSstFileSize", "rocksdbPinnedBlocksMemoryUsage", "rocksdbTotalBytesWritten", "rocksdbFilesCopied", "rocksdbBytesCopied")


def batch_summary(batches: list, progress: list, rows_target) -> dict:
    """Durations and phases of the batches that read (nearly) the full number of messages; the per-partition split of the limit rounds down.
    The first batch, which starts the query, is left out."""
    full = [b for b in batches if b["batch"] > 0 and b["rows"] > 0 and (rows_target is None or b["rows"] >= 0.9 * rows_target)]
    ids = {b["batch"] for b in full}
    ms = [b["ms"] for b in full]
    out = {"batches": len(batches), "used": len(full), "rows_median": median([b["rows"] for b in full]), "ms_median": median(ms), "ms_p95": p95(ms),
           "ms_median_first_50": median([b["ms"] for b in full[:50]])}
    pr = [p for p in progress if p["batchId"] in ids]
    if pr:
        out["phase_ms_median"] = {k: median([p["durationMs"].get(k, 0) for p in pr]) for k in PHASES}
        out["add_batch_share_of_trigger"] = round(out["phase_ms_median"]["addBatch"] / out["phase_ms_median"]["triggerExecution"], 3)
        ops = [p["stateOperators"][0] for p in pr if p.get("stateOperators")]
        out["state_operator"] = {"tasks_per_batch": median([o.get("numShufflePartitions") for o in ops]),
                                 "all_updates_ms_summed_over_tasks_median": median([o.get("allUpdatesTimeMs", 0) for o in ops]),
                                 "commit_ms_summed_over_tasks_median": median([o.get("commitTimeMs", 0) for o in ops]),
                                 "num_rows_total_last": ops[-1].get("numRowsTotal"), "memory_used_bytes_max": max(o.get("memoryUsedBytes", 0) for o in ops),
                                 "rocksdb_custom_median": {k: median([o.get("customMetrics", {}).get(k, 0) for o in ops]) for k in ROCKS}}
    return out


def plan_category(root: str) -> str:
    """What a SQL execution inside foreachBatch does, from the root of its physical plan."""
    if "InsertIntoHadoopFsRelation" in root:
        return "table file write"
    if "SaveIntoDataSource" in root:
        return "Kafka publish of triggers and clocks"
    return "count"


def job_times(event_dir: str) -> dict:
    """From Spark event logs: per micro-batch, the wall time of the SQL executions inside foreachBatch. The first count of a batch is the one
    that evaluates the stateful operator (the batch is persisted and counted once) and so holds the Python work and the state commit; the
    streaming query's own execution, whose plan root is the stateful operator, spans the whole foreachBatch."""
    out = {}
    for path in sorted(glob.glob(os.path.join(event_dir, "**", "events_*"), recursive=True)):
        executions = {}
        for line in read_event_log(path).splitlines():
            if "SQLExecutionStart" in line or "SQLExecutionEnd" in line or '"SparkListenerJobStart"' in line:
                e = json.loads(line)
                if e["Event"].endswith("SQLExecutionStart"):
                    executions[str(e["executionId"])] = {"root": e["sparkPlanInfo"]["nodeName"], "t0": e["time"]}
                elif e["Event"].endswith("SQLExecutionEnd"):
                    executions.get(str(e["executionId"]), {})["t1"] = e["time"]
                else:
                    x = e.get("Properties", {}).get("spark.sql.execution.id")
                    batch = e.get("Properties", {}).get("streaming.sql.batchId")
                    if x in executions and batch is not None:
                        executions[x]["batch"] = int(batch)
        whole = [v["t1"] - v["t0"] for v in executions.values() if "TransformWithState" in v["root"] and "t1" in v][1:]
        per_batch = {}
        for v in sorted(executions.values(), key=lambda v: v["t0"]):
            if v.get("batch", 0) > 0 and "t1" in v:
                cats = per_batch.setdefault(v["batch"], {})
                name = plan_category(v["root"])
                if name == "count":
                    name = "later counts, one per table" if "first count: stateful operator and state commit" in cats else "first count: stateful operator and state commit"
                cats[name] = cats.get(name, 0) + v["t1"] - v["t0"]
        names = sorted({c for v in per_batch.values() for c in v})
        out[os.path.basename(path)] = {"batches": len(per_batch), "whole_foreach_batch_ms_median": median(whole),
                                       "ms_per_batch_median": {c: median([v.get(c, 0) for v in per_batch.values()]) for c in names},
                                       "ms_per_batch_mean": {c: round(statistics.mean(v.get(c, 0) for v in per_batch.values())) for c in names}}
    return out


def one_run(session: str, name: str, rows, instrumented: bool) -> dict:
    base = os.path.join(OUT, f"{session}_{name}")
    text = read(f"{base}_out.txt")
    batches, progress = tagged(text, "BATCH"), tagged(text, "PROGRESS")
    nmt = nmt_summaries(f"{base}_nmt.txt")
    tag = session.split("-")[-1]
    run = {"session": session, "run_id": f"p6-p7c-{name}-{tag}", "rows_per_batch_target": rows, "instrumented": instrumented,
           "batch": batch_summary(batches, progress, rows)}
    starts = [epoch(b["ts"]) for b in batches if b["rows"] > 0]
    run["memory"] = memory_summary(f"{base}_samples.jsonl", f"{UC1}{name}-{tag}", nmt, starts)
    if instrumented:
        run["gc"] = gc_summary(text)
        run["native_memory"] = nmt
        run["jvm_mappings"] = {os.path.basename(f).rsplit("_", 1)[1][:-4]: arena_summary(mappings(read(f))) for f in sorted(glob.glob(f"{base}_smaps_*.txt"))}
    if name == "live5":
        data = [b for b in batches if b["rows"] > 0]
        run["data_batches"] = len(data)
        run["rows_median_live"] = median([b["rows"] for b in data])
    return run


def session_summary() -> dict:
    out = {}
    for path in sorted(glob.glob(os.path.join(OUT, "*_events.txt"))):
        name = os.path.basename(path)[: -len("_events.txt")]
        lines = [line for line in read(path).splitlines() if re.match(r"\d\d:\d\d:\d\d ", line)]
        t = [datetime.strptime(line[:8], "%H:%M:%S") for line in (lines[0], lines[-1])]
        text = "\n".join(lines)
        rec = {"start_local": lines[0][:8], "end_local": lines[-1][:8], "minutes": round(((t[1] - t[0]).seconds) / 60, 1),
               "done": os.path.exists(os.path.join(OUT, f"{name}_done.txt")),
               "rules_hash_before_and_after": text.count("rules.v1.json SHA-256") == 2 and text.count("83a631c1e2ae6823a228f4bf08264567c45968c11eba6e773eabe88b00586eb3") == 2,
               "seismic_listing_identical": "/seismic listing identical: True" in text, "no_service_restart": "no service restart" in text,
               "oom_events_zero": "oom events: 0" in text}
        stops = [line for line in lines if "STOPPED" in line]
        if stops:
            rec["aborted"] = stops[0][9:]
        out[name] = rec
    return out


def station_verdict(runs: dict) -> dict:
    """H7: the Python and state work of a batch and the reported state size at 5 (r136), 10 and 20 stations, all with 136 messages a batch."""
    points = {}
    for stations, name in ((5, "r136"), (10, "st10"), (20, "st20")):
        b = runs[name]["batch"]
        points[stations] = {"all_updates_ms_summed_over_tasks_median": b["state_operator"]["all_updates_ms_summed_over_tasks_median"],
                            "commit_ms_summed_over_tasks_median": b["state_operator"]["commit_ms_summed_over_tasks_median"],
                            "memory_used_bytes_max": b["state_operator"]["memory_used_bytes_max"], "ms_median": b["ms_median"],
                            "peak_mib": runs[name]["memory"]["peak_mib"], "python_anon_max_mib": runs[name]["memory"]["max_of"]["python_anon_mib"]}
    growth = points[20]["all_updates_ms_summed_over_tasks_median"] / points[5]["all_updates_ms_summed_over_tasks_median"] - 1
    return {"verdict": "CONFIRMED" if growth >= 0.5 else "RULED OUT" if abs(growth) <= 0.1 else "OPEN",
            "python_phase_growth_from_5_to_20_stations": round(growth, 3), "by_stations": points,
            "note": "memoryUsedBytes is reported as 0 by the state store with bounded memory, so the Python phase is the reading"}


def cost_per_message(runs: dict, lambda40: float) -> dict:
    points = [(runs[n]["batch"]["rows_median"], runs[n]["batch"]["ms_median"]) for n in ("r17", "r136", "r500", "r1000")]
    mx, my = sum(x for x, _ in points) / 4, sum(y for _, y in points) / 4
    b = sum((x - mx) * (y - my) for x, y in points) / sum((x - mx) ** 2 for x, _ in points)
    worst = max((y2 - y1) / (x2 - x1) for x1, y1 in points for x2, y2 in points if x2 > x1)
    return {"points_messages_ms": points, "fit_ms_per_message": round(b, 3), "steepest_pairwise_ms_per_message": round(worst, 3),
            "messages_per_second_at_40_stations_measured_by_dry_run": lambda40,
            "stability_limit_ms_per_message_at_that_rate": round(1000 / lambda40, 2), "stability_limit_ms_per_message_at_136": 7.35,
            "below_both_limits": worst < 7.35}


def verdicts(runs: dict, cost: dict) -> dict:
    inst = {n: r for n, r in runs.items() if r["instrumented"] and r["memory"].get("at_peak")}
    live = runs["live5"]["memory"]
    top = max((r["memory"]["at_peak"] for r in inst.values()), key=lambda p: p["total_mib"])
    base = live.get("idle_before_the_first_batch") or live.get("first_reading_with_the_job_up")
    out = {}
    shmem_growth = max(r["memory"]["max_of"]["tmpfs_shmem_mib"] - base["tmpfs_shmem_mib"] for r in inst.values())
    du = max(r["memory"]["at_peak"]["tmp_du_mib"] for r in inst.values())
    out["H1_tmpfs"] = {"verdict": "CONFIRMED" if shmem_growth >= 250 or du >= 300 else "RULED OUT" if shmem_growth < 50 else "OPEN",
                       "shmem_growth_from_idle_mib": round(shmem_growth, 1), "tmp_at_peak_max_mib": du,
                       "shmem_max_mib": max(r["memory"]["max_of"]["tmpfs_shmem_mib"] for r in inst.values())}
    # from the second fifth on: the first one holds the JVM start, whose small heap is not the job's steady state
    rises = {n: r["gc"]["heap_after_gc_floor_mib_by_fifth"][-1] - r["gc"]["heap_after_gc_floor_mib_by_fifth"][1] for n, r in inst.items() if r.get("gc")}
    live_rise = rises["live5"]
    out["H2_jvm_heap"] = {"verdict": "CONFIRMED" if max(rises.values()) >= 100 else "RULED OUT" if max(rises.values()) <= 30 else "OPEN",
                          "heap_after_gc_floor_rise_mib_second_to_last_fifth": rises, "live_run_rise_mib": live_rise,
                          "heap_committed_max_mib": max(max(r["gc"]["heap_committed_max_mib_by_fifth"]) for r in inst.values() if r.get("gc"))}
    py = max(r["memory"]["max_of"]["python_anon_mib"] for r in inst.values())
    by_fifth = [f["python_anon_mib"] for f in live["median_by_fifth"]]
    growth = by_fifth[-1] - by_fifth[1]
    worker_rss = max(r["memory"]["max_of"]["python_worker_rss_mib"] for r in inst.values())
    out["H3_python"] = {"verdict": "CONFIRMED" if worker_rss >= 300 and growth > 30 else "RULED OUT" if worker_rss < 150 and growth <= 30 else "OPEN",
                        "python_worker_rss_max_mib": worker_rss, "python_anon_max_mib": py, "python_anon_growth_live_second_to_last_fifth_mib": round(growth, 1),
                        "python_anon_by_fifth_live_mib": by_fifth, "python_processes_at_peak": top["python_processes"]}
    used = max(r["batch"]["state_operator"]["memory_used_bytes_max"] for r in inst.values() if r["batch"].get("state_operator")) / MIB
    pinned = max(r["batch"]["state_operator"]["rocksdb_custom_median"]["rocksdbPinnedBlocksMemoryUsage"] for r in inst.values() if r["batch"].get("state_operator")) / MIB
    native = {}
    for n, r in inst.items():
        for s in r.get("native_memory", []):
            anon = r["memory"]["jvm_anon_at_native_summary_mib"].get(s["when"])
            if "Total" in s["committed_mib"] and anon is not None:
                native[f"{n} {s['when']}"] = {"nmt_total_committed_mib": s["committed_mib"]["Total"], "jvm_anon_mib": anon,
                                              "not_in_nmt_at_least_mib": round(anon - s["committed_mib"]["Total"], 1)}
    untracked = max(v["not_in_nmt_at_least_mib"] for v in native.values())
    arenas = {f"{n} {when}": v for n, r in inst.items() for when, v in r.get("jvm_mappings", {}).items()}
    out["H4_rocksdb_native"] = {"verdict": "CONFIRMED" if used > 128 or untracked >= 200 else "RULED OUT" if used <= 128 and untracked < 200 else "OPEN",
                                "state_memory_used_max_mib": round(used, 1), "rocksdb_pinned_blocks_mib": round(pinned, 1),
                                "jvm_anon_not_in_nmt_max_mib": round(untracked, 1), "native_memory": native, "glibc_arena_blocks": arenas,
                                "rocksdb_library_rss_max_mib": max((v["rocksdb_library_rss_mib"] for v in arenas.values()), default=None),
                                "note": "the reading of the design (at least 200 MiB unexplained) is met, but it does not point at RocksDB: the state store reports 0 bytes of memory "
                                        "and a few MiB of pinned blocks, its library holds a few MiB, and the mappings show the untracked memory in glibc allocator arenas"}
    active = max(r["memory"]["max_of"]["active_file_mib"] for r in inst.values())
    out["H5_page_cache"] = {"verdict": "CONFIRMED" if active >= 200 else "RULED OUT" if active < 100 else "OPEN", "active_file_max_mib": active}
    ms = [runs[n]["batch"]["ms_median"] for n in ("r17", "r136", "r500", "r1000")]
    change = abs(ms[-1] - ms[0]) / ms[0]  # between 17 and 1,000 messages, the threshold of the design
    spread = (max(ms) - min(ms)) / min(ms)  # over all four runs: how much separate runs differ
    share = min(runs[n]["batch"]["add_batch_share_of_trigger"] for n in ("r17", "r136", "r500", "r1000"))
    grows = ms[-1] > 1.2 * ms[0]
    out["H6_fixed_cost_per_batch"] = {"verdict": "CONFIRMED" if not grows and change < 0.2 and share >= 0.6 else "RULED OUT" if grows and cost["fit_ms_per_message"] * 1000 > 0.5 * ms[0] else "OPEN",
                                      "ms_median_at_17_136_500_1000": ms, "change_from_17_to_1000_messages": round(change, 3), "spread_over_the_four_runs": round(spread, 3),
                                      "add_batch_share_min": share, "fit_ms_per_message": cost["fit_ms_per_message"]}
    out["H7_state_per_station"] = station_verdict(runs)
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    if os.path.exists(a.out):
        raise SystemExit(f"{a.out} exists: a result is not overwritten")
    runs = {name: one_run(session, name, rows, instrumented) for session, name, rows, instrumented in RUNS}
    dry = json.loads([line for line in read(os.path.join(ROOT, "out", "replay", "p7c_40st_dryrun_log.jsonl")).splitlines() if '"done"' in line][-1])
    lambda40 = dry["messages"] / 3600
    manifest = json.loads(read(os.path.join(OUT, "s0_manifest.json")))
    flagoff = json.loads(read(os.path.join(OUT, "flagoff_compare.json")))
    cost = cost_per_message(runs, lambda40)
    head = subprocess.run(["git", "-C", ROOT, "rev-parse", "HEAD"], capture_output=True, text=True, check=True).stdout.strip()
    hashes = {}
    for f in CODE_FILES:
        with open(os.path.join(ROOT, f), "rb") as h:
            hashes[f] = hashlib.sha256(h.read()).hexdigest()
    ncpu = int(subprocess.run(["docker", "info", "--format", "{{.NCPU}}"], capture_output=True, text=True, check=True).stdout)
    plain, inst = runs["r17-plain"]["batch"]["ms_median_first_50"], runs["r17"]["batch"]["ms_median_first_50"]
    result = {
        "phase": "7c", "code_head": head, "code_files_sha256_uncommitted": hashes, "code_note": CODE_NOTE,
        "docker_cpus": ncpu, "glibc_default_arena_limit": 8 * ncpu,
        "s0_download": {"files": manifest["count"], "bytes": manifest["total_bytes"], "not_ok": manifest["not_ok"], "date": "2019-07-06", "source": "public SCEDC bucket (scedc-pds)",
                        "dry_run_40_stations_one_hour": {"chunks": dry["chunks"], "messages": dry["messages"], "messages_per_second": lambda40,
                                                         "chunks_per_second": dry["chunks"] / 3600, "at_5_stations_messages_per_second": MESSAGES_PER_SECOND_5}},
        "flag_off_proof": flagoff,
        "overhead": {"ms_median_first_50_batches_without": plain, "with": inst, "change_percent": round(100 * (inst - plain) / plain, 1), "limit_percent": 10,
                     "ok": (inst - plain) / plain <= 0.10},
        "sessions": session_summary(),
        "runs": runs,
        "cost_per_message": cost,
        "job_times_from_event_log": job_times(os.path.join(ROOT, "out", "export", "p7c-s2b-a-eventlog")),
        "hypotheses": verdicts(runs, cost),
    }
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        json.dump(result, f, indent=1)
        f.write("\n")
    print(json.dumps({"overhead": result["overhead"], "cost_per_message": cost, "hypotheses": result["hypotheses"]}, indent=1))


if __name__ == "__main__":
    main()
