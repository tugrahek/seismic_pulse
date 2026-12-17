"""Phase 7d: each fix against the 7c baseline, from the logs of scripts/p7d.ps1 and 7c (nothing is rerun).

  python -B scripts/p7d_report.py --out docs/results/p7d-fixes.json

Per session (out/p7d/<name>-<tag>_events.txt names its configuration): the 136-message sweep and the real-speed slice, read with the same
readers as 7c (p7c_report). The lag is the one of 6e: for every complete feature record, the time from the sending of the chunk that
completes its 3 s window to the moment UC1 had it ready (ready_wall_ms - (chunk end + replay offset)). Flatness is the slope of the
container's memory over the last 20 minutes of data. Baselines: 7c's r136 sweep (s1-a) and real-speed run (s3-a, 30 minutes)."""
import argparse
import glob
import hashlib
import json
import os
import re
import subprocess
import sys

sys.dont_write_bytecode = True
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "scripts"))
import p7c_report as r  # noqa: E402

OUT = os.path.join(ROOT, "out", "p7d")
OUT7C = os.path.join(ROOT, "out", "p7c")
WINDOW_MS, CHUNK_MS = 3000, 2000  # as check_p6e.py
GATE = {"peak_mib": 1800, "slope_mib_per_10_min": 5, "lag_s_median": 3.0, "lag_s_p95": 5.0}
CODE_FILES = ("src/jobs/uc1_triggers.py", "scripts/spark-submit.ps1", "scripts/p7d.ps1", "scripts/p7d_report.py")


def lag_of(triggers_path: str, wave_log: str) -> dict:
    """Seconds from the sending of the completing chunk to ready in UC1, over every complete feature record."""
    offset = json.loads(r.read(wave_log).splitlines()[0])["replay_offset_ms"]
    values = []
    for line in r.read(triggers_path).splitlines():
        m = json.loads(line)
        if m.get("type") == "trigger_features" and m.get("status") == "ok" and m.get("ready_wall_ms") is not None:
            window_end = m["trigger_event_ms"] + WINDOW_MS
            chunk_end = -(-window_end // CHUNK_MS) * CHUNK_MS
            values.append((m["ready_wall_ms"] - (chunk_end + offset)) / 1000)
    if not values:
        return {"n": 0}
    return {"n": len(values), "median": round(r.median(values), 3), "p95": round(r.p95(values), 3), "max": round(max(values), 3)}


def slope(samples: list, t0: float, t1: float) -> float:
    """MiB per 10 minutes, least squares over the samples of [t0, t1]."""
    pts = [(t, v) for t, v in samples if t0 <= t <= t1]
    mx, my = sum(t for t, _ in pts) / len(pts), sum(v for _, v in pts) / len(pts)
    sxx = sum((t - mx) ** 2 for t, _ in pts)
    return round(sum((t - mx) * (v - my) for t, v in pts) / sxx * 600, 1) if sxx else 0.0


def floor_slope(samples: list, t0: float, t1: float, bucket_s: float = 180.0) -> dict:
    """The same slope over the minimum of each 3-minute bucket (my addition to the gate: JVM memory moves in a sawtooth of 100-200 MiB, which a
    straight line over 20 minutes picks up by its phase); and the largest drop and rise between two buckets."""
    mins = []
    t = t0
    while t + bucket_s <= t1 + 1e-6:
        vals = [v for ts, v in samples if t <= ts < t + bucket_s]
        if vals:
            mins.append((t + bucket_s / 2, min(vals)))
        t += bucket_s
    return {"bucket_minutes": bucket_s / 60, "minima_mib": [round(v) for _, v in mins], "slope_mib_per_10_min": slope(mins, t0, t1)}


def gc_total_ms(text: str) -> float:
    return round(sum(float(m[1]) for m in re.finditer(r"GC\(\d+\) Pause [^\n]*? ([\d.]+)ms", text)), 1)


def run_readings(base: str, container: str, rows) -> dict:
    """One job run: batches, phases, state times, memory, arenas, GC."""
    text = r.read(f"{base}_out.txt")
    batches, progress = r.tagged(text, "BATCH"), r.tagged(text, "PROGRESS")
    nmt = r.nmt_summaries(f"{base}_nmt.txt")
    starts = [r.epoch(b["ts"]) for b in batches if b["rows"] > 0]
    memory = r.memory_summary(f"{base}_samples.jsonl", container, nmt, starts)
    b = r.batch_summary(batches, progress, rows)
    maps = {os.path.basename(f).rsplit("_", 1)[1][:-4]: r.arena_summary(r.mappings(r.read(f))) for f in sorted(glob.glob(f"{base}_smaps_*.txt"))}
    gc = r.gc_summary(text)
    state = b.get("state_operator") or {}
    return {"batches": b["used"], "rows_median": b["rows_median"], "batch_ms_median": b["ms_median"], "batch_ms_p95": b["ms_p95"],
            "add_batch_ms_median": b.get("phase_ms_median", {}).get("addBatch"),
            "state_commit_ms_summed_over_tasks_median": state.get("commit_ms_summed_over_tasks_median"),
            "state_updates_ms_summed_over_tasks_median": state.get("all_updates_ms_summed_over_tasks_median"),
            "rocksdb_file_sync_ms_median": state.get("rocksdb_custom_median", {}).get("rocksdbCommitFileSyncLatencyMs"),
            "tasks_per_batch": state.get("tasks_per_batch"),
            "peak_mib": memory.get("peak_mib"), "idle_before_data_mib": (memory.get("idle_before_the_first_batch") or {}).get("total_mib"),
            "at_peak": memory.get("at_peak"), "arenas": maps,
            "gc_pause_ms_total": gc_total_ms(text), "gc_collections": gc.get("collections"),
            "heap_after_gc_floor_mib_by_fifth": gc.get("heap_after_gc_floor_mib_by_fifth"), "heap_committed_max_mib_by_fifth": gc.get("heap_committed_max_mib_by_fifth")}


def samples_of(path: str, container: str) -> list:
    out = []
    for line in r.read(path).splitlines():
        rec = json.loads(line)
        if container in rec.get("stats", {}):
            out.append((r.epoch(rec["t"]), rec["stats"][container]))
    return out


def live_extras(base: str, container: str, triggers: str, wave_log: str, minutes: int) -> dict:
    log = [json.loads(x) for x in r.read(wave_log).splitlines()]
    wall_zero = log[0]["wall_zero_ms"] / 1000
    s = samples_of(f"{base}_samples.jsonl", container)
    end = wall_zero + minutes * 60
    last = min(20, minutes - 2)
    return {"data_minutes": minutes, "stations": len(log[0]["stations"]), "messages": log[-1]["messages"], "lag_s": lag_of(triggers, wave_log),
            "slope_mib_per_10_min_over_last_minutes": {"minutes": last, "value": slope(s, end - last * 60, end)},
            "floor_of_3_minute_buckets_over_last_minutes": floor_slope(s, end - last * 60, end)}


def session(path: str) -> dict:
    name = os.path.basename(path)[: -len("_events.txt")]
    lines = r.read(path).splitlines()
    head = lines[0]
    m = re.search(r"session (\S+) tag (\S+) kind (\S+) \(arena='([^']*)' changelog=(\S+) partitions=(\d+) driver=(\S+) stations=(\S+?)(?: fetchwait=(-?\d+))?\)", head)
    nm, tag, kind = m[1], m[2], m[3]
    text = "\n".join(lines)
    stamps = [line[:8] for line in lines if re.match(r"\d\d:\d\d:\d\d ", line)]
    t = [r.datetime.strptime(x, "%H:%M:%S") for x in (stamps[0], stamps[-1])]
    out = {"kind": kind, "config": {"malloc_arena_max": m[4] or "glibc default", "changelog_checkpointing": m[5] == "True",
                                    "shuffle_partitions": int(m[6]) or 12, "driver_memory": m[7], "stations": m[8],
                                    "kafka_fetch_max_wait_ms": int(m[9]) if m[9] and int(m[9]) >= 0 else "default (500)"},
           "start_local": stamps[0], "minutes": round((t[1] - t[0]).seconds / 60, 1), "done": os.path.exists(os.path.join(OUT, f"{name}_done.txt")),
           "rules_hash_before_and_after": text.count("83a631c1e2ae6823a228f4bf08264567c45968c11eba6e773eabe88b00586eb3") == 2,
           "seismic_listing_identical": "/seismic listing identical: True" in text, "no_service_restart": "no service restart" in text,
           "oom_events_zero": "oom events: 0" in text}
    if "STOPPED" in text:
        out["aborted"] = next(line for line in lines if "STOPPED" in line)[9:]
        return out
    base = os.path.join(OUT, name)
    if kind == "screen":
        out["sweep_r136"] = run_readings(f"{base}_r136", f"seismic-uc1-p7d-{nm}-r136-{tag}", 136)
    if kind in ("screen", "live", "gate"):
        minutes = 30 if kind == "gate" else 12
        live = run_readings(f"{base}_live", f"seismic-uc1-p7d-{nm}-live-{tag}", None)
        live.update(live_extras(f"{base}_live", f"seismic-uc1-p7d-{nm}-live-{tag}", os.path.join(OUT, f"{name}_live_triggers.jsonl"),
                                os.path.join(ROOT, "out", "replay", f"p7d_{nm}_live_{tag}_wave_log.jsonl"), minutes))
        out["live"] = live
    if kind == "correct":
        # no switch was passed to these runs, so the defaults of the final code apply (the session line only records the switches)
        out["config"] = dict(out["config"], malloc_arena_max="2 (default of uc1_triggers in spark-submit.ps1)", changelog_checkpointing=True, shuffle_partitions=4,
                             note="effective: the adopted defaults; the switches passed were none")
        compare = os.path.join(OUT, f"{name}_compare.json")
        out["rows_equal_to_279b7ec"] = json.loads(r.read(compare))
    return out


def read_stage_times(event_dir: str) -> dict:
    """Median wall time (ms) of the stages of the first job of each micro-batch (the count that runs the stateful operator): stage 0 reads Kafka,
    stage 1 is the stateful stage, stage 2 the final count; over every event file of the folder (a long run's log rolls over)."""
    per = {}
    for path in sorted(glob.glob(os.path.join(event_dir, "**", "events_*"), recursive=True)):
        jobs, done = {}, {}
        for line in r.read_event_log(path).splitlines():
            if '"SparkListenerJobStart"' in line:
                e = json.loads(line)
                batch = e["Properties"].get("streaming.sql.batchId")
                if batch is not None and int(batch) > 0:
                    jobs[e["Job ID"]] = (int(batch), e["Stage IDs"])
            elif '"SparkListenerStageCompleted"' in line:
                st = json.loads(line)["Stage Info"]
                if st.get("Submission Time") is not None:
                    done[st["Stage ID"]] = st["Completion Time"] - st["Submission Time"]
        first = {}
        for job, (batch, ids) in sorted(jobs.items()):
            first.setdefault(batch, ids)
        for ids in first.values():
            for k, stage in enumerate(sorted(i for i in ids if i in done)):
                per.setdefault(k, []).append(done[stage])
    return {f"stage_{k}_ms_median": r.median(v) for k, v in sorted(per.items())} | {"batches": len(per.get(0, []))}


def baselines() -> dict:
    sweep = run_readings(os.path.join(OUT7C, "s1-a_r136"), "seismic-uc1-p7c-r136-a", 136)
    live = run_readings(os.path.join(OUT7C, "s3-a_live5"), "seismic-uc1-p7c-live5-a", None)
    live.update(live_extras(os.path.join(OUT7C, "s3-a_live5"), "seismic-uc1-p7c-live5-a", os.path.join(OUT, "7c-live5_triggers.jsonl"),
                            os.path.join(ROOT, "out", "replay", "p7c_live5_a_wave_log.jsonl"), 30))
    return {"sweep_r136_7c_s1": sweep, "live_30_min_7c_s3": live}


def gate_of(live: dict) -> dict:
    checks = {"peak_at_most_1800_mib": live["peak_mib"] <= GATE["peak_mib"],
              "flat_at_most_5_mib_per_10_min": live["slope_mib_per_10_min_over_last_minutes"]["value"] <= GATE["slope_mib_per_10_min"],
              "lag_median_at_most_3_s": live["lag_s"]["median"] <= GATE["lag_s_median"], "lag_p95_at_most_5_s": live["lag_s"]["p95"] <= GATE["lag_s_p95"]}
    return {**checks, "pass": all(checks.values())}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    if os.path.exists(a.out):
        raise SystemExit(f"{a.out} exists: a result is not overwritten")
    sessions = {os.path.basename(p)[: -len("_events.txt")]: session(p) for p in sorted(glob.glob(os.path.join(OUT, "*_events.txt")), key=os.path.getmtime)}
    for s in sessions.values():
        if s["kind"] == "gate" and "live" in s:
            s["gate"] = gate_of(s["live"])
    head = subprocess.run(["git", "-C", ROOT, "rev-parse", "HEAD"], capture_output=True, text=True, check=True).stdout.strip()
    hashes = {}
    for f in CODE_FILES:
        with open(os.path.join(ROOT, f), "rb") as h:
            hashes[f] = hashlib.sha256(h.read()).hexdigest()
    events = os.path.join(ROOT, "out", "export", "p7d-l0-a-eventlog")
    result = {"phase": "7d", "code_head": head, "code_files_sha256_uncommitted": hashes, "gate": GATE, "baselines_7c": baselines(), "sessions": sessions,
              "job_times_real_speed_baseline": r.job_times(events) if os.path.isdir(events) else None,
              "first_job_stage_times": {"real_speed_baseline_l0": read_stage_times(events),
                                        "prefilled_7c_s2b": read_stage_times(os.path.join(ROOT, "out", "export", "p7c-s2b-a-eventlog")),
                                        "real_speed_with_fetch_wait_10_ms_dg": read_stage_times(os.path.join(ROOT, "out", "export", "p7d-dg-a-eventlog"))}}
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        json.dump(result, f, indent=1)
        f.write("\n")
    for k, v in sessions.items():
        live = v.get("live") or {}
        print(k, v.get("gate"), live.get("lag_s"), live.get("peak_mib"))


if __name__ == "__main__":
    main()
