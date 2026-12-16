"""Phase 7b: what the existing UC1 logs say about its memory and its lag (host only; no cluster, nothing is rerun).

  python -B scripts/p7b_uc1_analysis.py --out docs/results/p7b-uc1-analysis.json

Inputs (out/logs, local and never committed; each file's size and SHA-256 go into the result): per run the UC1 job's `BATCH {...}` lines
(batch number, messages read, start time, duration) and the docker-stats sampler of the container (usage minus inactive file, one sample
every 4 s); and, committed, docs/results/p6e-memory-limit.json (chunk send to UC1 ready, for the lag against the batch duration).

Per run: the memory over the data period (thirds, the floor of ten equal buckets and its slope, the sawtooth, the idle level before the
first data batch, the peak and when it came), the batch duration over time and against the batch size, and the autocorrelation that makes
the within-run size fit unreliable. Across runs: the upper bound on the cost per message from the max-speed day runs (batches of
about 50,000 messages), and what it implies for a batch at 40 stations. The result also carries what these numbers cannot tell and the
probe design of 7c. Runs that are not evidence (p6-lat-m64-a, aborted by host power loss) are not read."""
import argparse
import csv
import hashlib
import json
import os
import re
import statistics
import sys
from datetime import datetime, timezone

sys.dont_write_bytecode = True
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LOGS = os.path.join(ROOT, "out", "logs")
RESULTS = os.path.join(ROOT, "docs", "results")
RUNS = {
    "p6-lat-m71-a": {"stats": "p6e_a_m71_spark_stats.csv", "container": "seismic-uc1-p6e-m71-a", "batches": "p6e_a_m71_live_uc1_out.txt",
                     "trigger_seconds": 1, "replay": "speed 1, one hour", "uc4_flag": True, "memory_json_key": "p6-lat-m71-a"},
    "p6-lat-m64-b": {"stats": "p6e_b_m64_spark_stats.csv", "container": "seismic-uc1-p6e-m64-b", "batches": "p6e_b_m64_live_uc1_out.txt",
                     "trigger_seconds": 1, "replay": "speed 1, one hour", "uc4_flag": True, "memory_json_key": "p6-lat-m64-b"},
    "p6-live-dev-a": {"stats": "p6dacc_a_spark_stats.csv", "container": "seismic-uc1-p6dacc-a", "batches": "p6dacc_a_live_uc1_out.txt",
                      "trigger_seconds": 15, "replay": "speed max, one day", "uc4_flag": True, "memory_json_key": "p6-live-dev-a (6d)"},
    "p4-live-dev-a": {"stats": "p4g_a_stats.csv", "container": "seismic-uc1-p4g-a", "batches": "p4g_a_live_uc1_out.txt",
                      "trigger_seconds": 10, "replay": "speed max, one day", "uc4_flag": False, "memory_json_key": None},
}
EXCLUDED = {"p6-lat-m64-a": "aborted by host power loss, not evidence"}
STATIONS_NOW, STATIONS_FULL = 5, 40
LIMIT_MIB = 2048


def sha256(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def mib(text: str) -> float:
    m = re.match(r"([\d.]+)(KiB|MiB|GiB)", text.strip())
    return float(m[1]) * {"KiB": 1 / 1024, "MiB": 1, "GiB": 1024}[m[2]]


def epoch(text: str) -> float:
    d = datetime.fromisoformat(text.replace("Z", "+00:00"))
    return (d if d.tzinfo else d.replace(tzinfo=timezone.utc)).timestamp()


def read_batches(path: str) -> list:
    """[(batch, rows, start_epoch_s, ms)] in the order of the log."""
    out = []
    with open(path, encoding="utf-8", errors="replace") as f:
        for line in f:
            if line.startswith("BATCH "):
                r = json.loads(line[6:])
                out.append((r["batch"], r["rows"], epoch(r["ts"]), r["ms"]))
    return out


def read_series(path: str, container: str) -> list:
    """[(epoch_s, MiB)] of one container (the sampler's local time is UTC, as the batch times are)."""
    out = []
    with open(path, encoding="utf-8") as f:
        for r in csv.reader(f):
            if len(r) >= 3 and r[1] == container:
                out.append((epoch(r[0]), mib(r[2].split("/")[0])))
    return out


def fit_line(x: list, y: list) -> dict:
    """Least squares y = a + b x with the squared correlation."""
    n = len(x)
    mx, my = sum(x) / n, sum(y) / n
    sxx = sum((v - mx) ** 2 for v in x)
    syy = sum((v - my) ** 2 for v in y)
    sxy = sum((u - mx) * (v - my) for u, v in zip(x, y))
    b = sxy / sxx if sxx else 0.0
    return {"a": my - b * mx, "b": b, "r2": (sxy * sxy / (sxx * syy)) if sxx and syy else 0.0, "n": n}


def pearson(x: list, y: list) -> float:
    f = fit_line(x, y)
    r = f["r2"] ** 0.5
    return r if f["b"] >= 0 else -r


def pct(values: list, q: float) -> float:
    s = sorted(values)
    return s[min(len(s) - 1, int(q * (len(s) - 1) + 0.5))]


def parts(samples: list, t0: float, t1: float, n: int) -> list:
    """The samples of [t0, t1) cut into n equal time buckets (list of lists of MiB)."""
    out = [[] for _ in range(n)]
    for t, v in samples:
        if t0 <= t < t1:
            out[min(n - 1, int((t - t0) / (t1 - t0) * n))].append(v)
    return out


def memory_summary(samples: list, t0: float, t1: float) -> dict:
    """Memory over the data period [t0, t1): peak and when, thirds, the floor (minimum of each tenth), its slope after the first three tenths
    in MiB per minute, the sawtooth (mean of maximum minus minimum per tenth from the fourth on)."""
    inside = [(t, v) for t, v in samples if t0 <= t < t1]
    peak_t, peak_v = max(inside, key=lambda s: s[1])
    thirds = [{"min": round(min(p), 1), "mean": round(statistics.mean(p), 1), "max": round(max(p), 1)} for p in parts(samples, t0, t1, 3) if p]
    tenths = parts(samples, t0, t1, 10)
    width_min = (t1 - t0) / 10 / 60
    pts = [((i + 0.5) * width_min, min(p)) for i, p in enumerate(tenths) if i >= 3 and p]
    f = fit_line([p[0] for p in pts], [p[1] for p in pts])
    return {"data_period_min": round((t1 - t0) / 60, 1), "samples": len(inside), "peak_mib": round(peak_v, 1),
            "peak_at_min_of_data_period": round((peak_t - t0) / 60, 1), "thirds_mib": thirds,
            "floor_mib_by_tenth": [round(min(p), 1) for p in tenths if p],
            "floor_slope_mib_per_min_after_30_percent": round(f["b"], 3), "floor_slope_r2": round(f["r2"], 3),
            "floor_slope_mib_over_the_rest_of_the_period": round(f["b"] * (t1 - t0) / 60 * 0.7, 1),
            "sawtooth_mib_mean_max_minus_min_per_tenth": round(statistics.mean(max(p) - min(p) for i, p in enumerate(tenths) if i >= 3 and p), 1)}


def batch_summary(b: list) -> dict:
    """Duration and size of the batches (the first batch, which starts the query, is left out of the fits)."""
    d = [x for x in b if x[0] > 0]
    rows, ms = [x[1] for x in d], [x[3] for x in d]
    third = [ms[i * len(ms) // 3:(i + 1) * len(ms) // 3] for i in range(3)]
    by_no = fit_line([x[0] for x in d], ms)
    size = fit_line(rows, ms)
    prev = [(d[i][1], d[i - 1][3]) for i in range(1, len(d))]
    gaps = [(d[i][2] - d[i - 1][2]) for i in range(1, len(d))]
    rate = [d[i][1] / g for i, g in zip(range(1, len(d)), gaps) if g > 0]
    return {"batches": len(b), "first_batch_ms": b[0][3], "rows_total": sum(x[1] for x in b),
            "rows_median": statistics.median(rows), "rows_min": min(rows), "rows_max": max(rows),
            "ms_median": statistics.median(ms), "ms_p95": pct(ms, 0.95), "ms_max": max(ms),
            "ms_median_of_all_batches_with_the_first": statistics.median(x[3] for x in b),
            "ms_median_by_third_of_the_batches": [statistics.median(t) for t in third],
            "ms_slope_per_100_batches": round(by_no["b"] * 100, 1), "ms_slope_r2": round(by_no["r2"], 3),
            "fit_ms_on_rows": {"a_ms": round(size["a"]), "b_ms_per_row": round(size["b"], 4), "r2": round(size["r2"], 3)},
            "corr_rows_with_duration_of_the_same_batch": round(pearson(rows, ms), 3),
            "corr_rows_with_duration_of_the_previous_batch": round(pearson([p[0] for p in prev], [p[1] for p in prev]), 3),
            "rows_per_second_between_batch_starts_median": round(statistics.median(rate), 2)}


def one(name: str, spec: dict, memory_json: dict) -> dict:
    b = read_batches(os.path.join(LOGS, spec["batches"]))
    s = read_series(os.path.join(LOGS, spec["stats"]), spec["container"])
    data = [x for x in b if x[1] > 0 and x[0] > 0] if b[0][1] == 0 else b
    t0 = data[0][2] if b[0][1] == 0 else b[0][2]
    t1 = b[-1][2] + b[-1][3] / 1000
    first_end = b[0][2] + b[0][3] / 1000
    idle = [v for t, v in s if first_end <= t < t0] if b[0][1] == 0 else []
    out = {"trigger_seconds": spec["trigger_seconds"], "replay": spec["replay"], "uc4_flag": spec["uc4_flag"], "container": spec["container"],
           "stations": STATIONS_NOW, "batch": batch_summary(b), "memory": memory_summary(s, t0, t1),
           "memory_idle_before_the_data_mib": ({"samples": len(idle), "median": round(statistics.median(idle), 1), "max": round(max(idle), 1)} if idle else None),
           "memory_after_the_last_batch_mib": None}
    after = [v for t, v in s if t >= t1]
    if after:
        out["memory_after_the_last_batch_mib"] = {"samples": len(after), "seconds_about": round(len(after) * 4), "median": round(statistics.median(after), 1),
                                                  "max": round(max(after), 1), "overall_peak_is_after_the_last_batch": max(after) > out["memory"]["peak_mib"]}
    if spec["memory_json_key"] and spec["memory_json_key"] in memory_json["stages"]:
        st = memory_json["stages"][spec["memory_json_key"]]
        out["from_p6e_memory_limit_json"] = {"uc1_peak_mib": st["uc1"]["peak_mib"], "uc1_batches": st["uc1_batches"]["batches"]}
        lag = st.get("chunk_send_to_uc1_ready_s")
        if lag:
            ub = st["uc1_batches"]
            out["lag_against_batch_duration"] = {"chunk_send_to_ready_s_median": lag["median"], "chunk_send_to_ready_s_p95": lag["p95"],
                                                  "ratio_median": round(lag["median"] / (ub["duration_ms_median"] / 1000), 2),
                                                  "ratio_p95": round(lag["p95"] / (ub["duration_ms_p95"] / 1000), 2)}
    return out


def cross_run(runs: dict) -> dict:
    day = {k: v for k, v in runs.items() if v["replay"].startswith("speed max")}
    live = {k: v for k, v in runs.items() if v["replay"].startswith("speed 1")}
    lam5 = statistics.mean(v["batch"]["rows_total"] / 3600 for v in live.values())
    lam40 = lam5 * STATIONS_FULL / STATIONS_NOW
    bound = {k: v["batch"]["ms_median"] / v["batch"]["rows_median"] for k, v in day.items()}  # ms per message including the fixed cost: an upper bound on b
    b_bound = max(bound.values())
    d5 = statistics.mean(v["batch"]["ms_median"] for v in live.values())
    return {
        "messages_per_second_at_5_stations": round(lam5, 2), "messages_per_second_at_40_stations_if_proportional": round(lam40, 1),
        "ms_per_message_upper_bound_from_the_day_runs": {k: round(v, 3) for k, v in bound.items()},
        "fit_ms_per_message_inside_the_live_runs": {k: v["batch"]["fit_ms_on_rows"]["b_ms_per_row"] for k, v in live.items()},
        "stability_limit_b_ms_per_message_at_40_stations": round(1000 / lam40, 2),
        "plan_requirement_b_times_lambda_below": 0.5,
        "b_times_lambda_at_40_stations_with_the_day_bound": round(b_bound / 1000 * lam40, 4),
        "b_times_lambda_at_40_stations_with_the_live_fit": round(max(v["batch"]["fit_ms_on_rows"]["b_ms_per_row"] for v in live.values()) / 1000 * lam40, 2),
        "batch_ms_at_40_stations_if_only_the_row_count_scaled_and_b_were_the_day_bound": round(d5 / (1 - b_bound / 1000 * lam40)),
        "mean_batch_ms_median_of_the_two_live_runs": round(d5),
        "ratio_live_fit_to_day_bound": round(statistics.mean(v["batch"]["fit_ms_on_rows"]["b_ms_per_row"] for v in live.values()) / b_bound),
        "what_this_means": "the two estimates of the cost per message differ by the factor ratio_live_fit_to_day_bound: the day runs bound it, the fits inside the "
                           "live runs (r2 about 0.1, rows confounded with the previous batch) give a value at which 40 stations could not keep up when it exceeds "
                           "the stability limit. Which one holds is decided by the batch-size sweep of 7c, not by these logs."}


TEXT = {
    "can_tell": [
        "batch duration is about the same whether a batch reads a few dozen messages (live runs, 1 s trigger) or about 50,000 (max-speed day runs): the duration is mostly a cost per batch, not per message (batch.ms_median against batch.rows_median, across_runs.ms_per_message_upper_bound_from_the_day_runs)",
        "the lag of a chunk (send to UC1 ready) is a small multiple of the batch duration (lag_against_batch_duration.ratio_median and ratio_p95), so it follows the batch duration",
        "memory is not a straight climb: it steps up early in the data period, then moves in a sawtooth; the thirds, the floor by tenth, the floor slope and the sawtooth are in the memory block of each run",
        "in the day runs the container stays near its peak for minutes after the last batch (memory_after_the_last_batch_mib: samples, median, and whether the overall peak lies there); the hour runs have only a few samples after the last batch because the container stops",
        "every run ramps from the idle level (memory_idle_before_the_data_mib) to the working level within the first thirds of the data period, before any slow climb could show",
        "the level of the day runs against the hour runs and the flag on against off, as measured (memory.peak_mib)",
    ],
    "cannot_tell": [
        "which component holds the memory (JVM heap, Python workers, RocksDB, tmpfs /tmp, page cache): docker stats is one total",
        "where the seconds of a batch go (planning, Kafka read, Python and state, table files and HDFS renames, Kafka publish, commit): the logs hold only the total",
        "the cost per message inside the live runs: the rows of a batch are the arrivals during the previous batch, so rows and duration move together without a cause (corr_rows_with_duration_of_the_previous_batch)",
        "how the cost per batch grows with the stations: all runs have 5 stations (12 state keys of one or two stations each); the state of a key grows with its stations",
        "whether the late peak is a trend or the top of a plateau: the floor of the tenths is as noisy as the sawtooth (floor_slope_r2), so one hour per run does not settle it",
        "anything about 40 stations in memory: it is not projected from these logs",
    ],
}

PROBE = {
    "hypotheses": {
        "H1_tmpfs": {"what": "/tmp (512 MiB tmpfs: RocksDB files, Spark scratch) fills and counts as shmem", "reading": "memory.stat shmem and du -s /tmp every 4 s",
                     "confirmed_if": "shmem grows by at least 250 MiB from the idle level to the peak or /tmp holds at least 300 MiB at the peak", "ruled_out_if": "shmem grows by less than 50 MiB"},
        "H2_jvm_heap": {"what": "driver heap grows with the batch count (UI and listener retention)", "reading": "JVM heap after each GC (-Xlog:gc to stdout) against the batch number; the 896 MiB -Xmx is the cap",
                        "confirmed_if": "the heap floor after GC rises by at least 100 MiB over a session", "ruled_out_if": "the floor stays within 30 MiB while the container grows"},
        "H3_python": {"what": "Python workers (pandas copies, JSON state per key, fragmentation)", "reading": "ps RSS of each Python worker every 4 s",
                      "confirmed_if": "the workers hold at least 300 MiB at the peak and grow", "ruled_out_if": "they hold less than 150 MiB and stay flat"},
        "H4_rocksdb_native": {"what": "RocksDB native memory above its 128 MiB bound", "reading": "memoryUsedBytes of stateOperators in the progress record; anon minus heap minus Python",
                              "confirmed_if": "memoryUsedBytes above 128 MiB or an unexplained anon share of at least 200 MiB", "ruled_out_if": "memoryUsedBytes at most 128 MiB and the shares add up"},
        "H5_page_cache": {"what": "page cache that docker stats counts (active file)", "reading": "memory.stat file and active_file against anon",
                          "confirmed_if": "the file share is at least 200 MiB at the peak", "ruled_out_if": "below 100 MiB"},
        "H6_fixed_cost_per_batch": {"what": "the 5 s per batch is a cost per batch (tasks, checkpoint and table commits to HDFS, Kafka publish), not per message",
                                    "reading": "durationMs of every progress record (triggerExecution, addBatch, walCommit, commitOffsets, latestOffset, queryPlanning) and the batch-size sweep",
                                    "confirmed_if": "duration changes by less than 20 % between 17 and 1,000 messages per batch and one phase holds at least 60 % of it", "ruled_out_if": "the duration grows in proportion to the batch size"},
        "H7_state_per_station": {"what": "state per key (and so the cost per batch) grows with the stations", "reading": "numRowsTotal and memoryUsedBytes of stateOperators and the python load/dump time at 5, 10, 20 stations",
                                 "confirmed_if": "memoryUsedBytes or the Python phase grows by at least 50 % from 5 to 20 stations", "ruled_out_if": "within 10 %"},
    },
    "sessions_at_most_40_minutes_each": [
        {"id": "S0", "minutes": 25, "what": "download of the 35 missing station files of 2019-07-06 (about 0.4 GB; list and sizes first, owner's OK) and a dry run of the 40-station hour; moved here from 7e because the station sweep needs the data", "writes": "data/waveforms on D: only"},
        {"id": "S1", "minutes": 35, "what": "batch-size sweep A on the scratch topic p6.lat-m71-a.waveform.chunks (61,200 messages, kept): UC1 with the UC4 flag, 1 s trigger, 17 and then 136 messages per batch, 150 batches each (2,550 and 20,400 messages), fresh run id and checkpoint; the first 50 batches once with and once without the sampler", "writes": "/spike/phase7 and p6.p7c-* topics only"},
        {"id": "S2", "minutes": 30, "what": "batch-size sweep B on the same topic: 500 messages per batch (120 batches) and 1,000 (60 batches)", "writes": "same"},
        {"id": "S3", "minutes": 40, "what": "5 stations at speed 1: 5 idle minutes, then 30 minutes of data: idle level, ramp, a progress record per batch, all component readings", "writes": "same"},
        {"id": "S4a", "minutes": 35, "what": "station sweep, 10 stations (station list of the producer): 150 batches at the arrival batch size; run only if S1-S3 leave H6 or H7 open", "writes": "same"},
        {"id": "S4b", "minutes": 35, "what": "the same with 20 stations, same condition", "writes": "same"},
    ],
    "topic_and_length_limits": "uc1_triggers.py reads p2.*, p3.* and p6.* only and publishes UC4 features to p6.* only, so the probe topics are p6.p7c-* (no code change); the sweep sizes are chosen so that 61,200 messages give the stated batch counts",
    "instrumentation_additive_default_off": ["SPARK_EXTRA_JAVA_OPTIONS in spark-submit.ps1 (empty keeps today's command line)",
                                             "--progress-log in launch.py writes StreamingQueryProgress as JSON lines (no data path change)",
                                             "scripts/p7c-sample.ps1: read-only docker exec of memory.stat, ps and du every 4 s, one shot per read"],
    "probe_overhead_gate": "the median batch duration with the sampler on is within 10 % of the one without (the first sweep batches run once with and once without)",
    "stop_rules": "no OOM, no restart or exit 137 of Kafka, NameNode or DataNode, stack below 5.5 GiB, mains Online with the power watchdog, rules.v1.json hash before and after, /seismic listing identical",
}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    if os.path.exists(a.out):
        raise SystemExit(f"{a.out} exists: a result is not overwritten")
    with open(os.path.join(RESULTS, "p6e-memory-limit.json"), encoding="utf-8") as f:
        memory_json = json.load(f)
    runs = {name: one(name, spec, memory_json) for name, spec in RUNS.items()}
    sources = {}
    for spec in RUNS.values():
        for k in ("stats", "batches"):
            p = os.path.join(LOGS, spec[k])
            sources[f"out/logs/{spec[k]}"] = {"bytes": os.path.getsize(p), "sha256": sha256(p)}
    sources["docs/results/p6e-memory-limit.json"] = {"bytes": os.path.getsize(os.path.join(RESULTS, "p6e-memory-limit.json")),
                                                     "sha256": sha256(os.path.join(RESULTS, "p6e-memory-limit.json"))}
    result = {"phase": "7b", "limit_mib": LIMIT_MIB, "excluded_runs": EXCLUDED, "sources": sources, "runs": runs, "across_runs": cross_run(runs),
              **TEXT, "probe_design_7c": PROBE}
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        json.dump(result, f, indent=1)
        f.write("\n")
    print(json.dumps({k: result[k] for k in ("across_runs",)}, indent=1))


if __name__ == "__main__":
    main()
