"""Phase 7h: Experiment 5 (performance), the figures and the result file from the logs of scripts/p7h.ps1 (nothing is rerun, nothing is written to /seismic).

  python -B scripts/p7h_report.py --sessions a:uc1,b:uc1,c:uc3,d:uc3,e:format --out docs/results/p7h-performance.json --figures docs/figures/p7h

Per run (out/p7h/<tag>-<kind>_runs.jsonl): wall time of the job container, messages, throughput (messages over the wall time of the job, and over the span of its
batches), batch median and 95th percentile, the peak of the UC1 or UC3 container and of the stack (docker stats of the session sampler inside the run's window), the
mean host CPU of the VM sampler inside the window, and the row equality with the baseline (parallelism 1, Avro: run avro1r1 for UC1, uc3live1r1 for UC3; run id
and wall-clock columns left out, as in 7g). Format comparison: HDFS bytes per table of the four days of Experiment 1 from the listing of /seismic (live = Avro,
bounded = Parquet, the same rows), the Hive query times of the format session and a library-level write and read of the same rows (fastavro, pyarrow)."""
from __future__ import annotations

import argparse
import glob
import json
import os
import re
import statistics
import sys
import time
from datetime import datetime, timezone

sys.dont_write_bytecode = True
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src", "replay"))
sys.path.insert(0, os.path.join(ROOT, "scripts"))

OUT = os.path.join(ROOT, "out", "p7h")
EXPORT = os.path.join(ROOT, "out", "export")
UC1_TABLES = ("triggers_avro", "station_health_avro")
UC4_TABLES = ("candidates_avro", "candidate_transitions_avro", "uc4_features", "predictions_avro", "uc4_unscored")
LIMIT_MIB = 1900


def epoch(text: str) -> float:
    return datetime.strptime(text.replace("Z", "+0000"), "%Y-%m-%dT%H:%M:%S.%f%z").timestamp()


def percentile(values: list, q: float):
    """Nearest-rank percentile (the one of p7c_report: no interpolation, so a value that was measured)."""
    if not values:
        return None
    s = sorted(values)
    return s[min(len(s) - 1, max(0, int(round(q * (len(s) - 1)))))]


def read_jsonl(path: str) -> list:
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8", errors="replace") as f:
        return [json.loads(line) for line in f if line.strip()]


def batches_of(path: str) -> list:
    out = []
    if not os.path.exists(path):
        return out
    with open(path, encoding="utf-8", errors="replace") as f:
        for line in f:
            if line.startswith("BATCH {"):
                b = json.loads(line[6:])
                out.append({"batch": b["batch"], "rows": b["rows"], "ms": b["ms"], "ts": b["ts"]})
    return out


def batch_figures(batches: list) -> dict:
    """Batch median and p95 (all batches that read rows), the span from the start of the first to the end of the last one and the rates."""
    rows = [b for b in batches if b["rows"] > 0]
    if not rows:
        return {"batches": 0}
    ms = [b["ms"] for b in rows]
    span = epoch(rows[-1]["ts"]) + rows[-1]["ms"] / 1000 - epoch(rows[0]["ts"])
    total = sum(b["rows"] for b in rows)
    return {"batches": len(rows), "batch_ms_median": statistics.median(ms), "batch_ms_p95": percentile(ms, 0.95), "span_seconds": round(span, 1),
            "msg_per_s_span": round(total / span, 1) if span > 0 else None, "msg_per_s_busy": round(total / (sum(ms) / 1000), 1)}


def window(samples: list, start: str, end: str) -> list:
    a, b = epoch(start), epoch(end)
    return [s for s in samples if a <= epoch(s["t"]) <= b]


def memory_figures(samples: list, container: str) -> dict:
    """Peak of one container and of the project's containers together (seismic-*: services and jobs) inside a window of the session sampler."""
    peak = stack = 0.0
    seen = 0
    for s in samples:
        st = s.get("stats", {})
        if container in st:
            seen += 1
            peak = max(peak, st[container])
        stack = max(stack, sum(v for k, v in st.items() if k.startswith("seismic-")))
    return {"container_peak_mib": round(peak, 1) if seen else None, "stack_peak_mib": round(stack), "samples": seen}


def cpu_figures(vm_samples: list) -> dict:
    h = [s["host_cpu_percent"] for s in vm_samples if "host_cpu_percent" in s]
    v = [s["vm_cpu_percent"] for s in vm_samples if "vm_cpu_percent" in s]
    return {"host_cpu_mean": round(statistics.mean(h), 1) if h else None, "host_cpu_max": max(h) if h else None, "vm_cpu_mean": round(statistics.mean(v), 1) if v else None,
            "cpu_samples": len(h)}


def canonical(rows: list, run_id: str) -> list:
    from p7g_compare_bounded import canonical as c
    return c(rows, run_id)


def tables_equal(a_rows: dict, a_run: str, b_rows: dict, b_run: str) -> dict:
    """Per table: row counts and equality of the canonical rows (run_id, *_wall_ms and *_ts left out)."""
    out = {}
    for t in sorted(set(a_rows) | set(b_rows)):
        a, b = canonical(a_rows.get(t, []), a_run), canonical(b_rows.get(t, []), b_run)
        out[t] = {"baseline": len(a), "run": len(b), "equal": a == b, "only_baseline": len(set(a) - set(b)), "only_run": len(set(b) - set(a))}
    return out


_cache: dict = {}


def load_table(export: str, table: str) -> list:
    key = (export, table)
    if key not in _cache:
        from compare_uc1 import load
        _cache[key] = load(export, table)
    return _cache[key]


MAY_BE_EMPTY = ("uc4_unscored",)      # a run without unscored candidates is not an error (7g: reconcile treats it the same)


def uc1_equality(run: dict, base: dict, tables=UC1_TABLES) -> dict:
    ea, eb = os.path.join(EXPORT, base["export_dir"], "seismic"), os.path.join(EXPORT, run["export_dir"], "seismic")
    res = tables_equal({t: load_table(ea, t) for t in tables}, base["run_id"], {t: load_table(eb, t) for t in tables}, run["run_id"])
    res["equal"] = all(v["equal"] and (v["baseline"] > 0 or t in MAY_BE_EMPTY) for t, v in res.items())
    return res


def uc3_equality(run: dict, base: dict) -> dict:
    import reconcile as rc
    ea, eb = os.path.join(EXPORT, base["export_dir"], "seismic"), os.path.join(EXPORT, run["export_dir"], "seismic")
    a, b = rc.uc3_sides(load_table(ea, "predictions_avro"), base["run_id"]), rc.uc3_sides(load_table(eb, "predictions_avro"), run["run_id"])
    res = {name: {"key": list(rc.UC3_KEYS[name]), **rc.compare(a[name], b[name])} for name in rc.UC3_KEYS}
    differences = sum(map(rc.total, res.values()))
    return {"tables": res, "differences": differences, "equal": differences == 0 and all(v["bounded"] > 0 for v in res.values())}


def session_meta(tag: str, kind: str) -> dict:
    path = os.path.join(OUT, f"{tag}-{kind}_events.txt")
    if not os.path.exists(path):
        return {"missing": True}
    with open(path, encoding="ascii", errors="replace") as f:
        lines = f.read().splitlines()
    text = "\n".join(lines)
    pick = lambda pat: next((x[9:] for x in lines if re.search(pat, x)), None)
    cpu = [x for x in lines if "host CPU" in x]
    return {"start_local": lines[0][:8] if lines else None, "first_line": pick("keep-awake"), "powercfg_ac": pick("powercfg AC"), "tree": pick(r"\btree:"),
            "foreign_containers": pick("foreign containers"), "rules_hash_before_and_after": text.count("83a631c1e2ae6823a228f4bf08264567c45968c11eba6e773eabe88b00586eb3") == 2,
            "seismic_listing_identical": "/seismic listing identical: True" in text, "no_service_restart": "no service restart" in text, "oom_events_zero": "oom events: 0" in text,
            "cluster_time_line": pick("cluster time of the session"), "done": os.path.exists(os.path.join(OUT, f"{tag}-{kind}_done.txt")),
            "aborted": next((x[9:] for x in lines if "STOPPED" in x), None), "host_cpu_lines": len(cpu), "host_cpu_first": cpu[0][9:] if cpu else None,
            "host_cpu_last": cpu[-1][9:] if cpu else None}


def run_rows(tag: str, kind: str) -> list:
    base = os.path.join(OUT, f"{tag}-{kind}")
    runs = read_jsonl(base + "_runs.jsonl")
    samples = read_jsonl(base + "_session_samples.jsonl")
    vm = read_jsonl(base + "_vm_samples.jsonl")
    out = []
    for r in runs:
        if r["run"] == "producers":
            out.append({**r, "session": f"{tag}-{kind}"})
            continue
        w = window(samples, r["start"], r["end"])
        row = {**r, "session": f"{tag}-{kind}", **memory_figures(w, r["container"]), **cpu_figures(window(vm, r["start"], r["end"]))}
        if r["what"].startswith("uc1"):
            row.update(batch_figures(batches_of(f"{base}_{r['run']}_out.txt")))
        if r.get("messages") and r["seconds"] > 0:
            row["msg_per_s_job"] = round(r["messages"] / r["seconds"], 1)
        out.append(row)
    return out


def configs(rows: list) -> dict:
    """The repeats of one configuration (what, format, cores) together: mean, minimum and maximum of the wall time and the throughput."""
    groups: dict = {}
    for r in rows:
        if r["run"] in ("producers", "warm") or r["what"].endswith("uc4 bounded") or r["what"] == "uc2+uc4 bounded" or r.get("warm"):
            continue
        groups.setdefault((r["what"], r.get("format"), r.get("cores")), []).append(r)
    out = {}
    for (what, fmt, cores), g in sorted(groups.items(), key=lambda kv: (str(kv[0][0]), str(kv[0][1]), kv[0][2] or 0)):
        key = f"{what}|{fmt}|local[{cores}]"
        v = lambda name: [x[name] for x in g if x.get(name) is not None]
        out[key] = {"what": what, "format": fmt, "cores": cores, "repeats": len(g), "wall_s": v("seconds"), "wall_s_mean": round(statistics.mean(v("seconds")), 1),
                    "msg_per_s_job": v("msg_per_s_job"), "msg_per_s_job_mean": round(statistics.mean(v("msg_per_s_job")), 1) if v("msg_per_s_job") else None,
                    "msg_per_s_span": v("msg_per_s_span"), "batch_ms_median": v("batch_ms_median"), "batch_ms_p95": v("batch_ms_p95"),
                    "container_peak_mib": v("container_peak_mib"), "stack_peak_mib": v("stack_peak_mib"), "host_cpu_mean": v("host_cpu_mean")}
    return out


# ---------------------------------------------------------------------------------------------------------------------- format: bytes on disk
LISTING = re.compile(r"^-\S+\s+(\d+)\s+\S+\s+\S+\s+(/seismic/(live|bounded|side)/([^/]+)/.*part-(.+?)-b\d+\.(avro|parquet))$")


def bytes_by_table(listing_lines: list, live_ids: set, bounded_ids: set) -> dict:
    """HDFS bytes and files of the live (Avro) and bounded (Parquet) tables of the listed run ids, from a listing of /seismic."""
    out: dict = {}
    for line in listing_lines:
        m = LISTING.match(line.strip())
        if not m:
            continue
        size, _, side, table, run, ext = int(m[1]), m[2], m[3], m[4], m[5], m[6]
        if (side == "live" and run in live_ids and ext == "avro") or (side == "bounded" and run in bounded_ids and ext == "parquet"):
            e = out.setdefault(table, {}).setdefault(ext, {"bytes": 0, "files": 0})
            e["bytes"] += size
            e["files"] += 1
    return out


def parquet_rows(export: str, table: str, run_ids: set) -> int:
    """Row count of a bounded table from the Parquet footers of the files of the listed run ids (no data is read)."""
    import pyarrow.parquet as pq
    n = 0
    for path in glob.glob(os.path.join(export, "bounded", table, "**", "*.parquet"), recursive=True):
        m = re.search(r"part-(.+?)-b\d+\.parquet$", os.path.basename(path))
        if m and m[1] in run_ids:
            n += pq.ParquetFile(path).metadata.num_rows
    return n


def query_times(queries: list) -> dict:
    """The format session: per query and format the timed repetitions (rep 1-3; rep 0 is the warm-up) and the median of SELECT 1 (the fixed cost of a client call)."""
    base = [q["seconds"] for q in queries if q["query"] == "select1" and q["rep"] > 0]
    fixed = statistics.median(base) if base else 0.0
    out: dict = {"select1_median_s": round(fixed, 2), "select1_s": base}
    for q in queries:
        if q["query"] == "select1" or q["rep"] == 0:
            continue
        out.setdefault(q["query"], {}).setdefault(q["format"], []).append(q["seconds"])
    for name, by in list(out.items()):
        if isinstance(by, dict):
            for fmt, secs in by.items():
                by[fmt] = {"seconds": secs, "median_s": round(statistics.median(secs), 2), "median_minus_select1_s": round(statistics.median(secs) - fixed, 2)}
    return out


def library_bench(rows: list, tmp: str, repeats: int = 3) -> dict:
    """The same rows written and read as Avro (fastavro, deflate, as the Spark job's codec) and as Parquet (pyarrow, snappy, the Spark default): a library-level measure
    of the two formats, not of Spark's writer."""
    import fastavro
    import pyarrow as pa
    import pyarrow.parquet as pq
    os.makedirs(tmp, exist_ok=True)
    table = pa.Table.from_pylist(rows)
    schema = fastavro.parse_schema({"type": "record", "name": "r", "fields": [{"name": n, "type": ["null", {"int": "int", "int64": "long", "double": "double", "string": "string", "bool": "boolean"}.get(str(t), "string")]}
                                                                              for n, t in zip(table.schema.names, table.schema.types)]})
    clean = [{k: (v if v is None or isinstance(v, (int, float, bool)) else str(v)) for k, v in r.items()} for r in rows]
    res: dict = {"rows": len(rows)}
    for fmt in ("avro", "parquet"):
        path = os.path.join(tmp, f"bench.{fmt}")
        w, rd = [], []
        for _ in range(repeats):
            t0 = time.perf_counter()
            if fmt == "avro":
                with open(path, "wb") as f:
                    fastavro.writer(f, schema, clean, codec="deflate")
            else:
                pq.write_table(table, path, compression="snappy")
            w.append(time.perf_counter() - t0)
            t0 = time.perf_counter()
            if fmt == "avro":
                with open(path, "rb") as f:
                    n = sum(1 for _ in fastavro.reader(f))
            else:
                n = pq.read_table(path).num_rows
            rd.append(time.perf_counter() - t0)
            assert n == len(rows)
        res[fmt] = {"bytes": os.path.getsize(path), "write_s": [round(x, 3) for x in w], "read_s": [round(x, 3) for x in rd],
                    "write_median_s": round(statistics.median(w), 3), "read_median_s": round(statistics.median(rd), 3)}
    return res


# ---------------------------------------------------------------------------------------------------------------------- figures
COLOR = {"avro": "#c4561a", "parquet": "#1f5fa8", "grey": "#777777"}


def figures(result: dict, out_dir: str) -> list:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    os.makedirs(out_dir, exist_ok=True)
    made = []
    cfg = result["configs"]

    def series(what: str, fmt: str, key: str):
        pts = [(c["cores"], v) for c in cfg.values() if c["what"] == what and c["format"] == fmt for v in c[key]]
        return sorted(pts)

    # 1 UC1 throughput
    fig, ax = plt.subplots(figsize=(6.4, 4))
    for fmt, label in (("avro", "Avro (live query, drained)"), ("parquet", "Parquet (bounded query)")):
        pts = series("uc1 live" if fmt == "avro" else "uc1 bounded", fmt, "msg_per_s_job")
        if pts:
            ax.scatter([p[0] for p in pts], [p[1] for p in pts], color=COLOR[fmt], alpha=0.6)
            means = {}
            for c, v in pts:
                means.setdefault(c, []).append(v)
            ax.plot(sorted(means), [statistics.mean(means[c]) for c in sorted(means)], color=COLOR[fmt], label=label)
    ax.set_xscale("log", base=2)
    ax.set_xticks([1, 2, 4])
    ax.set_xticklabels(["local[1]", "local[2]", "local[4]"])
    ax.set_ylabel("messages per second (messages / wall time of the job)")
    ax.set_title(f"UC1, one 40-station hour ({result['hour_messages']:,} messages), 12 partitions", fontsize=10)
    ax.legend(frameon=False)
    ax.set_ylim(bottom=0)
    fig.tight_layout()
    p = os.path.join(out_dir, "uc1_throughput_by_parallelism.png")
    fig.savefig(p, dpi=130)
    plt.close(fig)
    made.append(p)
    # 2 UC3 wall time
    pts_b, pts_l = series("uc3 bounded", "parquet", "wall_s"), series("uc3 live", "avro", "wall_s")
    if pts_b or pts_l:
        fig, ax = plt.subplots(figsize=(6.4, 4))
        if pts_b:
            ax.plot([p[0] for p in pts_b], [p[1] for p in pts_b], "o-", color=COLOR["parquet"], label="Parquet (bounded backtest)")
        if pts_l:
            ax.plot([p[0] for p in pts_l], [p[1] for p in pts_l], "s", color=COLOR["avro"], label="Avro (live backtest)")
        ax.set_xscale("log", base=2)
        ax.set_xticks([1, 2, 4])
        ax.set_xticklabels(["local[1]", "local[2]", "local[4]"])
        ax.set_ylabel("wall time of the job (s)")
        ax.set_title("UC3 backtest over the catalog feed (797,911 messages)", fontsize=10)
        ax.legend(frameon=False)
        ax.set_ylim(bottom=0)
        fig.tight_layout()
        p = os.path.join(out_dir, "uc3_wall_time_by_parallelism.png")
        fig.savefig(p, dpi=130)
        plt.close(fig)
        made.append(p)
    # 3 memory peaks
    fig, ax = plt.subplots(figsize=(6.4, 4))
    marks = {"uc1 live": ("o", COLOR["avro"], "UC1 live (Avro)"), "uc1 bounded": ("o", COLOR["parquet"], "UC1 bounded (Parquet)"),
             "uc3 live": ("s", COLOR["avro"], "UC3 live (Avro)"), "uc3 bounded": ("s", COLOR["parquet"], "UC3 bounded (Parquet)")}
    for what, (m, col, label) in marks.items():
        pts = [(c["cores"], v) for c in cfg.values() if c["what"] == what for v in c["container_peak_mib"]]
        if pts:
            ax.scatter([p[0] for p in pts], [p[1] for p in pts], marker=m, color=col, alpha=0.7, label=label)
    ax.axhline(LIMIT_MIB, color=COLOR["grey"], ls="--", lw=1)
    ax.text(1.0, LIMIT_MIB + 8, "memory guard 1,900 MiB (container limit 2,048)", fontsize=8, color=COLOR["grey"])
    ax.set_xscale("log", base=2)
    ax.set_xticks([1, 2, 4])
    ax.set_xticklabels(["local[1]", "local[2]", "local[4]"])
    ax.set_ylabel("container peak (MiB, docker stats)")
    ax.set_title("Memory peak of the UC1 and UC3 containers by parallelism", fontsize=10)
    ax.legend(frameon=False, fontsize=8, loc="lower right")
    fig.tight_layout()
    p = os.path.join(out_dir, "memory_peak_by_parallelism.png")
    fig.savefig(p, dpi=130)
    plt.close(fig)
    made.append(p)
    # 4 formats
    fmt = result.get("format", {})
    b = fmt.get("bytes_by_table")
    if b:
        fig, (a1, a2) = plt.subplots(1, 2, figsize=(10, 4))
        tables = [t for t in b if "avro" in b[t] and "parquet" in b[t]]
        xs = range(len(tables))
        a1.bar([x - 0.2 for x in xs], [b[t]["avro"]["bytes"] / 1e6 for t in tables], 0.4, color=COLOR["avro"], label="Avro (live)")
        a1.bar([x + 0.2 for x in xs], [b[t]["parquet"]["bytes"] / 1e6 for t in tables], 0.4, color=COLOR["parquet"], label="Parquet (bounded)")
        a1.set_xticks(list(xs))
        a1.set_xticklabels([t.replace("_avro", "") for t in tables], rotation=20, fontsize=8)
        a1.set_ylabel("HDFS bytes (MB)")
        a1.set_title("Same rows, four days of Experiment 1", fontsize=10)
        a1.legend(frameon=False, fontsize=8)
        q = fmt.get("queries", {})
        names = [n for n in q if isinstance(q[n], dict) and "avro" in q[n] and "pq" in q[n]]
        if names:
            xs2 = range(len(names))
            a2.bar([x - 0.2 for x in xs2], [q[n]["avro"]["median_s"] for n in names], 0.4, color=COLOR["avro"], label="Avro")
            a2.bar([x + 0.2 for x in xs2], [q[n]["pq"]["median_s"] for n in names], 0.4, color=COLOR["parquet"], label="Parquet")
            a2.axhline(q["select1_median_s"], color=COLOR["grey"], ls="--", lw=1)
            a2.text(len(names) - 0.55, q["select1_median_s"] + 0.15, "SELECT 1 (client call alone)", fontsize=8, color=COLOR["grey"], ha="right", va="bottom", bbox={"fc": "white", "ec": "none", "pad": 1})
            a2.set_xticks(list(xs2))
            a2.set_xticklabels(names)
            a2.set_ylabel("seconds per Hive client call (median of 3)")
            a2.set_title("One aggregate query per table, Hive", fontsize=10)
            a2.legend(frameon=False, fontsize=8)
        fig.tight_layout()
        p = os.path.join(out_dir, "avro_against_parquet.png")
        fig.savefig(p, dpi=130)
        plt.close(fig)
        made.append(p)
    return made


# ---------------------------------------------------------------------------------------------------------------------- main
def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--sessions", required=True, help="tag:kind,... in order, kind uc1, uc3 or format")
    ap.add_argument("--out", required=True)
    ap.add_argument("--figures")
    ap.add_argument("--listing", default=os.path.join(ROOT, "out", "p7g", "d-prev_seismic_after.txt"))
    ap.add_argument("--hour-messages", type=int, default=178200)
    ap.add_argument("--no-equality", action="store_true", help="skip the row comparison (it reads the exports)")
    ap.add_argument("--no-bench", action="store_true")
    a = ap.parse_args(argv)
    sessions = [tuple(s.split(":")) for s in a.sessions.split(",")]
    result: dict = {"experiment": "5 (performance)", "hour_messages": a.hour_messages, "sessions": {}, "runs": [], "equality": {}}
    for tag, kind in sessions:
        result["sessions"][f"{tag}-{kind}"] = session_meta(tag, kind)
        if kind in ("uc1", "uc3"):
            result["runs"] += run_rows(tag, kind)
    result["configs"] = configs(result["runs"])
    real = [r for r in result["runs"] if r["run"] != "producers" and "export_dir" in r]
    if not a.no_equality:
        for family, base_name, check in (("uc1", "avro1r1", uc1_equality), ("uc3", "uc3live1r1", uc3_equality)):
            runs = [r for r in real if r["what"].startswith(family) and not r.get("warm")]
            base = next((r for r in runs if r["run"] == base_name), None)
            if not base:
                continue
            for r in runs:
                if r is base:
                    continue
                result["equality"][r["run"]] = check(r, base)
        # the UC2+UC4 job on the triggers of each parquet run with +chain: every table against the run at parallelism 1
        chain = [r for r in real if r["what"] == "uc2+uc4 bounded"]
        cbase = next((r for r in chain if r["run"] == "parquet1r1-uc4"), None)
        if cbase:
            for r in chain:
                if r is not cbase:
                    result["equality"][r["run"]] = uc1_equality(r, cbase, UC4_TABLES)
        result["equality_all_equal"] = all(v["equal"] for v in result["equality"].values()) if result["equality"] else None
    # the format comparison
    fmt: dict = {}
    live_ids = {"p7-exp1b-0704-live", "p7-exp1b-0705-live", "p7-exp1b-0706-live", "p7-exp1c-0707-live", "p7-exp1c-uc3-live"}
    bounded_ids = {i.replace("-live", "-bounded") for i in live_ids}
    if os.path.exists(a.listing):
        with open(a.listing, encoding="utf-8", errors="replace") as f:
            fmt["bytes_by_table"] = bytes_by_table(f.read().splitlines(), live_ids, bounded_ids)
        fmt["listing"] = os.path.basename(a.listing)
        exp = os.path.join(EXPORT, "p7g-p7-exp1c", "seismic")
        if os.path.isdir(exp):
            fmt["rows_by_table_parquet_footers"] = {t: parquet_rows(exp, t, bounded_ids) for t in fmt["bytes_by_table"]}
            for t, rows in fmt["rows_by_table_parquet_footers"].items():
                for ext in ("avro", "parquet"):
                    e = fmt["bytes_by_table"][t].get(ext)
                    if e and rows:
                        e["bytes_per_row"] = round(e["bytes"] / rows, 1)
    for tag, kind in sessions:
        if kind == "format":
            fmt["queries"] = query_times(read_jsonl(os.path.join(OUT, f"{tag}-{kind}_queries.jsonl")))
    if not a.no_bench:
        exp = os.path.join(EXPORT, "p7g-p7-exp1c", "seismic")
        if os.path.isdir(exp):
            from compare_uc1 import load
            rows = [r for r in load(exp, "triggers_avro") if r.get("run_id") in {"p7-exp1b-0706-bounded"}]
            for r in rows:
                for k in [k for k in r if k.endswith("_ts") or k == "run_id"]:
                    r.pop(k)
            if rows:
                fmt["library_bench_triggers_0706"] = library_bench(rows, os.path.join(ROOT, "cache", "tmp", "p7h_bench"))
    result["format"] = fmt
    os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True)
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        json.dump(result, f, indent=1, default=str)
        f.write("\n")
    if a.figures:
        result["figure_files"] = [os.path.relpath(p, ROOT).replace("\\", "/") for p in figures(result, a.figures)]
        with open(a.out, "w", encoding="utf-8", newline="\n") as f:
            json.dump(result, f, indent=1, default=str)
            f.write("\n")
    print(json.dumps({"runs": len(result["runs"]), "configs": len(result["configs"]), "equal": result.get("equality_all_equal"), "figures": result.get("figure_files")}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
