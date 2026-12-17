"""Phase 7e: the 40-station measurements with the new defaults, from the logs of scripts/p7e.ps1 (nothing is rerun).

  python -B scripts/p7e_report.py --out docs/results/p7e-measure.json

Per session (out/p7e/<name>-<tag>_events.txt): the replay proof (rows against the 279b7ec replay of 7c), the throughput runs (UC1 bounded,
UC2+UC4 bounded, UC1 live at --speed max over one hour of 40 stations) and the real-speed chain gate. Readers and the lag, the slope of the
last minutes and the 3-minute-minima slope are those of 7d (p7d_report). Rates are messages per second of the query's batches."""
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
import p7d_report as d  # noqa: E402

OUT = os.path.join(ROOT, "out", "p7e")
# the gate of 7d, with the decision of 2026-12-17: the flatness is judged on the 3-minute-minima slope and the heap after GC
GATE = {"peak_mib": 1800, "minima_slope_mib_per_10_min_abs": 20, "lag_s_median": 3.0, "lag_s_p95": 5.0, "uc4_peak_mib": 1900, "stack_mib": 5.5 * 1024}
CODE_FILES = ("src/jobs/uc1_triggers.py", "scripts/p7e.ps1", "scripts/p7e_report.py", "tests/test_p7e_fetch_wait.py", "tests/test_p7e_report.py")


def rates(batches: list) -> dict:
    """Messages per second of a query, from its BATCH records. Batch 0 starts the query (planning, state store, consumers) and, over a topic that
    already holds the data, also reads: it is counted in 'all_batches' and left out of 'steady'. 'span' runs from the start of the first reading
    batch to the end of the last one."""
    rows = [b for b in batches if b["rows"] > 0]
    if not rows:
        return {"messages": 0}
    steady = [b for b in rows if b["batch"] > 0]

    def one(group: list) -> dict:
        total, busy = sum(b["rows"] for b in group), sum(b["ms"] for b in group) / 1000
        return {"messages": total, "batches": len(group), "busy_seconds": round(busy, 1), "msg_per_s": round(total / busy, 1)}

    span = r.epoch(rows[-1]["ts"]) + rows[-1]["ms"] / 1000 - r.epoch(rows[0]["ts"])
    out = {"all_batches": one(rows), "span_seconds": round(span, 1), "msg_per_s_over_span": round(sum(b["rows"] for b in rows) / span, 1)}
    if steady:
        out["steady_batches_without_batch_0"] = one(steady)
        out["batch_ms_median"] = r.median([b["ms"] for b in steady])
        out["rows_per_batch_median"] = r.median([b["rows"] for b in steady])
    return out


def stack_total(samples_path: str, prefix: str = "seismic-") -> dict:
    """The highest sum, over one sample, of the memory docker stats shows for the project's containers (and, beside it, for every container on
    the daemon: the replay producers run as unnamed containers of the replay image), and the peak of each container."""
    peak, peak_all, per = 0.0, 0.0, {}
    for line in r.read(samples_path).splitlines():
        if not line.strip():
            continue
        stats = json.loads(line).get("stats", {})
        mine = {k: v for k, v in stats.items() if k.startswith(prefix)}
        peak = max(peak, sum(mine.values()))
        peak_all = max(peak_all, sum(stats.values()))
        for k, v in stats.items():
            per[k] = max(v, per.get(k, 0.0))
    return {"stack_peak_mib": round(peak, 1), "all_containers_peak_mib": round(peak_all, 1), "container_peaks_mib": {k: round(v, 1) for k, v in sorted(per.items())}}


def idle_gaps(batches: list, wall_zero_s: float, min_gap_s: float = 5.0) -> list:
    """The pauses between two micro-batches (start of one minus end of the one before) of more than min_gap_s seconds: the batch after the pause,
    the pause, the rows it read, and the seconds after the replay's wall zero at which it began. A pause with a burst of rows after it is a stall
    of the input, not of the job (the job was idle)."""
    reading = [b for b in batches if b["batch"] > 0]
    out = []
    for a, b in zip(reading, reading[1:]):
        gap = r.epoch(b["ts"]) - r.epoch(a["ts"]) - a["ms"] / 1000
        if gap > min_gap_s:
            out.append({"batch": b["batch"], "pause_s": round(gap, 1), "rows_read_after": b["rows"], "pause_began_s_after_wall_zero": round(r.epoch(b["ts"]) - gap - wall_zero_s)})
    return out


def outlier_7d() -> dict:
    """The 24.9 s lag of the 7d 40-station run (g40b) and its sibling g40a: where the job paused and what the lag was, from the 7d logs."""
    out = {}
    for name in ("g40a", "g40b"):
        wl = os.path.join(ROOT, "out", "replay", f"p7d_{name}_live_a_wave_log.jsonl")
        zero = json.loads(r.read(wl).splitlines()[0])["wall_zero_ms"] / 1000
        b = r.tagged(r.read(os.path.join(d.OUT, f"{name}-a_live_out.txt")), "BATCH")
        nmt = [x for x in r.read(os.path.join(d.OUT, f"{name}-a_live_nmt.txt")).splitlines() if x.startswith("==")]
        out[name] = {"idle_gaps": idle_gaps(b, zero), "lag_s": d.lag_of(os.path.join(d.OUT, f"{name}-a_live_triggers.jsonl"), wl),
                     "native_memory_probes_s_after_wall_zero": {x.split()[1]: round(r.epoch(x.split()[2]) - zero) for x in nmt}}
    return out


def minutes_between(first: str, last: str) -> float:
    a, b = (r.datetime.strptime(x, "%H:%M:%S") for x in (first, last))
    return round(((b - a).seconds) / 60, 1)


def gate_of(live: dict, uc4_peak: float, stack: float) -> dict:
    """The gate of 7d with the decision of 2026-12-17: flatness is judged on the 3-minute-minima slope (and the heap after GC, reported beside it).
    'minima_slope_flat_abs' is the strict reading (a fall counts as much as a rise); 'minima_slope_no_growth' is the one-sided reading of 7d
    (a leak is a rise): both are reported, and 'pass' is the strict one."""
    floor = live["floor_of_3_minute_buckets_over_last_minutes"]["slope_mib_per_10_min"]
    checks = {"uc1_peak_at_most_1800_mib": live["peak_mib"] <= GATE["peak_mib"],
              "minima_slope_flat_abs_at_most_20_mib_per_10_min": abs(floor) <= GATE["minima_slope_mib_per_10_min_abs"],
              "lag_median_at_most_3_s": live["lag_s"]["median"] <= GATE["lag_s_median"], "lag_p95_at_most_5_s": live["lag_s"]["p95"] <= GATE["lag_s_p95"],
              "uc2_uc4_peak_at_most_1900_mib": uc4_peak <= GATE["uc4_peak_mib"], "stack_below_5_5_gib": stack < GATE["stack_mib"]}
    no_growth = {**checks, "minima_slope_flat_abs_at_most_20_mib_per_10_min": floor <= GATE["minima_slope_mib_per_10_min_abs"]}
    return {**checks, "pass": all(checks.values()), "minima_slope_no_growth_at_most_plus_20": floor <= GATE["minima_slope_mib_per_10_min_abs"],
            "pass_with_the_one_sided_slope": all(no_growth.values())}


def producer_line(text: str):
    m = re.search(r"producers exit \(waveform (\d+), catalog (\d+)\) after (\d+) s; \S+ holds (\d+) messages, \S+ (\d+)", text)
    return None if not m else {"waveform_exit": int(m[1]), "catalog_exit": int(m[2]), "seconds": int(m[3]), "wave_messages": int(m[4]), "catalog_messages": int(m[5]),
                               "wave_msg_per_s": round(int(m[4]) / int(m[3]), 1)}


def session(path: str) -> dict:
    name = os.path.basename(path)[: -len("_events.txt")]
    nm, tag = name.rsplit("-", 1)
    lines = r.read(path).splitlines()
    text = "\n".join(lines)
    m = re.search(r"session (\S+) tag (\S+) kind (\S+) \(.*?minutes=(\d+)(?:; from='([^']*)' hours=(\d+))?\)", lines[0])
    kind, minutes = m[3], int(m[4])
    stamps = [x[:8] for x in lines if re.match(r"\d\d:\d\d:\d\d ", x)]
    out = {"kind": kind, "window_from": m[5] or None, "window_hours": int(m[6]) if m[6] else None, "start_local": stamps[0], "minutes_whole_script": minutes_between(stamps[0], stamps[-1]),
           "done": os.path.exists(os.path.join(OUT, f"{name}_done.txt")),
           "power_and_head": next((x[9:] for x in lines if "keep-awake" in x), None), "powercfg_ac": next((x[9:] for x in lines if "powercfg AC" in x), None),
           "foreign_containers": next((x[9:] for x in lines if "foreign containers" in x), None),
           "rules_hash_before_and_after": text.count("83a631c1e2ae6823a228f4bf08264567c45968c11eba6e773eabe88b00586eb3") == 2,
           "seismic_listing_identical": "/seismic listing identical: True" in text, "no_service_restart": "no service restart" in text,
           "oom_events_zero": "oom events: 0" in text, "cluster_time_line": next((x[9:] for x in lines if "cluster time of the session" in x), None)}
    if "STOPPED" in text:
        out["aborted"] = next(x for x in lines if "STOPPED" in x)[9:]
        return out
    if not out["done"]:
        out["incomplete"] = "no done marker: the session has not ended (or ended without one), its data is not read"
        return out
    base = os.path.join(OUT, name)
    if kind == "correct":
        out["rows_equal_to_279b7ec"] = json.loads(r.read(os.path.join(OUT, f"{name}_compare.json")))
        out["switches_passed"] = "none (the defaults of the code)"
    if kind == "tp":
        out["producers_max_speed"] = producer_line(text)
        for run in ("bounded", "live"):
            container = f"seismic-uc1-p7e-{nm}-{run}-{tag}"
            b = r.tagged(r.read(f"{base}_{run}_out.txt"), "BATCH")
            rd = d.run_readings(f"{base}_{run}", container, None)
            rd["rates"] = rates(b)
            rd["stack"] = stack_total(f"{base}_{run}_samples.jsonl")
            out[f"uc1_{run}"] = rd
        u = f"seismic-uc4-p7e-{nm}-{tag}"
        s4 = stack_total(f"{base}_uc4_samples.jsonl")
        b4 = r.tagged(r.read(f"{base}_uc4_out.txt"), "BATCH")
        out["uc4_bounded"] = {"peak_mib": s4["container_peaks_mib"].get(u), "stack": s4, "rates": rates(b4), "batches": len(b4)}
    if kind == "gate":
        uc1 = f"seismic-uc1-p7e-{nm}-live-{tag}"
        uc4 = f"seismic-uc4-p7e-{nm}-{tag}"
        live = d.run_readings(f"{base}_live", uc1, None)
        live.update(d.live_extras(f"{base}_live", uc1, os.path.join(OUT, f"{name}_live_triggers.jsonl"),
                                  os.path.join(ROOT, "out", "replay", f"p7e_{nm}_{tag}_wave_log.jsonl"), minutes))
        live["peak_mib"] = max(v for _, v in d.samples_of(f"{base}_live_samples.jsonl", uc1))
        series = d.samples_of(f"{base}_live_samples.jsonl", uc1)
        end = json.loads(r.read(os.path.join(ROOT, "out", "replay", f"p7e_{nm}_{tag}_wave_log.jsonl")).splitlines()[0])["wall_zero_ms"] / 1000 + minutes * 60
        live["floor_of_3_minute_buckets_over_last_15_minutes_after_the_warm_up"] = d.floor_slope(series, end - 15 * 60, end)
        stack = stack_total(f"{base}_live_samples.jsonl")
        out.update(uc1_live=live, stack=stack, uc4_peak_mib=stack["container_peaks_mib"].get(uc4),
                   uc4_batches=len(r.tagged(r.read(f"{base}_uc4_out.txt"), "BATCH")), producers=producer_line(text))
        zero = json.loads(r.read(os.path.join(ROOT, "out", "replay", f"p7e_{nm}_{tag}_wave_log.jsonl")).splitlines()[0])["wall_zero_ms"] / 1000
        out["idle_gaps_of_uc1"] = idle_gaps(r.tagged(r.read(f"{base}_live_out.txt"), "BATCH"), zero)
        out["native_memory_probe_s_after_wall_zero"] = {x.split()[1]: round(r.epoch(x.split()[2]) - zero) for x in r.read(f"{base}_live_nmt.txt").splitlines() if x.startswith("==")}
        out["gate"] = gate_of(live, out["uc4_peak_mib"], stack["all_containers_peak_mib"])
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    if os.path.exists(a.out):
        raise SystemExit(f"{a.out} exists: a result is not overwritten")
    sessions = {os.path.basename(p)[: -len("_events.txt")]: session(p) for p in sorted(glob.glob(os.path.join(OUT, "*_events.txt")), key=os.path.getmtime)}
    head = subprocess.run(["git", "-C", ROOT, "rev-parse", "HEAD"], capture_output=True, text=True, check=True).stdout.strip()
    hashes = {}
    for f in CODE_FILES:
        if os.path.exists(os.path.join(ROOT, f)):
            with open(os.path.join(ROOT, f), "rb") as h:
                hashes[f] = hashlib.sha256(h.read()).hexdigest()
    result = {"phase": "7e", "code_head": head, "code_files_sha256_uncommitted": hashes, "gate": GATE, "sessions": sessions, "outlier_7d_24_9_s": outlier_7d(),
              "hour_boundary_of_the_input": "the reference waveform producer loads the next hour of all stations when the replay reaches a full hour (03:00:00 UTC in these windows)"}
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        json.dump(result, f, indent=1)
        f.write("\n")
    for k, v in sessions.items():
        print(k, v.get("gate"), (v.get("uc1_live") or {}).get("lag_s"))


if __name__ == "__main__":
    main()
