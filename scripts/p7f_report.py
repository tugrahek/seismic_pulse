"""Phase 7f: the 40-station gate with the full chain, the producer memory diagnostic and the rates of one day, from the logs of scripts/p7f.ps1
(nothing is rerun).

  python -B scripts/p7f_report.py --out docs/results/p7f-measure.json

Sessions (out/p7f/<name>-<tag>-<kind>_events.txt): gate (runs A and B), day1, day2, uc3, serve. Readers, lag, slopes and the pause finder are those
of 7d and 7e. The gate is the one of 7e with the decision of 2026-12-17: flatness is judged one-sided on the 3-minute-minima slope (a rise above
+20 MiB per 10 minutes fails, a fall after the warm-up passes); the strict reading is reported beside it."""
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
import p7e_report as e  # noqa: E402

OUT = os.path.join(ROOT, "out", "p7f")
# the head line of a session of 7f revision 2 or later says so: the defaults were 768m (producers) and 640m (UC1 driver heap); before: 512m and 896m
NEW_DEFAULTS = "uc1 driver heap: default of spark-submit.ps1, producers: default of replay.ps1"
CODE_FILES = ("scripts/p7f.ps1", "scripts/p7f-guard.ps1", "scripts/p7f_report.py", "scripts/replay.ps1", "scripts/spark-submit.ps1", "tests/test_p7f_producer_memory.py", "tests/test_p7f_defaults.py", "tests/test_p7f_harness.py", "tests/test_p7f_runc.py", "tests/test_p7f_report.py")
HASH = "83a631c1e2ae6823a228f4bf08264567c45968c11eba6e773eabe88b00586eb3"


def stage_seconds(lines: list) -> dict:
    """'stage <what>: <n> s' lines of the runner."""
    out = {}
    for x in lines:
        m = re.search(r"stage (.+): (\d+) s$", x)
        if m:
            out[m[1]] = int(m[2])
    return out


def cgroup(path: str) -> dict:
    """The raw cgroup counters the runner read from a container: memory.current, peak, max (bytes) and the events line."""
    if not os.path.exists(path):
        return {}
    out, key = {}, None
    for line in r.read(path).splitlines():
        if line.startswith("== "):
            key = line[3:]
            out[key] = {}
        elif key == "memory.events" and line.strip():
            k, v = line.split()
            out[key][k] = int(v)
        elif line.strip() and key:
            out[key] = int(line) if line.strip().isdigit() else line.strip()
    return {k: (round(v / 1048576, 1) if isinstance(v, int) and k != "memory.events" else v) for k, v in out.items()}


def by_bucket(items: list, bucket_s: int = 300) -> dict:
    """(seconds after the wall zero, value) pairs -> per bucket: count, median, maximum."""
    out = {}
    for t, v in items:
        out.setdefault(int(t // bucket_s) * bucket_s, []).append(v)
    return {k: {"n": len(v), "median": round(r.median(v), 2), "max": round(max(v), 2)} for k, v in sorted(out.items())}


def timeline(base: str, nm: str, tag: str, zero: float, wave_offset_ms: float) -> dict:
    """Where the minutes of a run went wrong or right: per 5 minutes after the wall zero, the lag of the triggers (by the time the chunk was due),
    the batch time of UC1 and of the UC2+UC4 job, and the interval between two samples of docker stats (a host that is slow shows it)."""
    lag = []
    for line in r.read(os.path.join(OUT, f"{nm}-{tag}_live_triggers.jsonl")).splitlines():
        m = json.loads(line)
        if m.get("type") == "trigger_features" and m.get("status") == "ok" and m.get("ready_wall_ms") is not None:
            ce = -(-(m["trigger_event_ms"] + e.d.WINDOW_MS) // e.d.CHUNK_MS) * e.d.CHUNK_MS
            lag.append(((ce + wave_offset_ms) / 1000 - zero, (m["ready_wall_ms"] - (ce + wave_offset_ms)) / 1000))
    uc1 = [(r.epoch(b["ts"]) - zero, b["ms"] / 1000) for b in r.tagged(r.read(f"{base}_live_out.txt"), "BATCH") if b["batch"] > 0]
    uc4 = [(r.epoch(b["ts"]) - zero, b["ms"] / 1000) for b in r.tagged(r.read(f"{base}_uc4_out.txt"), "BATCH") if b["batch"] > 0]
    stamps = [r.epoch(json.loads(x)["t"]) - zero for x in r.read(f"{base}_live_samples.jsonl").splitlines() if x.strip()]
    gaps = [(a, b - a) for a, b in zip(stamps, stamps[1:])]
    return {"lag_s_by_trigger_due_time": by_bucket(lag), "uc1_batch_s": by_bucket(uc1), "uc2_uc4_batch_s": by_bucket(uc4), "docker_stats_sample_interval_s": by_bucket(gaps)}


def vm_timeline(path: str, zero: float, bucket_s: int = 300) -> dict:
    """The Docker VM's memory and pressure and the host CPU per 5 minutes after the wall zero (scripts/p7f_vmsample.py): the lowest MemAvailable,
    the most swap in use, the highest 10 s averages of the memory, CPU and I/O pressure ('some': a task waited; 'full': all of them), and the
    mean CPU busy percent of the VM and of the host."""
    if not os.path.exists(path):
        return {}
    rows = {}
    for line in r.read(path).splitlines():
        if not line.strip():
            continue
        j = json.loads(line)
        rows.setdefault(int((r.epoch(j["t"]) - zero) // bucket_s) * bucket_s, []).append(j)
    out = {}
    for k, v in sorted(rows.items()):
        mem = [x["meminfo_kb"] for x in v]
        psi = lambda name: max(x["psi"].get(name, 0.0) for x in v)
        mean = lambda name: round(sum(x.get(name, 0.0) for x in v) / len(v), 1)
        out[k] = {"samples": len(v), "mem_available_min_mib": round(min(m["MemAvailable"] for m in mem) / 1024), "swap_used_max_mib": round(max(m["SwapTotal"] - m["SwapFree"] for m in mem) / 1024),
                  "cached_max_mib": round(max(m["Cached"] for m in mem) / 1024), "dirty_max_mib": round(max(m["Dirty"] for m in mem) / 1024, 1),
                  "psi_memory_some_avg10_max": psi("mem_some_avg10"), "psi_memory_full_avg10_max": psi("mem_full_avg10"), "psi_cpu_some_avg10_max": psi("cpu_some_avg10"),
                  "psi_io_some_avg10_max": psi("io_some_avg10"), "psi_io_full_avg10_max": psi("io_full_avg10"),
                  "vm_cpu_percent_mean": mean("vm_cpu_percent"), "host_cpu_percent_mean": mean("host_cpu_percent")}
    return out


def slow_vs_normal(timeline_uc1: dict, vm: dict, slow_batch_s: float = 2.5) -> dict:
    """The VM readings of the 5-minute buckets in which the median UC1 batch took more than slow_batch_s, against the other buckets."""
    keys = lambda slow: [k for k in vm if k in timeline_uc1 and (timeline_uc1[k]["median"] > slow_batch_s) == slow]
    summary = {}
    for label, ks in (("slow_buckets", keys(True)), ("normal_buckets", keys(False))):
        if not ks:
            summary[label] = {"buckets": []}
            continue
        f = lambda name, agg: round(agg(vm[k][name] for k in ks), 2)
        summary[label] = {"buckets": ks, "mem_available_min_mib": f("mem_available_min_mib", min), "swap_used_max_mib": f("swap_used_max_mib", max),
                          "psi_memory_some_avg10_max": f("psi_memory_some_avg10_max", max), "psi_memory_full_avg10_max": f("psi_memory_full_avg10_max", max),
                          "psi_cpu_some_avg10_max": f("psi_cpu_some_avg10_max", max), "psi_io_full_avg10_max": f("psi_io_full_avg10_max", max),
                          "vm_cpu_percent_mean": round(sum(vm[k]["vm_cpu_percent_mean"] for k in ks) / len(ks), 1),
                          "host_cpu_percent_mean": round(sum(vm[k]["host_cpu_percent_mean"] for k in ks) / len(ks), 1)}
    return summary


def one_sided_gate(live: dict, uc4_peak: float, stack: float) -> dict:
    g = e.gate_of(live, uc4_peak, stack)
    one = {"uc1_peak_at_most_1800_mib": g["uc1_peak_at_most_1800_mib"], "minima_slope_no_rise_above_20": g["minima_slope_no_growth_at_most_plus_20"],
           "lag_median_at_most_3_s": g["lag_median_at_most_3_s"], "lag_p95_at_most_5_s": g["lag_p95_at_most_5_s"],
           "uc2_uc4_peak_at_most_1900_mib": g["uc2_uc4_peak_at_most_1900_mib"], "stack_below_5_5_gib": g["stack_below_5_5_gib"]}
    return {**one, "pass": all(one.values()), "strict_reading_pass": g["pass"]}


def producers_of(samples_path: str, services_prefix: str = "seismic-") -> dict:
    """The replay producers are the unnamed containers of the run: the largest is the waveform producer, the other the catalog producer."""
    peaks = {k: v for k, v in e.stack_total(samples_path)["container_peaks_mib"].items() if not k.startswith((services_prefix, "p7f-"))}
    ranked = sorted(peaks.items(), key=lambda kv: -kv[1])
    return {"waveform_producer_peak_mib": ranked[0][1] if ranked else None, "catalog_producer_peak_mib": ranked[1][1] if len(ranked) > 1 else None, "names": peaks}


def host_results(out: dict, nm: str, tag: str, out_dir: str = OUT) -> dict:
    """The reconcile and scorer outputs of a serve stage (they run on the host, on the exports, and need neither Hive nor the cluster)."""
    for k in ("chain", "uc3"):
        p = os.path.join(out_dir, f"{nm}-{tag}-reconcile_{k}.json")
        if os.path.exists(p):
            rec = json.loads(r.read(p))
            out[f"reconcile_{k}"] = {kk: vv for kk, vv in rec.items() if kk != "tables"} | {"tables": rec.get("tables", rec.get("summary"))}
    for k in ("chain", "uc3"):
        p = os.path.join(out_dir, f"{nm}-{tag}-scorer_{k}.json")
        if os.path.exists(p) and os.path.getsize(p) > 5:
            out[f"scorer_{k}"] = json.loads(r.read(p))
    return out


def session(path: str) -> dict:
    name = os.path.basename(path)[: -len("_events.txt")]
    nm, tag, kind = name.rsplit("-", 2)
    lines = r.read(path).splitlines()
    text = "\n".join(lines)
    stamps = [x[:8] for x in lines if re.match(r"\d\d:\d\d:\d\d ", x)]
    head = lines[0]
    m = re.search(r"minutes=(\d+); from='([^']*)' day=(\S+) hive=(\S+) producer_memory='([^']*)'", head)
    out = {"kind": kind, "name": nm, "tag": tag, "minutes_param": int(m[1]), "from": m[2] or None, "day": m[3], "hive_running": m[4] == "True",
           "producer_memory": m[5] or ("768m (default)" if NEW_DEFAULTS in head else "512m (default)"), "uc1_driver_memory": "640m (default)" if NEW_DEFAULTS in head else "896m", "start_local": stamps[0], "minutes_whole_script": e.minutes_between(stamps[0], stamps[-1]),
           "done": os.path.exists(os.path.join(OUT, f"{name}_done.txt")), "power_and_head": next((x[9:] for x in lines if "keep-awake" in x), None),
           "powercfg_ac": next((x[9:] for x in lines if "powercfg AC" in x), None), "foreign_containers": next((x[9:] for x in lines if "foreign containers" in x), None),
           "rules_hash_before_and_after": text.count(HASH) == 2, "seismic_listing_identical": "/seismic listing identical: True" in text,
           "no_service_restart": "no service restart" in text, "oom_events_zero": "oom events: 0" in text,
           "cluster_time_line": next((x[9:] for x in lines if "cluster time of the session" in x), None), "stage_seconds": stage_seconds(lines)}
    if "STOPPED" in text:
        out["aborted"] = next(x for x in lines if "STOPPED" in x)[9:]
        if kind == "serve":
            out["hive_queries_ok"] = [x[9:] for x in lines if " ok: " in x]
            host_results(out, nm, tag)   # run by hand on the exports after the abort
        return out
    if not out["done"]:
        out["incomplete"] = "no done marker"
        return out
    base = os.path.join(OUT, name)
    if kind == "gate":
        uc1 = f"seismic-uc1-p7f-{nm}-live-{tag}"
        uc4 = f"seismic-uc4-p7f-{nm}-{tag}"
        wl = os.path.join(ROOT, "out", "replay", f"p7f_{nm}_{tag}_wave_log.jsonl")
        zero = json.loads(r.read(wl).splitlines()[0])["wall_zero_ms"] / 1000
        minutes = out["minutes_param"]
        live = d.run_readings(f"{base}_live", uc1, None)
        live.update(d.live_extras(f"{base}_live", uc1, os.path.join(OUT, f"{nm}-{tag}_live_triggers.jsonl"), wl, minutes))
        series = d.samples_of(f"{base}_live_samples.jsonl", uc1)
        live["peak_mib"] = max(v for _, v in series)
        end = zero + minutes * 60
        live["floor_of_3_minute_buckets_over_last_15_minutes_after_the_warm_up"] = d.floor_slope(series, end - 15 * 60, end)
        stack = e.stack_total(f"{base}_live_samples.jsonl")
        uc4_peak = stack["container_peaks_mib"].get(uc4)
        out.update(uc1_live=live, stack=stack, uc4_peak_mib=uc4_peak, producers=producers_of(f"{base}_live_samples.jsonl"),
                   uc4_batches=len(r.tagged(r.read(f"{base}_uc4_out.txt"), "BATCH")),
                   idle_gaps_of_uc1=e.idle_gaps(r.tagged(r.read(f"{base}_live_out.txt"), "BATCH"), zero),
                   hs2_raw_cgroup_mib=cgroup(f"{base}_cgroup_hs2.txt"), metastore_raw_cgroup_mib=cgroup(f"{base}_cgroup_metastore.txt"))
        out["timeline_by_5_minutes_after_the_wall_zero"] = timeline(base, nm, tag, zero, json.loads(r.read(wl).splitlines()[0])["replay_offset_ms"])
        out["stack_gate_peak_of_sum_mib"] = {"project_containers": stack["stack_peak_mib"], "with_replay_producers_and_the_vm_monitor": stack["all_containers_peak_mib"]}
        # the stack gate is judged on the live configuration: the services and the two jobs (no HiveServer2, no replay producers); with the producers beside it
        out["gate"] = one_sided_gate(live, uc4_peak, stack["stack_peak_mib"])
        out["gate_with_the_replay_producers_in_the_stack"] = one_sided_gate(live, uc4_peak, stack["all_containers_peak_mib"])
        out["vm_by_5_minutes_after_the_wall_zero"] = vm_timeline(f"{base}_vm_samples.jsonl", zero)
        out["vm_in_slow_and_normal_buckets"] = slow_vs_normal(out["timeline_by_5_minutes_after_the_wall_zero"]["uc1_batch_s"], out["vm_by_5_minutes_after_the_wall_zero"])
    if kind in ("day1", "day2"):
        runs = ("live",) if kind == "day1" else ("bounded",)
        for run in runs:
            b = r.tagged(r.read(f"{base}_{run}_out.txt"), "BATCH")
            rd = d.run_readings(f"{base}_{run}", f"seismic-uc1-p7f-{nm}-{run}-{tag}", None)
            rd["rates"] = e.rates(b)
            rd["stack"] = e.stack_total(f"{base}_{run}_samples.jsonl")
            out[f"uc1_{run}"] = rd
        b4 = r.tagged(r.read(f"{base}_uc4_out.txt"), "BATCH")
        out["uc4"] = {"batches": len(b4), "rates": e.rates(b4), "peak_mib": out[f"uc1_{runs[0]}"]["stack"]["container_peaks_mib"].get(
            f"seismic-uc4-p7f-{nm}-{runs[0]}-{tag}")}
        pm = re.search(r"producers exit \(waveform (\d+), catalog (\d+)\); \S+ holds (\d+) messages, \S+ (\d+)", text)
        if pm:
            out["producers"] = {"exit_codes": [int(pm[1]), int(pm[2])], "wave_messages": int(pm[3]), "catalog_messages": int(pm[4])}
            out["producer_containers_peak_mib"] = producers_of(f"{base}_live_samples.jsonl")
    if kind == "uc3":
        out["stack"] = e.stack_total(f"{base}_uc3_samples.jsonl")
    if kind == "serve":
        out["queries"] = {os.path.basename(p)[len(f"{name}_q_"):-4]: r.read(p).splitlines()[1:] for p in sorted(glob.glob(f"{base}_q_count_*.tsv"))}
        out["hs2_raw_cgroup_mib"] = cgroup(f"{base}_cgroup_hs2.txt")
        out["metastore_raw_cgroup_mib"] = cgroup(f"{base}_cgroup_metastore.txt")
        out["stack"] = e.stack_total(f"{base}_serve_samples.jsonl")
        host_results(out, nm, tag)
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
    result = {"phase": "7f", "code_head": head, "code_files_sha256_uncommitted": hashes, "gate": e.GATE, "sessions": sessions}
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        json.dump(result, f, indent=1)
        f.write("\n")
    for k, v in sessions.items():
        print(k, v.get("gate"), (v.get("uc1_live") or {}).get("lag_s"))


if __name__ == "__main__":
    main()
