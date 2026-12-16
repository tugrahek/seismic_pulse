"""Phase 6e: the memory of the UC1 container in the two latency windows against the Dev-day run of 6d, as measured (numbers only).

  p6e_memory.py --out docs/results/p6e-memory-limit.json

For each stage: the peak of the UC1 and UC2+UC4 containers, the samples above 1,950 and 2,000 MiB (the sampler writes one every 2 s),
the micro-batch interval the run used, the batch durations UC1 logged, and the delay between a chunk's send time and the moment UC1 had
it ready (from the latency results). The cause of the high peak is not known and not investigated here."""
import argparse
import csv
import json
import os
import re
import statistics
import subprocess
import sys

sys.dont_write_bytecode = True
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LOGS = os.path.join(ROOT, "out", "logs")
RESULTS = os.path.join(ROOT, "docs", "results")
GATES = (1950, 2000)
LIMIT_MIB = 2048
STAGES = {
    "p6-lat-m71-a": {"stats": "p6e_a_m71_spark_stats.csv", "uc1": "seismic-uc1-p6e-m71-a", "uc4": "seismic-uc4-p6e-m71-a", "uc1_out": "p6e_a_m71_live_uc1_out.txt",
                     "trigger_seconds": 1, "oom": "p6e_a_m71_spark_oom.txt", "latency": "p6e-m71-a-latency.json", "replay": "speed 1, one hour"},
    "p6-lat-m64-b": {"stats": "p6e_b_m64_spark_stats.csv", "uc1": "seismic-uc1-p6e-m64-b", "uc4": "seismic-uc4-p6e-m64-b", "uc1_out": "p6e_b_m64_live_uc1_out.txt",
                     "trigger_seconds": 1, "oom": "p6e_b_m64_spark_oom.txt", "latency": "p6e-m64-b-latency.json", "replay": "speed 1, one hour"},
    "p6-live-dev-a (6d)": {"stats": "p6dacc_a_spark_stats.csv", "uc1": "seismic-uc1-p6dacc-a", "uc4": "seismic-uc4-p6dacc-a", "uc1_out": "p6dacc_a_live_uc1_out.txt",
                           "trigger_seconds": 15, "oom": "p6dacc_a_spark_oom.txt", "latency": None, "replay": "speed max, one day"},
}


def mib(text: str) -> float:
    m = re.match(r"([\d.]+)(KiB|MiB|GiB)", text.strip())
    return float(m[1]) * {"KiB": 1 / 1024, "MiB": 1, "GiB": 1024}[m[2]]


def series(path: str, container: str) -> list:
    out = []
    with open(path, encoding="utf-8") as f:
        for r in csv.reader(f):
            if len(r) >= 3 and r[1] == container:
                out.append((r[0], mib(r[2].split("/")[0])))
    return out


def spacing_s(samples: list) -> float:
    from datetime import datetime
    t = [datetime.fromisoformat(s[0]).timestamp() for s in samples]
    return statistics.median(b - a for a, b in zip(t, t[1:]))


def batches(path: str) -> dict:
    ms, rows = [], []
    with open(path, encoding="utf-8", errors="replace") as f:
        for line in f:
            if line.startswith("BATCH "):
                rec = json.loads(line[6:])
                ms.append(rec["ms"])
                rows.append(rec["rows"])
    if not ms:
        return {"batches": 0}
    ms.sort()
    pct = lambda q: ms[min(len(ms) - 1, int(q * (len(ms) - 1) + 0.5))]
    return {"batches": len(ms), "duration_ms_median": statistics.median(ms), "duration_ms_p95": pct(0.95), "duration_ms_max": ms[-1], "rows_total": sum(rows)}


def container_state(name: str) -> dict:
    try:
        out = subprocess.run(["docker", "inspect", name, "--format", "{{.State.ExitCode}} {{.RestartCount}} {{.State.OOMKilled}}"], capture_output=True, text=True, check=True).stdout.split()
        return {"exit_code": int(out[0]), "restart_count": int(out[1]), "oom_killed": out[2] == "true"}
    except Exception:  # the job containers are removed after their run
        return {"inspect": "container removed after its run"}


def one(stage: dict) -> dict:
    out = {}
    for key in ("uc1", "uc4"):
        s = series(os.path.join(LOGS, stage["stats"]), stage[key])
        step = spacing_s(s)
        peak = max(s, key=lambda x: x[1])
        out[key] = {"container": stage[key], "limit_mib": LIMIT_MIB, "samples": len(s), "sample_spacing_s": round(step, 2), "peak_mib": round(peak[1], 1),
                    "peak_at_utc": peak[0], **{f"samples_above_{g}_mib": sum(1 for _, v in s if v > g) for g in GATES},
                    **{f"seconds_above_{g}_mib_about": round(sum(1 for _, v in s if v > g) * step) for g in GATES}}
    out["live_trigger_seconds"] = stage["trigger_seconds"]
    out["replay"] = stage["replay"]
    out["uc1_batches"] = batches(os.path.join(LOGS, stage["uc1_out"]))
    with open(os.path.join(LOGS, stage["oom"]), encoding="ascii") as f:
        out["oom_events"] = int(f.read().split(":")[1])
    if stage["latency"]:
        with open(os.path.join(RESULTS, stage["latency"]), encoding="utf-8") as f:
            comp = json.load(f)["components"]
        out["chunk_send_to_uc1_ready_s"] = {k: comp["chunk_send_to_ready_s"][k] for k in ("n", "median", "p95", "min", "max")}
        out["sample_to_chunk_arrival_s"] = {k: comp["sample_to_arrival_s"][k] for k in ("n", "median", "p95", "min", "max")}
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    if os.path.exists(a.out):
        raise SystemExit(f"{a.out} exists: a result is not overwritten")
    result = {"gate_mib": GATES[0], "limit_mib": LIMIT_MIB, "cause": "unconfirmed (not investigated; the micro-batch interval of 1 s against 15 s in 6d is one difference between the runs, not shown to be the cause)",
              "stages": {name: one(stage) for name, stage in STAGES.items()},
              "other_containers_after_the_runs": {c: container_state(c) for c in ("seismic-kafka-1", "seismic-namenode-1", "seismic-datanode-1")}}
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        json.dump(result, f, indent=1)
        f.write("\n")
    print(json.dumps(result, indent=1))


if __name__ == "__main__":
    main()
