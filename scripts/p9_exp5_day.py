"""Phase 9d, Step A (Experiment 5 on one full day): the figures of one run and the result file of the step. Host only.

  python -B scripts/p9_exp5_day.py run --out-log F --samples F --vm-samples F --container C --start ISO --end ISO --wall S --expected N
        one JSON line: messages consumed (sum of the end offsets of the last batch), consumed_all, batches that read rows, batch median and p95 (ms),
        span of the batches (start of the first to the end of the last; the start-up before the first batch is outside it), messages per second of the
        wall time and of the span, UC1 peak (MiB, docker stats of the container), host CPU mean and max during the run (VM sampler, Windows total)
  python -B scripts/p9_exp5_day.py build --result out/p9/exp5day-<tag>_result.json
        writes docs/results/p9-exp5-day.json and docs/figures/p9/exp5_day_parallelism.png from the step's result file

The definitions follow scripts/p7h_report.py (Experiment 5 on one hour), so the day and the hour can be read side by side."""
import argparse
import hashlib
import json
import os
import statistics
import sys
from datetime import datetime

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(ROOT, "docs", "results", "p9-exp5-day.json")
FIGURE = os.path.join(ROOT, "docs", "figures", "p9", "exp5_day_parallelism.png")


def epoch(ts: str) -> float:
    return datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp()


def pct(values, q):
    s = sorted(values)
    return s[min(len(s) - 1, max(0, int(round(q * (len(s) - 1)))))] if s else None


def batches_of(path: str) -> list:
    out = []
    if not os.path.exists(path):
        return out
    with open(path, encoding="utf-8", errors="replace") as f:
        for line in f:
            if line.startswith("BATCH {"):
                out.append(json.loads(line[6:]))
    return out


def consumed(batches: list) -> int:
    for b in reversed(batches):
        try:
            end = json.loads(b["end"])
        except (TypeError, ValueError):
            continue
        return sum(int(v) for parts in end.values() for v in parts.values())
    return 0


def read_jsonl(path: str) -> list:
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8", errors="replace") as f:
        return [json.loads(l) for l in f if l.strip()]


def run_figures(out_log, samples, vm_samples, container, start, end, wall, expected) -> dict:
    bs = batches_of(out_log)
    rows = [b for b in bs if b.get("rows", 0) > 0]
    n = consumed(bs)
    r = {"messages_consumed": n, "consumed_all": n == expected, "expected": expected, "batch_records": len(bs), "batches": len(rows)}
    if rows:
        ms = [b["ms"] for b in rows]
        span = epoch(rows[-1]["ts"]) + rows[-1]["ms"] / 1000 - epoch(rows[0]["ts"])
        total = sum(b["rows"] for b in rows)
        r.update(batch_ms_median=statistics.median(ms), batch_ms_p95=pct(ms, 0.95), first_batch_ms=rows[0]["ms"], span_s=round(span, 1),
                 rows_read=total, msg_per_s_wall=round(n / wall, 1) if wall else None, msg_per_s_span=round(total / span, 1) if span > 0 else None,
                 startup_before_first_batch_s=round(epoch(rows[0]["ts"]) - epoch(start), 1))
    peak = [s["stats"][container] for s in read_jsonl(samples) if container in s.get("stats", {})]
    r["uc1_peak_mib"] = round(max(peak), 1) if peak else None
    r["uc1_samples"] = len(peak)
    a, b = epoch(start), epoch(end)
    cpu = [s["host_cpu_percent"] for s in read_jsonl(vm_samples) if a <= epoch(s["t"]) <= b and s.get("host_cpu_percent") is not None]
    r["host_cpu_during_mean"] = round(statistics.mean(cpu), 1) if cpu else None
    r["host_cpu_during_max"] = max(cpu) if cpu else None
    r["host_cpu_samples"] = len(cpu)
    return r


def sha256(path):
    with open(path, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


def build(result_path: str) -> dict:
    with open(result_path, encoding="utf-8-sig") as f:
        res = json.load(f)
    runs = []
    for r in res["runs"]:
        fig = r.get("figures") if isinstance(r.get("figures"), dict) else {}
        runs.append({"run_id": r["run_id"], "parallelism": f"local[{r['cores']}]", "status": r["status"], "wall_s": r.get("wall_s"), "exit": r.get("exit"),
                     "messages_consumed": fig.get("messages_consumed"), "consumed_all": fig.get("consumed_all"),
                     "msg_per_s_wall": fig.get("msg_per_s_wall"), "msg_per_s_span": fig.get("msg_per_s_span"), "span_s": fig.get("span_s"),
                     "startup_before_first_batch_s": fig.get("startup_before_first_batch_s"), "first_batch_ms": fig.get("first_batch_ms"),
                     "batches": fig.get("batches"), "batch_ms_median": fig.get("batch_ms_median"), "batch_ms_p95": fig.get("batch_ms_p95"),
                     "uc1_peak_mib": fig.get("uc1_peak_mib"), "host_cpu_before": r.get("host_cpu_before"),
                     "host_cpu_during_mean": fig.get("host_cpu_during_mean"), "host_cpu_during_max": fig.get("host_cpu_during_max"),
                     "rows_equal_reference": r.get("rows_equal_reference"), "guard": r.get("guard"), "start_utc": r.get("start"), "end_utc": r.get("end")})
    out = {"what": "Experiment 5 on one full day: UC1 bounded at local[2], local[4], local[1] (this order), 2019-07-06, 40 stations",
           "generated_by": "scripts/p9_exp5_day.py build", "harness": "scripts/p9-exp5-day.ps1", "tag": res["tag"], "topic": res["topic"],
           "topic_check": res.get("topic_check"), "settings": "defaults of the code (no UC4 hook, no triggers topic); only SPARK_LOCAL_CORES differs",
           "reference": "p7-exp1b-0706-bounded (triggers and station health, run_id and wall-clock fields left out)",
           "definitions": {"wall_s": "UC1 container start to exit (start-up included), as in p9-14day-uc1-throughput.json",
                           "msg_per_s_span": "rows read / (end of the last batch - start of the first batch): without the start-up before the first batch, as in 7h"},
           "runs": runs, "one_run_per_setting": True, "spread": "none (one run per setting)",
           "step": {k: res.get(k) for k in ("step_minutes", "service_restart", "oom_killed", "seis_topics_after", "topics_before", "topics_after",
                                             "rules_sha256_before", "rules_sha256_after", "stack_peak_mib_guard_checks", "ok")},
           "sources_sha256": {os.path.relpath(result_path, ROOT).replace(os.sep, "/"): sha256(result_path)}}
    with open(OUT, "w", encoding="utf-8", newline="\n") as f:
        json.dump(out, f, indent=1)
        f.write("\n")
    draw(out)
    return out


def draw(d: dict):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    done = [r for r in d["runs"] if r["status"] == "completed"]
    if not done:
        return
    order = sorted(d["runs"], key=lambda r: int(r["parallelism"][6:-1]))      # every setting on the axis; a stopped run has no bar and says why
    x = [r["parallelism"] for r in order]
    top = max(max(r["msg_per_s_wall"], r["msg_per_s_span"]) for r in done) * 1.18
    fig, axes = plt.subplots(1, 2, figsize=(9.6, 3.9), sharey=True)
    for ax, key, title in ((axes[0], "msg_per_s_wall", "messages per second of the wall time"),
                           (axes[1], "msg_per_s_span", "messages per second of the batch span")):
        for i, r in enumerate(order):
            if r["status"] == "completed":
                ax.bar(i, r[key], color="#1f5fa8", width=0.5)
                ax.text(i, r[key], f"{r[key]:,.0f}", ha="center", va="bottom", fontsize=8)
            else:
                note = "stopped by the\nmemory guard\n" + (f"at {r['uc1_peak_mib']:,.0f} MiB\n" if r.get("uc1_peak_mib") else "") + \
                       (f"after {r['messages_consumed']:,}\nmessages" if r.get("messages_consumed") else "")
                ax.text(i, top * 0.04, note, ha="center", va="bottom", fontsize=7, color="#444444")
        ax.set_xticks(range(len(x)))
        ax.set_xticklabels(x)
        ax.set_title(title, fontsize=9)
        ax.set_ylim(0, top)
        ax.grid(axis="y", alpha=0.25, linewidth=0.6)
        for side in ("top", "right"):
            ax.spines[side].set_visible(False)
    fig.suptitle(f"UC1 bounded, 2019-07-06, 40 stations, {done[0]['messages_consumed']:,} messages; one run per setting", fontsize=10)
    fig.tight_layout()
    os.makedirs(os.path.dirname(FIGURE), exist_ok=True)
    fig.savefig(FIGURE, dpi=120)


def main(argv=None):
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("run")
    for k in ("out-log", "samples", "vm-samples", "container", "start", "end"):
        p.add_argument("--" + k, required=True)
    p.add_argument("--wall", type=float, required=True)
    p.add_argument("--expected", type=int, required=True)
    p = sub.add_parser("build")
    p.add_argument("--result", required=True)
    a = ap.parse_args(argv)
    if a.cmd == "run":
        print(json.dumps(run_figures(a.out_log, a.samples, a.vm_samples, a.container, a.start, a.end, a.wall, a.expected)))
        return 0
    out = build(a.result)
    print(json.dumps({"runs": [(r["parallelism"], r["status"], r["wall_s"]) for r in out["runs"]]}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
