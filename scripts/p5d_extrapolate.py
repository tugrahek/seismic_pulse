"""Run-time extrapolation of the UC3 backtest (live job, window backtest, 2018-01-01..2020-01-01, model v1) from the timing slice of Phase 5d.

  python -B out/p5d/p5d_extrapolate.py --log out/logs/p5d_d1_slice_slice_out.txt --summary out/logs/p5d_d1_slice_summary.json \\
      --feed-messages <messages of the whole feed topic> --out docs/results/p5d-extrapolation-d1.json

The slice is the same live job over the feed 2000-01-01..2001-07-01 and the window trtime (181 days emitted, 560 forecasts a day = 140 cells x
4 slots) with the same micro-batch size as the full run. Same model as p5c_extrapolate.py: a per-message cost (batches that wrote nothing)
and a per-day cost (the rest of the batches that wrote); the full run reads --feed-messages messages and writes 730 days. Both a pooled
figure, a worst-batch figure and a crude upper bound are given. Exit code 1 if the upper bound is over --limit-seconds (two hours)."""
import argparse
import json
import os
import sys
from datetime import date

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "scripts"))
sys.dont_write_bytecode = True
from p5c_extrapolate import text  # noqa: E402

ROWS_PER_DAY = 140 * 4
FULL_DAYS = (date(2020, 1, 1) - date(2018, 1, 1)).days
TABLE = "predictions_avro"


def batches(log_text: str) -> list:
    sink, progress = {}, {}
    for line in log_text.splitlines():
        if line.startswith("SINK {"):
            d = json.loads(line[5:])
            sink[d["batch"]] = d
        elif line.startswith("BATCH {"):
            d = json.loads(line[6:])
            progress[d["batch"]] = d
    return [{"batch": b, "messages": progress[b]["rows"], "rows_written": sink[b].get(TABLE, 0), "days": sink[b].get(TABLE, 0) / ROWS_PER_DAY,
             "seconds": progress[b]["ms"] / 1000.0} for b in sorted(progress) if b in sink and progress[b]["rows"]]


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--log", required=True)
    ap.add_argument("--summary", required=True)
    ap.add_argument("--feed-messages", type=int, required=True)
    ap.add_argument("--limit-seconds", type=int, default=7200)
    ap.add_argument("--out")
    a = ap.parse_args()
    rows = batches(text(a.log))
    summary = json.load(open(a.summary, encoding="utf-8-sig"))
    written = [r for r in rows if r["days"]]
    idle = [r for r in rows if not r["days"]]
    if not written or not idle:
        sys.exit("the log needs micro-batches that wrote rows and micro-batches that wrote nothing")
    days, seconds = sum(r["days"] for r in written), sum(r["seconds"] for r in rows)
    startup = max(summary["spark_job_seconds"] - seconds, 0.0)
    msg_pooled = sum(r["seconds"] for r in idle) / sum(r["messages"] for r in idle)
    msg_worst = max(r["seconds"] / r["messages"] for r in idle)
    day_of = lambda rate: [(r["seconds"] - rate * r["messages"]) / r["days"] for r in written]
    day_pooled = max(sum((r["seconds"] - msg_pooled * r["messages"]) for r in written) / days, 0.0)
    day_worst = max(day_of(msg_worst) + day_of(msg_pooled))
    full = lambda m, d: startup + a.feed_messages * m + FULL_DAYS * d
    crude_msg = max(r["seconds"] / r["messages"] for r in rows)
    crude_day = max(r["seconds"] / r["days"] for r in written)
    one = {"pooled": full(msg_pooled, day_pooled), "worst": full(msg_worst, day_worst),
           "upper_bound": startup + a.feed_messages * crude_msg + FULL_DAYS * crude_day}
    out = {"run_id": summary.get("run_id"), "batches": rows, "days_written_in_slice": days, "batch_seconds": seconds,
           "startup_seconds": startup, "message_seconds": {"pooled": msg_pooled, "worst": msg_worst},
           "day_seconds": {"pooled": day_pooled, "worst": day_worst}, "feed_messages": a.feed_messages, "full_run_days": FULL_DAYS,
           "one_run_seconds": one, "limit_seconds": a.limit_seconds, "within_limit_at_upper_bound": one["upper_bound"] <= a.limit_seconds}
    text_out = json.dumps(out, indent=1) + "\n"
    if a.out:
        with open(a.out, "w", encoding="utf-8", newline="\n") as f:
            f.write(text_out)
    print(text_out)
    sys.exit(0 if out["within_limit_at_upper_bound"] else 1)


if __name__ == "__main__":
    main()
