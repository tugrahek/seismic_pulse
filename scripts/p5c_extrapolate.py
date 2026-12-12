"""Run-time extrapolation of the UC3 training-set job from the short timing run of Phase 5c.

  python -B scripts/p5c_extrapolate.py --log out/logs/p5c_c1_time_time_out.txt --summary out/logs/p5c_c1_time_summary.json \\
      --run-id p5c-time-c1 --out docs/results/p5c-extrapolation-p5c-time-c1.json

The timing run feeds the feed 2000-01-01..2001-07-01 and writes the training rows of the half year 2001-H1 (181 days) in micro-batches of
the same size as the full run. Per micro-batch the log has the input messages, the rows written (a day is 140 cells x 4 slots = 560 rows
per table) and the trigger execution seconds. The full run writes 6,939 days (2001-01-01..2020-01-01) from a feed whose messages per day
are the same as in the timing run (798 k messages in 7,320 days against 55 k in 546), so the cost has two parts:
  per message read (batches that wrote nothing: the core folds the feed, no rows leave) and per day written (the rest of a batch that wrote).
  message rate = seconds / messages of the batches that wrote nothing (pooled), or the slowest of them (worst, includes the JVM warm-up of
  the first batch); day rate = (batch seconds - message rate x its messages) / days of the batches that wrote rows, the same for worst.
Extrapolated = start-up seconds of the timing run (its total minus its batches) + messages x message rate + days x day rate. Both the pooled
and the worst figure are given, for one parameter set and for the two runs (course-literal and 5a values). Besides, a crude upper bound that
charges every message and every day at the slowest per-message and per-day rate seen in any batch. The decision threshold is
--limit-seconds (two hours) per run; exit code 1 if the upper bound of a run is over it."""
import argparse
import json
import sys
from datetime import date

ROWS_PER_DAY = 140 * 4
FULL_DAYS = (date(2020, 1, 1) - date(2001, 1, 1)).days


def text(path: str) -> str:
    raw = open(path, "rb").read()
    return (raw.decode("utf-16") if raw[:2] in (b"\xff\xfe", b"\xfe\xff") else raw.decode("utf-8", errors="replace")).replace("\x00", "")


def batches(log_text: str) -> list:
    sink, progress = {}, {}
    for line in log_text.splitlines():
        if line.startswith("SINK {"):
            d = json.loads(line[5:])
            sink[d["batch"]] = d
        elif line.startswith("BATCH {"):
            d = json.loads(line[6:])
            progress[d["batch"]] = d
    return [{"batch": b, "messages": progress[b]["rows"], "rows_written": sink[b].get("uc3_train_features", 0),
             "days": sink[b].get("uc3_train_features", 0) / ROWS_PER_DAY, "seconds": progress[b]["ms"] / 1000.0}
            for b in sorted(progress) if b in sink and progress[b]["rows"]]


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--log", required=True)
    ap.add_argument("--summary", required=True, help="the JSON of the time stage: spark_job_seconds")
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--feed-messages", type=int, required=True, help="messages of the whole feed topic")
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
    out = {"run_id": a.run_id, "batches": rows, "days_written_in_timing_run": days, "batch_seconds": seconds,
           "startup_seconds": startup, "message_seconds": {"pooled": msg_pooled, "worst": msg_worst},
           "day_seconds": {"pooled": day_pooled, "worst": day_worst}, "feed_messages": a.feed_messages, "full_run_days": FULL_DAYS,
           "one_run_seconds": one, "two_runs_seconds": {k: 2 * v for k, v in one.items()},
           "limit_seconds": a.limit_seconds, "one_run_within_limit_at_upper_bound": one["upper_bound"] <= a.limit_seconds,
           "two_runs_within_limit_at_upper_bound": 2 * one["upper_bound"] <= a.limit_seconds}
    text_out = json.dumps(out, indent=1) + "\n"
    if a.out:
        with open(a.out, "w", encoding="utf-8", newline="\n") as f:
            f.write(text_out)
    print(text_out)
    sys.exit(0 if out["one_run_within_limit_at_upper_bound"] else 1)


if __name__ == "__main__":
    main()
