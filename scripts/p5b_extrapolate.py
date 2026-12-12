"""Run-time extrapolation of the UC3 job from a probe run (Phase 5b): which time do the full backtest and the training-set run need?

  python -B scripts/p5b_extrapolate.py --log out/logs/p5b_b_probe_probe_out.txt --summary out/logs/p5b_b_probe_summary.json \\
      --feed-messages 1122000 --message-seconds 0 --out out/logs/p5b_b_probe_extrapolation.json

Reads the BATCH and SINK lines of the probe's log: per micro-batch the input messages, the cell-slots written and the trigger execution
time. A cell-slot is one (cell, slot) pair; the probe writes four rows for it (forecast, profile, label, evaluation) into four tables,
each partitioned by day, so a batch writes about four files per day it covers. Measured on a probe (offline, in the Spark image) the
core and the frame conversion take 6 s of the 279 s the batches took: the time is spent on the JVM side, in files and rows, and it is
proportional to the days written (the cell-slots of a day are always 560). Therefore:
  pooled rate = all batch seconds / all days written;  worst rate = the slowest batch's seconds per day.
Extrapolated: the backtest (730 days written, four rows per cell-slot, as in the probe) and the training-set run (6,574 days, profile and
label only, i.e. two tables; given at the probe's four-table cost per day, the safe side, and at half of it). Added: the start-up seconds of the
probe (its total minus its batches) and --message-seconds, the cost of reading the feed's messages, which the probe cannot show (every
batch of it wrote rows); the live14 run of the main stage reads the whole feed and writes almost nothing, which measures it.
The decision threshold is two hours (--limit-seconds); the exit code is 1 if a run is over it at the worst rate."""
import argparse
import json
import sys

CELLS_PER_DAY = 140 * 4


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
    return [{"batch": b, "messages": progress[b]["rows"], "cell_slots": sink[b].get("predictions_avro", 0),
             "days": sink[b].get("predictions_avro", 0) / CELLS_PER_DAY, "ms": progress[b]["ms"]}
            for b in sorted(progress) if b in sink and progress[b]["rows"]]


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--log", required=True)
    ap.add_argument("--summary", required=True, help="the JSON of the probe stage: spark_job_seconds, max_offsets_per_trigger")
    ap.add_argument("--feed-messages", type=int, required=True, help="messages of the whole feed topic (history + reference producer)")
    ap.add_argument("--message-seconds", type=float, help="seconds to read the whole feed without writing; default: measured on the batches "
                    "of the log that wrote no forecasts (a live14 run reads the whole feed and writes only 176 days), else 0")
    ap.add_argument("--limit-seconds", type=int, default=7200)
    ap.add_argument("--run-id", required=True, help="the run whose log this is (named in the result)")
    ap.add_argument("--out")
    a = ap.parse_args()
    every = batches(text(a.log))
    rows = [r for r in every if r["days"]]
    idle = [r for r in every if not r["days"]]
    rate = sum(r["ms"] for r in idle) / max(sum(r["messages"] for r in idle), 1) / 1000       # seconds per message when nothing is written
    if a.message_seconds is None:
        a.message_seconds = rate * a.feed_messages
    summary = json.load(open(a.summary, encoding="utf-8-sig"))
    inside = sum(r["ms"] for r in rows) / 1000
    days = sum(r["days"] for r in rows)
    fixed = summary["spark_job_seconds"] - inside - sum(r["ms"] for r in idle) / 1000
    pooled, worst = inside / days, max(r["ms"] / 1000 / r["days"] for r in rows)
    total = lambda d, rate: fixed + a.message_seconds + d * rate
    backtest_days, training_days = 730, 6574
    result = {"run_id": a.run_id, "probe": {"batches": rows, "batches_without_forecasts": idle, "seconds_per_message_when_nothing_is_written": rate, "job_seconds": summary["spark_job_seconds"], "seconds_inside_batches": inside,
                        "days_written": days, "fixed_seconds": fixed, "max_offsets_per_trigger": summary["max_offsets_per_trigger"]},
              "seconds_per_day_written": {"pooled": pooled, "worst_batch": worst}, "message_seconds_assumed": a.message_seconds,
              "backtest_2018_2019": {"days": backtest_days, "seconds_pooled": total(backtest_days, pooled),
                                     "seconds_worst": total(backtest_days, worst)},
              "training_set_2001_2018": {"days": training_days, "seconds_pooled_four_tables": total(training_days, pooled),
                                         "seconds_worst_four_tables": total(training_days, worst),
                                         "seconds_pooled_two_tables": total(training_days, pooled / 2),
                                         "seconds_worst_two_tables": total(training_days, worst / 2)}}
    over = [k for k, v in (("backtest", result["backtest_2018_2019"]["seconds_worst"]),
                           ("training, four tables, worst rate", result["training_set_2001_2018"]["seconds_worst_four_tables"])) if v > a.limit_seconds]
    result["limit_seconds"], result["over_the_limit_at_the_worst_rate"] = a.limit_seconds, over
    text_out = json.dumps(result, indent=1)
    if a.out:
        open(a.out, "w", encoding="utf-8", newline="\n").write(text_out + "\n")
    print(text_out)
    sys.exit(1 if over else 0)


if __name__ == "__main__":
    main()
