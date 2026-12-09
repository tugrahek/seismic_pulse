"""One launcher for both ways of running a job (course section 5): 'live' reads the topics as a never-ending stream,
'bounded' runs the very same query with Trigger.AvailableNow, which processes everything up to the offsets known at
start and then stops. A job only builds a streaming DataFrame and a writer; the trigger is chosen here."""
import argparse
import json
import os

from . import config as cfgmod
from . import runs
from .session import build_spark


def parse_args(description: str, extra=None):
    ap = argparse.ArgumentParser(description=description)
    ap.add_argument("--mode", choices=["live", "bounded"], required=True)
    ap.add_argument("--config", default="/work/conf/rules.v1.json")
    ap.add_argument("--run-id", help="default: generated; pass the same id to resume a run from its checkpoint")
    ap.add_argument("--replay-log", default="/out/replay/waveform_log.jsonl")
    if extra:
        extra(ap)
    return ap.parse_args()


def trigger_for(mode: str, cfg) -> dict:
    if mode == "bounded":
        return {"availableNow": True}
    return {"processingTime": f"{int(cfg.sink['live_trigger_seconds'])} seconds"}


def run_streaming_job(job: str, args, build_df, sink_format_for_mode, table_dir: str, per_run_path: bool = True):
    """build_df(spark, cfg, run_id) -> streaming DataFrame with columns rule_version and dt among others.

    Spark's file sink keeps a commit log (_spark_metadata) in its output directory. A new query (new checkpoint) that
    writes to a directory whose log already holds batch 0 finds that batch 'already committed' and SILENTLY SKIPS the
    write. Two runs must therefore never share a sink directory: with per_run_path the sink writes to
    <table_dir>/run_id=<run_id>/ and the Hive table carries run_id as a partition column (so build_df must not emit a
    run_id column). Resuming the same run (same --run-id and checkpoint) keeps its own log, as intended."""
    cfg = cfgmod.load(args.config)
    run_id = args.run_id or runs.new_run_id(job, args.mode)
    spark = build_spark(f"{job}-{args.mode}-{run_id}")
    start = runs.utcnow()
    df = build_df(spark, cfg, run_id)
    fmt = sink_format_for_mode(args.mode)
    path = f"{cfg.output_root}/{args.mode}/{table_dir}" + (f"/run_id={run_id}" if per_run_path else "")
    writer = (
        df.coalesce(1).writeStream.format(fmt).outputMode("append")
        .option("path", path)
        .option("checkpointLocation", f"{cfg.checkpoint_root}/{job}/{run_id}")
        .option("maxRecordsPerFile", int(cfg.sink["max_records_per_file"]))
        .partitionBy("rule_version", "dt")
        .trigger(**trigger_for(args.mode, cfg))
    )
    query = writer.start()
    print(f"[{job}] run_id={run_id} mode={args.mode} format={fmt} path={path}", flush=True)
    try:
        query.awaitTermination()
    finally:
        end = runs.utcnow()
        offsets = runs.source_offsets(query)
        runs.write_experiment_run(
            spark, cfg, run_id=run_id, run_kind=args.mode, code_commit=os.environ.get("CODE_COMMIT", "unknown"),
            offsets=offsets, replay=runs.read_replay_info(args.replay_log), start_time=start, end_time=end)
        print(f"[{job}] experiment_runs row written for {run_id}; source_offsets={offsets}", flush=True)
    if args.mode == "bounded" and json.loads(offsets)["input_rows"] == 0:
        raise SystemExit(f"[{job}] bounded run {run_id} processed 0 input rows: nothing was written "
                         f"(empty source, or a sink directory that already committed batch 0)")
    return run_id, spark
