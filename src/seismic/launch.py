"""One launcher for both ways of running a job (course section 5): 'live' reads the topics as a never-ending stream,
'bounded' runs the very same query with Trigger.AvailableNow, which processes everything up to the offsets known at
start and then stops. A job only builds a streaming DataFrame and a writer; the trigger is chosen here.

Recovery (Phase 1b): a run is resumed by passing the same --run-id. Spark replays a planned but uncommitted batch from the
checkpoint; the file sink makes that idempotent for readers that follow its commit log, but Hive and the course scorer
read the files directly, so files of an aborted batch must not be left behind. On resume sink_cleanup.reconcile_sink()
lists them; with --reconcile-delete it deletes them."""
import argparse
import json
import os
import threading
import time

from pyspark.sql.streaming import StreamingQueryListener

from . import config as cfgmod
from . import runs
from . import sinks
from .sink_cleanup import reconcile_sink
from .session import build_spark


def parse_args(description: str, extra=None):
    ap = argparse.ArgumentParser(description=description)
    ap.add_argument("--mode", choices=["live", "bounded"], required=True)
    ap.add_argument("--config", default="/work/conf/rules.v1.json")
    ap.add_argument("--run-id", help="default: generated; pass the same id to resume a run from its checkpoint")
    ap.add_argument("--replay-log", default="/out/replay/waveform_log.jsonl")
    ap.add_argument("--stop-file", default="/tmp/stop",
                    help="graceful stop: when this file exists the query is stopped between two micro-batches")
    ap.add_argument("--stop-after-batches", type=int, default=0,
                    help="graceful stop after this many non-empty micro-batches of this process (0 = never)")
    ap.add_argument("--announce-trigger", action="store_true",
                    help="print a TRIGGER_ACTIVE line each time a micro-batch starts (lets a test kill the process mid-batch)")
    ap.add_argument("--reconcile-delete", action="store_true",
                    help="on resume, delete the sink files that the commit log does not list (default: only list them; "
                         "refused below /seismic)")
    ap.add_argument("--max-offsets-per-trigger", type=int, help="override kafka.max_offsets_per_trigger of the config file")
    ap.add_argument("--live-trigger-seconds", type=int,
                    help="live runs: seconds between two micro-batches, i.e. how often files are rolled "
                         "(default: sink.live_trigger_seconds of the config file, 10)")
    ap.add_argument("--progress-log", action="store_true",
                    help="also print each micro-batch's full StreamingQueryProgress as a PROGRESS line (time per phase, state store metrics)")
    if extra:
        extra(ap)
    return ap.parse_args()


def trigger_for(mode: str, cfg, live_seconds: int = None) -> dict:
    return cfg.trigger(mode, live_seconds)


class _ProgressPrinter(StreamingQueryListener):
    """One JSON line per finished micro-batch on stdout, so a run's batches and watermarks can be read from its log. With full=True a
    second line, PROGRESS, carries the whole progress record of the batch."""

    def __init__(self, full: bool = False):
        super().__init__()
        self.full = full

    def onQueryStarted(self, event):
        print(f"QUERY_STARTED id={event.id} runId={event.runId}", flush=True)

    def onQueryProgress(self, event):
        p = event.progress
        src = p.sources[0] if p.sources else None
        print("BATCH " + json.dumps({
            "batch": p.batchId, "rows": p.numInputRows, "watermark": (p.eventTime or {}).get("watermark"),
            "ts": p.timestamp, "ms": (p.durationMs or {}).get("triggerExecution"),
            "start": src.startOffset if src else None, "end": src.endOffset if src else None}), flush=True)
        if self.full:
            print("PROGRESS " + json.dumps(json.loads(p.json), separators=(",", ":")), flush=True)

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        print(f"QUERY_TERMINATED id={event.id} exception={event.exception}", flush=True)


def _announce_triggers(query):
    """Daemon thread: one line on the rising edge of 'a micro-batch is executing' (test aid, see --announce-trigger)."""
    active = False
    while query.isActive:
        now = bool(query.status.get("isTriggerActive", False))
        if now and not active:
            print(f"TRIGGER_ACTIVE t={int(time.time() * 1000)}", flush=True)
        active = now
        time.sleep(0.02)


def _consumed_offsets(query) -> int:
    """Sum over all partitions of the end offsets of the last finished micro-batch."""
    last = query.lastProgress
    if not last or not last.get("sources"):
        return 0
    end = runs._offsets(last["sources"][0].get("endOffset"))
    return sum(int(v) for parts in end.values() for v in parts.values()) if end else 0


def _wait_graceful(query, args):
    """Block until the query ends, or stop it cleanly between two micro-batches when asked to."""
    while True:
        if query.awaitTermination(1):
            return
        batches = sum(1 for p in query.recentProgress if p.get("numInputRows", 0) > 0)
        offset_sum = getattr(args, "stop_at_offset_sum", 0)
        want = (os.path.exists(args.stop_file) or (args.stop_after_batches and batches >= args.stop_after_batches)
                or (offset_sum and _consumed_offsets(query) >= offset_sum))
        if not want:
            continue
        # stop only while no micro-batch is executing (poll tightly: with a processing-time trigger the idle gap is long)
        deadline = time.time() + 300
        while query.status.get("isTriggerActive", False) and time.time() < deadline:
            time.sleep(0.01)
        print(f"GRACEFUL_STOP requested (stop file={os.path.exists(args.stop_file)}, batches this process={batches})",
              flush=True)
        query.stop()
        return


def run_streaming_job(job: str, args, build_df, sink_format_for_mode, table_dir: str, per_run_path: bool = True,
                      spark_conf: dict = None):
    """build_df(spark, cfg, run_id) -> streaming DataFrame with columns rule_version and dt among others.

    Spark's file sink keeps a commit log (_spark_metadata) in its output directory. A new query (new checkpoint) that
    writes to a directory whose log already holds batch 0 finds that batch 'already committed' and SILENTLY SKIPS the
    write. Two runs must therefore never share a sink directory: with per_run_path the sink writes to
    <table_dir>/run_id=<run_id>/ and the Hive table carries run_id as a partition column (so build_df must not emit a
    run_id column). Resuming the same run (same --run-id and checkpoint) keeps its own log, as intended."""
    cfg = cfgmod.load(args.config)
    if args.max_offsets_per_trigger:
        cfg.raw["kafka"]["max_offsets_per_trigger"] = args.max_offsets_per_trigger
    run_id = args.run_id or runs.new_run_id(job, args.mode)
    spark = build_spark(f"{job}-{args.mode}-{run_id}", spark_conf)
    spark.streams.addListener(_ProgressPrinter(getattr(args, "progress_log", False)))
    start = runs.utcnow()
    path = f"{cfg.output_root}/{args.mode}/{table_dir}" + (f"/run_id={run_id}" if per_run_path else "")
    checkpoint = f"{cfg.checkpoint_root}/{job}/{run_id}"
    if os.path.exists(args.stop_file):
        os.remove(args.stop_file)  # a leftover from an earlier stop must not stop this process at once
    rec = reconcile_sink(spark, path, checkpoint, delete=args.reconcile_delete)
    print(f"[{job}] reconcile: {json.dumps(rec)}", flush=True)
    df = build_df(spark, cfg, run_id)
    fmt = sink_format_for_mode(args.mode)
    writer = (
        df.coalesce(1).writeStream.format(fmt).outputMode("append")
        .option("path", path)
        .option("checkpointLocation", checkpoint)
        .option("maxRecordsPerFile", int(cfg.sink["max_records_per_file"]))
        .partitionBy("rule_version", "dt")
        .trigger(**trigger_for(args.mode, cfg, args.live_trigger_seconds))
    )
    query = writer.start()
    print(f"[{job}] run_id={run_id} mode={args.mode} format={fmt} path={path}", flush=True)
    if args.announce_trigger:
        threading.Thread(target=_announce_triggers, args=(query,), daemon=True).start()
    try:
        _wait_graceful(query, args)
    finally:
        end = runs.utcnow()
        offsets = runs.source_offsets(query)
        runs.write_experiment_run(
            spark, cfg, run_id=run_id, run_kind=args.mode, code_commit=os.environ.get("CODE_COMMIT", "unknown"),
            offsets=offsets, replay=runs.read_replay_info(args.replay_log), start_time=start, end_time=end)
        print(f"[{job}] experiment_runs row written for {run_id}; source_offsets={offsets}", flush=True)
    if args.mode == "bounded" and json.loads(offsets)["input_rows"] == 0 and not rec["resumed"]:
        raise SystemExit(f"[{job}] bounded run {run_id} processed 0 input rows: nothing was written "
                         f"(empty source, or a sink directory that already committed batch 0)")
    return run_id, spark


def run_table_job(job: str, args, build_df, split, *, tables: list, checkpoint_root: str, output_root: str,
                  staging_root: str, spark_conf: dict, reorder_lateness_ms: int, publish_extra=None, versions: dict = None):
    """Like run_streaming_job, for a query whose output feeds several tables through foreachBatch and sinks.TableWriter.

    build_df(spark, cfg, run_id) -> streaming DataFrame; split(batch_df, cfg, run_id, fmt) -> [(table, DataFrame,
    partition columns, avro schema or None)]. Live runs write Avro under <output_root>/live/, bounded runs Parquet under
    <output_root>/bounded/. Side tables named side/<table> are Avro under <output_root>/side/ in both modes. Resume a run
    by passing the same --run-id.

    versions, if given, is {"feature_version": ..., "model_versions": ...} for the run's provenance row (default "none").

    publish_extra(batch_df, batch_id), if given, runs after a batch's table files are in place and before the batch is
    committed, so it is at-least-once.

    A bounded run's Parquet tables carry the TIMESTAMP twins of their _ms columns (see timecols). The run's provenance goes
    to side/experiment_run_segments; finalize_run.py writes the run's single experiment_runs row after all its jobs."""
    cfg = cfgmod.load(args.config)
    if args.max_offsets_per_trigger:
        cfg.raw["kafka"]["max_offsets_per_trigger"] = args.max_offsets_per_trigger
    run_id = args.run_id or runs.new_run_id(job, args.mode, prefix="p2")
    checkpoint = f"{checkpoint_root.rstrip('/')}/{job}/{run_id}"
    if checkpoint.startswith("/seismic/"):
        raise SystemExit("the checkpoint root must lie outside /seismic")
    spark = build_spark(f"{job}-{args.mode}-{run_id}", spark_conf)
    spark.streams.addListener(_ProgressPrinter(getattr(args, "progress_log", False)))
    start = runs.utcnow()
    fmt = "avro" if args.mode == "live" else "parquet"
    base = f"{output_root.rstrip('/')}/{args.mode}"
    writer = sinks.TableWriter(spark, output_root, staging_root, run_id, args.fail_after_publishes)
    ckpt_path = spark._jvm.org.apache.hadoop.fs.Path(checkpoint)
    resumed = ckpt_path.getFileSystem(spark._jsc.hadoopConfiguration()).exists(ckpt_path)

    def location(table):
        """(directory, format) of a table."""
        if table.startswith("side/"):
            return f"{output_root.rstrip('/')}/{table}", "avro"
        return f"{base}/{table}", fmt

    if not resumed:
        writer.refuse_if_published([location(t)[0] for t in tables])
    if os.path.exists(args.stop_file):
        os.remove(args.stop_file)

    def handle(batch_df, batch_id):
        batch_df.persist()
        try:
            rows = batch_df.count()  # every state partition is evaluated exactly once, then read from the cache
            written = {}
            if rows:
                for table, df, partitions, schema in split(batch_df, cfg, run_id, fmt):
                    n = df.count()
                    if n:
                        directory, table_format = location(table)
                        writer.publish(df, directory, partitions, f"{run_id}-b{batch_id:06d}", table_format, schema)
                    written[table] = n
                if publish_extra:
                    publish_extra(batch_df, batch_id)
            print("SINK " + json.dumps({"batch": batch_id, "rows": rows, **written}), flush=True)
        finally:
            batch_df.unpersist()

    query = (build_df(spark, cfg, run_id).writeStream.foreachBatch(handle).outputMode("append")
             .option("checkpointLocation", checkpoint)
             .trigger(**trigger_for(args.mode, cfg, args.live_trigger_seconds)).start())
    print(f"[{job}] run_id={run_id} mode={args.mode} format={fmt} tables={base} resumed={resumed}", flush=True)
    if args.announce_trigger:
        threading.Thread(target=_announce_triggers, args=(query,), daemon=True).start()
    try:
        _wait_graceful(query, args)
    finally:
        offsets = runs.source_offsets(query)
        row = runs.experiment_run_frame(
            spark, cfg, run_id=run_id, run_kind=args.mode, code_commit=os.environ.get("CODE_COMMIT", "unknown"),
            offsets=offsets, replay=runs.read_replay_info(args.replay_log), start_time=start, end_time=runs.utcnow(),
            reorder_lateness_ms=reorder_lateness_ms, **(versions or {}))
        writer.fail_after_publishes = 0
        # one file per process segment of a run, always in Parquet. The contract table experiment_runs gets one row per
        # run from the finalize step (jobs/finalize_run.py), which merges the segments of all jobs of the run.
        writer.publish(row, f"{output_root.rstrip('/')}/side/experiment_run_segments", [],
                       f"{run_id}-s{start:%Y%m%dT%H%M%S%f}", "parquet")
        print(f"[{job}] segment row written for {run_id}; source_offsets={offsets}", flush=True)
    if args.mode == "bounded" and json.loads(offsets)["input_rows"] == 0 and not resumed:
        raise SystemExit(f"[{job}] bounded run {run_id} processed 0 input rows: nothing was written")
    return run_id, spark
