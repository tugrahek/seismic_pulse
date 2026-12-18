"""UC1 station triggers: seis.waveform.chunks -> triggers_avro, station_health_avro and the late-chunk side output.

The same query runs live (processing-time trigger, Avro) and bounded (Trigger.AvailableNow, Parquet).

  spark-submit uc1_triggers.py --mode bounded --topic p2.hour.waveform.chunks

With --triggers-topic p3.<name> each micro-batch is also published for UC2, after its table files: the triggers, then
one progress record per input partition with that partition's event-time clock (at-least-once, in partition 0). Without
the option nothing is published and the job is the Phase 2 job.

With --uc4-features (needs a p6.* triggers topic) UC1 also computes the UC4 P-wave features at every TRIGGER_ON (seismic.uc4) and
publishes them to the same topic as "trigger_features" messages, after the triggers of their batch and before the progress records;
the tables are the same rows as without the flag.

  spark-submit uc1_triggers.py --mode live --topic p3.<name> --triggers-topic p6.<name>.triggers --uc4-features"""
import argparse
import json

from pyspark.sql import functions as F
from pyspark.sql import types as T

from seismic import config as cfgmod
from seismic import launch, mlplatform, timecols, uc1, uc4
from seismic.uc1_stateful import OUTPUT, PROGRESS, Uc1Processor

JOB = "uc1"
# Phase 7d: UC1 keeps its state in 4 shuffle partitions (the 12 Kafka partitions are its keys), not the 12 of conf/rules.v1.json, which stays as it
# is; --shuffle-partitions 12 restores the old layout. A resumed run keeps the number of its checkpoint.
STATE_PARTITIONS = 4
# The source consumers' fetch.max.wait.ms. Kafka's default of 500 ms is paid by every task of the read stage when the topic holds no more
# data than the batch (real speed): 2.8 s of a batch in 7d, 0.1 s at 10 ms. --kafka-fetch-max-wait-ms 500 restores Kafka's default.
FETCH_MAX_WAIT_MS = 10
# Phase 7g: Spark's ContextCleaner deletes the block and shuffle files of a finished batch (/tmp/spark-local/blockmgr-*, a tmpfs of 512 MiB that counts towards the
# container's 2,048 MiB) only after the driver's garbage collector has dropped the objects that own them. When G1 ran few mixed collections these files piled up
# to the tmpfs limit and a live run died with "No space left on device" (7g, 2019-07-07). Spark's own periodic GC, spark.cleaner.periodicGC.interval, is 30 min
# and so never fires in a session of about 9 minutes; 1 min makes the driver collect garbage, and the cleaner release the files, regularly. It changes no output
# row. --cleaner-periodic-gc-interval 30min restores Spark's default.
CLEANER_PERIODIC_GC = "1min"
AVRO_DIR = "/contract/avro"
STATIONS_CSV = "/assets/data/stations.csv"
TABLES = ["triggers_avro", "station_health_avro", "late_chunks"]

MESSAGE = T.StructType([
    T.StructField("type", T.StringType()),
    T.StructField("event_ms", T.LongType()),
    T.StructField("seed_id", T.StringType()),
    T.StructField("start_event_ms", T.LongType()),
    T.StructField("sampling_rate", T.DoubleType()),
    T.StructField("samples", T.ArrayType(T.IntegerType())),
])


def build_df(topic: str, params: uc1.Params, sensitivity: dict, progress: bool = False, features: uc4.FeatureParams = None,
             kafka_options: dict = None):
    def build(spark, cfg, run_id):
        raw = (
            spark.readStream.format("kafka")
            .options(**(kafka_options or {}))  # the source options of the job: the fetch wait (FETCH_MAX_WAIT_MS unless a switch sets another)
            .option("kafka.bootstrap.servers", cfg.kafka["bootstrap"])
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .option("maxOffsetsPerTrigger", int(cfg.kafka["max_offsets_per_trigger"]))
            .option("failOnDataLoss", "true")
            .load()
        )
        events = raw.select(
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.from_json(F.col("value").cast("string"), MESSAGE).alias("m"),
        ).select(
            "kafka_partition", "kafka_offset",
            F.coalesce(F.col("m.type") == "heartbeat", F.lit(False)).alias("is_heartbeat"),
            F.col("m.event_ms").alias("event_ms"), F.col("m.seed_id").alias("seed_id"),
            F.col("m.start_event_ms").alias("start_event_ms"), F.col("m.sampling_rate").alias("sampling_rate"),
            F.col("m.samples").alias("samples"),
        )
        return events.groupBy("kafka_partition").transformWithStateInPandas(
            statefulProcessor=Uc1Processor(params, sensitivity, progress, features), outputStructType=OUTPUT,
            outputMode="Append", timeMode="None")
    return build


def day(column: str):
    return F.date_format(F.timestamp_millis(column), "yyyy-MM-dd").alias("dt")


def split(batch_df, cfg, run_id: str, fmt: str) -> list:
    """The union output of the operator as the table rows of the output contract (plus the late side output). Parquet
    tables (bounded runs) also carry the TIMESTAMP twins of their _ms columns."""
    rule_version = F.lit(cfg.rule_version).alias("rule_version")
    run = F.lit(run_id).alias("run_id")
    triggers = batch_df.where(F.col("record_type") == uc1.TRIGGER).select(
        run, F.concat_ws("|", "seed_id", "kind", F.col("trigger_event_ms").cast("string")).alias("trigger_id"),
        "seed_id", "kind", "trigger_event_ms", "peak_ratio", "emitted_wall_ms", rule_version, day("trigger_event_ms"))
    health = batch_df.where(F.col("record_type") == uc1.HEALTH).select(
        run, "seed_id", "minute_event_ms", "chunks", "duplicates", "chunks_too_late", "gap_seconds", "mean_delay_ms",
        day("minute_event_ms"))
    late = batch_df.where(F.col("record_type") == uc1.LATE).select(
        run, "seed_id", "start_event_ms", "n_samples", "kafka_partition", "kafka_offset", "clock_ms", rule_version,
        day("start_event_ms"))

    def schema(table):
        if fmt != "avro":
            return None
        with open(f"{AVRO_DIR}/{table}.avsc", encoding="utf-8") as f:
            return f.read()

    return [("triggers_avro", timecols.add_twins("triggers_avro", triggers, fmt), ["rule_version", "dt"],
             schema("triggers_avro")),
            ("station_health_avro", timecols.add_twins("station_health_avro", health, fmt), ["dt"],
             schema("station_health_avro")),
            ("late_chunks", timecols.add_twins("late_chunks", late, fmt), ["rule_version", "dt"], None)]


def publisher(topic: str, bootstrap: str, lateness_ms: int, features: bool = False):
    """Writes a batch to the derived trigger topic: every trigger (and, with the UC4 hook, every feature record) first, then the
    progress records, so a partition's clock never overtakes its triggers or the features completed up to it in the log."""
    def publish(batch_df, batch_id):
        # built per batch: a column needs the SparkSession, which does not exist yet when the publisher is made
        is_progress = F.col("record_type") == PROGRESS
        trigger = F.struct(F.lit("trigger").alias("type"), "seed_id", "kind", "trigger_event_ms", "peak_ratio",
                           F.col("kafka_partition").alias("partition"), "emitted_wall_ms")
        progress = F.struct(F.lit("progress").alias("type"), F.col("kafka_partition").alias("partition"), "clock_ms",
                            F.lit(lateness_ms).alias("lateness_ms"))
        is_features = F.col("record_type") == uc4.FEATURES
        feature = F.struct(F.lit("trigger_features").alias("type"), "seed_id", "trigger_event_ms", "status", "pd", "tauc",
                           "third_chunk_arrival_wall_ms", "ready_wall_ms", F.col("kafka_partition").alias("partition"),
                           "emitted_wall_ms")
        wanted = is_progress | (F.col("record_type") == uc1.TRIGGER) | (is_features if features else F.lit(False))
        (batch_df.where(wanted)
         .coalesce(1)
         .sortWithinPartitions(is_progress, "kafka_partition", "kafka_offset", is_features, "seed_id", "trigger_event_ms")
         .select(F.when(is_progress, F.to_json(progress)).when(is_features, F.to_json(feature))
                 .otherwise(F.to_json(trigger)).alias("value"),
                 F.lit(0).alias("partition"))
         .write.format("kafka").option("kafka.bootstrap.servers", bootstrap).option("topic", topic).save())
    return publish


def main():
    def extra(ap):
        ap.add_argument("--topic", required=True)
        ap.add_argument("--lateness-ms", type=int, help="override uc1.lateness_ms of the rule file")
        ap.add_argument("--output-root", help="override uc1.output_root (tables go to <root>/live and <root>/bounded)")
        ap.add_argument("--work-root", help="checkpoints and staging below this instead of the uc1 roots of the rule file")
        ap.add_argument("--triggers-topic", help="also publish triggers and partition clocks to this p3.* topic (p6.* with --uc4-features)")
        ap.add_argument("--uc4-features", action="store_true",
                        help="switch the UC4 hook on: P-wave Pd and tau_c at every trigger, published to --triggers-topic (p6.*)")
        ap.add_argument("--uc4-config", default="/work/conf/uc4.v1.json")
        ap.add_argument("--model", action="append", default=[],
                        help="with --uc4-features: the model file of the run (read for its name and version only, for the provenance row)")
        ap.add_argument("--stop-at-offset-sum", type=int, default=0,
                        help="graceful stop once the end offsets of all partitions add up to this (end of a live test)")
        ap.add_argument("--shuffle-partitions", type=int,
                        help=f"state partitions (default {STATE_PARTITIONS}; the rule file's 12 is the old layout); fixed by a run's first checkpoint, so a new value needs a new run")
        ap.add_argument("--changelog-checkpointing", action=argparse.BooleanOptionalAction, default=True,
                        help="RocksDB changelog checkpointing (default on): a batch commit uploads the changes, not a snapshot of the state; "
                             "--no-changelog-checkpointing restores the snapshot commit")
        ap.add_argument("--kafka-fetch-max-wait-ms", type=int,
                        default=FETCH_MAX_WAIT_MS,
                        help=f"the source consumers' fetch.max.wait.ms (default {FETCH_MAX_WAIT_MS}; --kafka-fetch-max-wait-ms 500 is Kafka's own default)")
        ap.add_argument("--cleaner-periodic-gc-interval", default=CLEANER_PERIODIC_GC,
                        help=f"spark.cleaner.periodicGC.interval (default {CLEANER_PERIODIC_GC}, so that the block files of finished batches are released regularly; "
                             "--cleaner-periodic-gc-interval 30min restores Spark's default)")
        ap.add_argument("--fail-after-publishes", type=int, default=0,
                        help="TEST ONLY: raise after this many files have been renamed into the tables")
        ap.set_defaults(replay_log="")

    args = launch.parse_args(__doc__, extra=extra)
    if not args.topic.startswith(("p2.", "p3.", "p6.")):
        raise SystemExit("only scratch topics (p2.*, p3.*, p6.*) are read")
    allowed = ("p6.",) if args.uc4_features else ("p3.", "p6.")
    if args.triggers_topic is not None and not args.triggers_topic.startswith(allowed):
        raise SystemExit(f"triggers are published to scratch topics ({', '.join(a + '*' for a in allowed)}) only")
    if args.uc4_features and args.triggers_topic is None:
        raise SystemExit("--uc4-features publishes the features to --triggers-topic: give one")
    if args.model and not args.uc4_features:
        raise SystemExit("--model is only read with --uc4-features")
    cfg = cfgmod.load(args.config)
    rules = cfg.raw["uc1"]
    params = uc1.Params.from_rules(cfg.raw, args.lateness_ms)
    if not args.max_offsets_per_trigger:
        args.max_offsets_per_trigger = int(rules["max_offsets_per_trigger"])
    conf = {"spark.sql.streaming.stateStore.providerClass":
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
            "spark.sql.shuffle.partitions": str(args.shuffle_partitions or STATE_PARTITIONS),  # fixed by the first checkpoint
            "spark.sql.streaming.stateStore.rocksdb.boundedMemoryUsage": "true",
            "spark.sql.streaming.stateStore.rocksdb.maxMemoryUsageMB": "128",
            "spark.cleaner.periodicGC.interval": args.cleaner_periodic_gc_interval}
    if args.changelog_checkpointing:
        conf["spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled"] = "true"
    features, versions = None, None
    if args.uc4_features:
        raw4 = cfgmod.load(args.uc4_config).raw
        features = uc4.Params.from_config(raw4, int(cfg.raw["uc2"]["window_ms"])).feature_params
        models = [mlplatform.validate(json.load(open(path, encoding="utf-8"))) for path in args.model]
        versions = {"feature_version": raw4["feature_version"],
                    "model_versions": ",".join(f"{m['model_name']}:{m['model_version']}" for m in models) or "none"}
    publish = (publisher(args.triggers_topic, cfg.kafka["bootstrap"], params.lateness_ms, features is not None)
               if args.triggers_topic else None)
    work = args.work_root.rstrip("/") if args.work_root else None
    launch.run_table_job(
        JOB, args, build_df(args.topic, params, uc1.load_sensitivities(STATIONS_CSV), publish is not None, features,
                            {"kafka.fetch.max.wait.ms": str(args.kafka_fetch_max_wait_ms)} if args.kafka_fetch_max_wait_ms is not None else None), split,
        tables=TABLES, publish_extra=publish,
        checkpoint_root=f"{work}/checkpoints" if work else rules["checkpoint_root"],
        output_root=args.output_root or rules["output_root"],
        staging_root=f"{work}/staging" if work else rules["staging_root"], spark_conf=conf, reorder_lateness_ms=params.lateness_ms,
        versions=versions)


if __name__ == "__main__":
    main()
