"""UC3 regional profiles and 7-day forecasts: the catalog feed (one scratch topic p5.*) -> predictions_avro, region_profiles_pq
(bounded runs), and the side tables side/uc3_labels and side/uc3_evaluation (the delayed-label join).

The same query runs live (processing-time trigger, Avro) and bounded (Trigger.AvailableNow, Parquet for the contract tables; the side
tables are Avro in both). The features, forecasts and labels all come from the pure core seismic.uc3; this file only reads the topic,
carries the core's state and writes the tables. The topic must hold the feed from 2000-01-01 (the long-term rates count from its first
message). A window of conf/uc3.<rule_version>.json says which slots are forecast and which are warm-up.

  spark-submit uc3_forecast.py --mode bounded --topic p5.<name> --window live14 --model /work/conf/models/<model>.json --config /work/conf/uc3.v1.json
"""
import json

from pyspark.sql import functions as F

from seismic import config as cfgmod
from seismic import launch, mlplatform, timecols, uc3
from seismic.uc3_stateful import FEATURE_COLUMNS, STATE_SIZE, Uc3Processor, OUTPUT

JOB = "uc3"
AVRO_DIR = "/contract/avro"
PREDICTIONS, PROFILES = "predictions_avro", "region_profiles_pq"
LABELS, EVALUATION = "side/uc3_labels", "side/uc3_evaluation"
INTS = ("n_1d", "n_7d", "n_30d", "n_m3_30d")


def build_df(topic: str, params: uc3.Params, profiles: bool):
    def build(spark, cfg, run_id):
        raw = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", cfg.kafka["bootstrap"])
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .option("maxOffsetsPerTrigger", int(cfg.kafka["max_offsets_per_trigger"]))
            .option("failOnDataLoss", "true")
            .load()
        )
        messages = raw.select(F.lit(0).alias("key"), "partition", "offset", F.col("value").cast("string").alias("value"))
        return messages.groupBy("key").transformWithStateInPandas(
            statefulProcessor=Uc3Processor(params, profiles), outputStructType=OUTPUT, outputMode="Append", timeMode="None")
    return build


def day(column: str = "event_ms"):
    return F.date_format(F.timestamp_millis(column), "yyyy-MM-dd").alias("dt")


def split(batch_df, cfg, run_id: str, fmt: str) -> list:
    """The union output as table rows. Forecasts: one predictions_avro row per (model version, cell, slot), partitioned by model_name,
    model_version and the day of the slot. Bounded runs also write the profile (the features of every cell and slot) as
    region_profiles_pq and carry the TIMESTAMP twins of the Parquet predictions."""
    run = F.lit(run_id).alias("run_id")
    rule_version = F.lit(cfg.rule_version).alias("rule_version")
    features = F.create_map(*[x for name in uc3.FEATURES for x in (F.lit(name), F.col(f"f_{name}"))]).alias("features")
    forecasts = batch_df.where(F.col("record_type") == "forecast")
    predictions = forecasts.select(
        run, "entity_id", features, "prediction", "baseline", F.lit(None).cast("boolean").alias("alerted"), "is_warmup", "event_ms",
        F.lit(None).cast("long").alias("third_chunk_arrival_wall_ms"), F.lit(None).cast("long").alias("ready_wall_ms"),
        F.unix_millis(F.current_timestamp()).alias("emitted_wall_ms"), "model_name", "model_version", day())
    schema = None
    if fmt == "avro":
        with open(f"{AVRO_DIR}/{PREDICTIONS}.avsc", encoding="utf-8") as f:
            schema = f.read()
    tables = [(PREDICTIONS, timecols.add_twins(PREDICTIONS, predictions, fmt), ["model_name", "model_version", "dt"], schema)]
    if fmt == "parquet":
        profile = batch_df.where(F.col("record_type") == "profile")
        tables.append((PROFILES, profile.select(
            run, F.col("entity_id").alias("region_cell"), F.timestamp_millis("event_ms").alias("slot_start"),
            *[F.col(f"f_{n}").cast("int").alias(n) for n in INTS],
            *[F.col(f"f_{n}").alias(n) for n in uc3.FEATURES if n not in INTS], rule_version, day()), ["rule_version", "dt"], None))
    labels = batch_df.where(F.col("record_type") == "label").select(
        run, "entity_id", "event_ms", "label", "label_version", "decided_ms", "is_warmup", day())
    evaluation = batch_df.where(F.col("record_type") == "evaluation").select(
        run, "model_name", "model_version", "entity_id", "event_ms", "prediction", "baseline", "label", "label_version",
        "decided_ms", "is_warmup", "squared_error", "baseline_squared_error", day())
    return tables + [(LABELS, labels, ["dt"], None), (EVALUATION, evaluation, ["dt"], None)]


def log_state(batch_df, batch_id):
    for r in batch_df.where(F.col("record_type") == STATE_SIZE).select("state_bytes", "messages").collect():
        print("STATE " + json.dumps({"batch": batch_id, "messages": r["messages"], "bytes": r["state_bytes"]}), flush=True)


def main():
    def extra(ap):
        ap.add_argument("--topic", required=True, help="the catalog feed, a scratch topic p5.*")
        ap.add_argument("--window", required=True, help="a window of the config file (emit_from, warmup_until, emit_until)")
        ap.add_argument("--model", action="append", default=[], help="model JSON (repeatable); none = features and labels only")
        ap.add_argument("--output-root", help="override output_root of the config file")
        ap.add_argument("--work-root", help="checkpoints and staging below this instead of the roots of the config file")
        ap.add_argument("--stop-at-offset-sum", type=int, default=0, help="graceful stop once the end offset of the topic reaches this")
        ap.add_argument("--fail-after-publishes", type=int, default=0,
                        help="TEST ONLY: raise after this many files have been renamed into the tables")
        ap.set_defaults(replay_log="", config="/work/conf/uc3.v1.json")

    args = launch.parse_args(__doc__, extra=extra)
    if not args.topic.startswith("p5."):
        raise SystemExit("phase 5 reads scratch topics (p5.*) only")
    with open(args.config, encoding="utf-8") as f:
        raw = json.load(f)
    cfg = cfgmod.load(args.config)
    models = []
    for path in args.model:
        with open(path, encoding="utf-8") as f:
            models.append(mlplatform.validate(json.load(f)))
    params = uc3.Params.from_config(raw, args.window, tuple(models))
    profiles = args.mode == "bounded"
    conf = {"spark.sql.streaming.stateStore.providerClass":
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
            "spark.sql.shuffle.partitions": "1",  # one key
            "spark.sql.streaming.stateStore.rocksdb.boundedMemoryUsage": "true",
            "spark.sql.streaming.stateStore.rocksdb.maxMemoryUsageMB": "64"}
    work = args.work_root.rstrip("/") if args.work_root else None
    tables = [PREDICTIONS] + ([PROFILES] if profiles else []) + [LABELS, EVALUATION]
    versions = {"feature_version": params.feature_version,
                "model_versions": ",".join(f"{m['model_name']}:{m['model_version']}" for m in models) or "none"}
    launch.run_table_job(
        JOB, args, build_df(args.topic, params, profiles), split, tables=tables, publish_extra=log_state,
        checkpoint_root=f"{work}/checkpoints" if work else cfg.checkpoint_root,
        output_root=args.output_root or cfg.output_root, staging_root=f"{work}/staging" if work else f"{cfg.output_root}/staging",
        spark_conf=conf, reorder_lateness_ms=None, versions=versions)


if __name__ == "__main__":
    main()
