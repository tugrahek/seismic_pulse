"""UC1 station triggers: seis.waveform.chunks -> triggers_avro, station_health_avro and the late-chunk side output.

The same query runs live (processing-time trigger, Avro) and bounded (Trigger.AvailableNow, Parquet).

  spark-submit uc1_triggers.py --mode bounded --topic p2.hour.waveform.chunks
"""
from pyspark.sql import functions as F
from pyspark.sql import types as T

from seismic import config as cfgmod
from seismic import launch, uc1
from seismic.uc1_stateful import OUTPUT, Uc1Processor

JOB = "uc1"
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


def build_df(topic: str, params: uc1.Params, sensitivity: dict):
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
            statefulProcessor=Uc1Processor(params, sensitivity), outputStructType=OUTPUT,
            outputMode="Append", timeMode="None")
    return build


def day(column: str):
    return F.date_format(F.timestamp_millis(column), "yyyy-MM-dd").alias("dt")


def split(batch_df, cfg, run_id: str, fmt: str) -> list:
    """The union output of the operator as the table rows of the output contract (plus the late side output)."""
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

    return [("triggers_avro", triggers, ["rule_version", "dt"], schema("triggers_avro")),
            ("station_health_avro", health, ["dt"], schema("station_health_avro")),
            ("late_chunks", late, ["rule_version", "dt"], None)]


def main():
    def extra(ap):
        ap.add_argument("--topic", required=True)
        ap.add_argument("--lateness-ms", type=int, help="override uc1.lateness_ms of the rule file")
        ap.add_argument("--output-root", help="override uc1.output_root (tables go to <root>/live and <root>/bounded)")
        ap.add_argument("--stop-at-offset-sum", type=int, default=0,
                        help="graceful stop once the end offsets of all partitions add up to this (end of a live test)")
        ap.add_argument("--fail-after-publishes", type=int, default=0,
                        help="TEST ONLY: raise after this many files have been renamed into the tables")
        ap.set_defaults(replay_log="")

    args = launch.parse_args(__doc__, extra=extra)
    if not args.topic.startswith("p2."):
        raise SystemExit("phase 2 reads scratch topics (p2.*) only")
    cfg = cfgmod.load(args.config)
    rules = cfg.raw["uc1"]
    params = uc1.Params.from_rules(cfg.raw, args.lateness_ms)
    if not args.max_offsets_per_trigger:
        args.max_offsets_per_trigger = int(rules["max_offsets_per_trigger"])
    conf = {"spark.sql.streaming.stateStore.providerClass":
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
            "spark.sql.shuffle.partitions": str(rules["shuffle_partitions"]),  # fixed by the first checkpoint
            "spark.sql.streaming.stateStore.rocksdb.boundedMemoryUsage": "true",
            "spark.sql.streaming.stateStore.rocksdb.maxMemoryUsageMB": "128"}
    launch.run_table_job(
        JOB, args, build_df(args.topic, params, uc1.load_sensitivities(STATIONS_CSV)), split, tables=TABLES,
        checkpoint_root=rules["checkpoint_root"], output_root=args.output_root or rules["output_root"],
        staging_root=rules["staging_root"], spark_conf=conf, reorder_lateness_ms=params.lateness_ms)


if __name__ == "__main__":
    main()
