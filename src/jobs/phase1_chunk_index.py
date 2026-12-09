"""Phase 1 skeleton: seis.waveform.chunks -> one index row per chunk, as Parquet (bounded) or Avro (live) on HDFS.

Reads the JSON topic, drops heartbeats, keeps no raw samples (only their count), partitions by rule_version and dt.
The same query runs live (processing-time trigger) and bounded (Trigger.AvailableNow). Not a use case: it proves the
engine, the source, the sink, the Hive table and the provenance row end to end.

  spark-submit phase1_chunk_index.py --mode bounded --topic p1.seis.waveform.chunks
"""
from pyspark.sql import functions as F
from pyspark.sql import types as T

from seismic import launch

JOB = "chunk_index"

# Chunks have no "type"; heartbeats are {"type": "heartbeat", "event_ms": t} (reference producer headers).
MESSAGE = T.StructType([
    T.StructField("type", T.StringType()),
    T.StructField("event_ms", T.LongType()),
    T.StructField("seed_id", T.StringType()),
    T.StructField("start_event_ms", T.LongType()),
    T.StructField("sampling_rate", T.DoubleType()),
    T.StructField("samples", T.ArrayType(T.IntegerType())),
])


def build_df(topic: str):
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
        msg = raw.select(
            F.from_json(F.col("value").cast("string"), MESSAGE).alias("m"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.expr("unix_millis(timestamp)").alias("kafka_ts_ms"),
        )
        # No run_id column: the sink path carries it as run_id=<id> (see launch.run_streaming_job).
        return msg.where(F.col("m.type").isNull() & F.col("m.seed_id").isNotNull()).select(
            F.col("m.seed_id").alias("seed_id"),
            F.col("m.start_event_ms").alias("start_event_ms"),
            F.col("m.sampling_rate").alias("sampling_rate"),
            F.size("m.samples").alias("n_samples"),
            "kafka_partition",
            "kafka_offset",
            "kafka_ts_ms",
            F.lit(cfg.rule_version).alias("rule_version"),
            F.date_format(F.timestamp_millis(F.col("m.start_event_ms")), "yyyy-MM-dd").alias("dt"),
        )
    return build


def main():
    args = launch.parse_args(__doc__, extra=lambda ap: ap.add_argument("--topic", default="p1.seis.waveform.chunks"))
    if not args.topic.startswith("p1."):
        raise SystemExit("phase 1 jobs read scratch topics (p1.*) only")
    fmt = lambda mode: "parquet" if mode == "bounded" else "avro"
    table_dir = "chunk_index_runs_pq" if args.mode == "bounded" else "chunk_index_runs_avro"
    launch.run_streaming_job(JOB, args, build_df(args.topic), fmt, table_dir)


if __name__ == "__main__":
    main()
