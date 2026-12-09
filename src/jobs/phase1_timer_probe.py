"""Phase 1b stateful probe: per-key state and an event-time timer that fires on a quiet key.

API choice: transformWithStateInPandas (Spark 4.0 arbitrary stateful operator v2, Python). It offers keyed ValueState,
event-time timers (registerTimer/deleteTimer/listTimers, handleExpiredTimer) and a RocksDB state store. The older
applyInPandasWithState also has an event-time timeout but only one timeout per key and one state value, and v2 replaces it.

Probe: key = Kafka partition. Eight of the twelve partitions of the dev replay carry only heartbeats (keys are chunk
channels; heartbeats go to every partition). For each key the processor counts chunks and heartbeats and keeps one timer at
(last chunk event time, or the first event time seen if there is none) + quiet_seconds. When the watermark passes that
time the timer fires and the key emits one row. A key that keeps receiving chunks keeps moving its timer and never fires.

  spark-submit phase1_timer_probe.py --mode bounded --topic p1.seis.waveform.chunks --max-offsets-per-trigger 6000
"""
import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.streaming import StatefulProcessor, StatefulProcessorHandle

from seismic import launch

JOB = "timer_probe"

MESSAGE = T.StructType([
    T.StructField("type", T.StringType()),
    T.StructField("event_ms", T.LongType()),
    T.StructField("seed_id", T.StringType()),
    T.StructField("start_event_ms", T.LongType()),
])

STATE = T.StructType([
    T.StructField("first_seen_ms", T.LongType()),
    T.StructField("last_chunk_ms", T.LongType()),   # -1 until a chunk has been seen
    T.StructField("n_chunks", T.LongType()),
    T.StructField("n_heartbeats", T.LongType()),
    T.StructField("deadline_ms", T.LongType()),
])

OUTPUT = T.StructType([
    T.StructField("kafka_partition", T.LongType()),
    T.StructField("expiry_ms", T.LongType()),        # event time the timer was set for
    T.StructField("watermark_ms", T.LongType()),     # watermark the operator saw when the timer fired
    T.StructField("first_seen_ms", T.LongType()),
    T.StructField("last_chunk_ms", T.LongType()),
    T.StructField("n_chunks", T.LongType()),
    T.StructField("n_heartbeats", T.LongType()),
])


class QuietKeyProbe(StatefulProcessor):
    def __init__(self, quiet_ms: int):
        self.quiet_ms = quiet_ms

    def init(self, handle: StatefulProcessorHandle) -> None:
        self.handle = handle
        self.state = handle.getValueState("probe", STATE)

    def handleInputRows(self, key, rows, timerValues):
        known = self.state.exists()
        first, last_chunk, n_chunks, n_hb, deadline = self.state.get() if known else (-1, -1, 0, 0, -1)
        old_last_chunk = last_chunk
        for pdf in rows:
            is_chunk = pdf["kind"] == "chunk"
            n_chunks += int(is_chunk.sum())
            n_hb += int((~is_chunk).sum())
            lo = int(pdf["event_ms"].min())
            first = lo if first < 0 else min(first, lo)
            if is_chunk.any():
                last_chunk = max(last_chunk, int(pdf.loc[is_chunk, "event_ms"].max()))
        if not known or last_chunk != old_last_chunk:
            # first sight of the key, or a chunk moved the quiet deadline: one timer per key
            for t in list(self.handle.listTimers()):
                self.handle.deleteTimer(t)
            deadline = (last_chunk if last_chunk >= 0 else first) + self.quiet_ms
            self.handle.registerTimer(deadline)
        self.state.update((first, last_chunk, n_chunks, n_hb, deadline))
        return iter([])

    def handleExpiredTimer(self, key, timerValues, expiredTimerInfo):
        first, last_chunk, n_chunks, n_hb, deadline = self.state.get()
        yield pd.DataFrame([{
            "kafka_partition": int(key[0]),
            "expiry_ms": int(expiredTimerInfo.getExpiryTimeInMs()),
            "watermark_ms": int(timerValues.getCurrentWatermarkInMs()),
            "first_seen_ms": int(first), "last_chunk_ms": int(last_chunk),
            "n_chunks": int(n_chunks), "n_heartbeats": int(n_hb)}])

    def close(self) -> None:
        pass


def build_df(topic: str, quiet_seconds: int, watermark_delay: str):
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
        m = raw.select(F.from_json(F.col("value").cast("string"), MESSAGE).alias("m"),
                       F.col("partition").alias("kafka_partition"))
        events = (
            m.where((F.col("m.type") == "heartbeat") | F.col("m.seed_id").isNotNull())
            .select("kafka_partition",
                    F.when(F.col("m.type") == "heartbeat", "heartbeat").otherwise("chunk").alias("kind"),
                    F.coalesce(F.col("m.event_ms"), F.col("m.start_event_ms")).alias("event_ms"))
            .withColumn("event_time", F.timestamp_millis("event_ms"))
            .withWatermark("event_time", watermark_delay)
        )
        out = events.groupBy("kafka_partition").transformWithStateInPandas(
            statefulProcessor=QuietKeyProbe(quiet_seconds * 1000), outputStructType=OUTPUT,
            outputMode="Append", timeMode="EventTime")
        return out.select("*", F.lit(cfg.rule_version).alias("rule_version"),
                          F.date_format(F.timestamp_millis("expiry_ms"), "yyyy-MM-dd").alias("dt"))
    return build


def main():
    def extra(ap):
        ap.add_argument("--topic", default="p1.seis.waveform.chunks")
        ap.add_argument("--quiet-seconds", type=int, default=1200, help="event-time seconds without a chunk before a key is quiet")
        ap.add_argument("--watermark-delay", default="10 seconds")
    args = launch.parse_args(__doc__, extra=extra)
    if not args.topic.startswith("p1."):
        raise SystemExit("phase 1 jobs read scratch topics (p1.*) only")
    conf = {"spark.sql.streaming.stateStore.providerClass":
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"}
    launch.run_streaming_job(JOB, args, build_df(args.topic, args.quiet_seconds, args.watermark_delay),
                             lambda mode: "parquet", "timer_probe_runs", spark_conf=conf)


if __name__ == "__main__":
    main()
