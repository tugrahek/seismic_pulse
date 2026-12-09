"""Phase 2b probe of three Spark behaviours the UC1 job depends on.

  1. transformWithStateInPandas with timeMode "None" and no watermark hands every row to the processor, however old.
     (--time-mode eventtime runs the same input with a watermark, to see what happens to old rows then.)
  2. In foreachBatch, persist() + several actions do not run the state update twice (the state counter stays gapless).
  3. The nullable columns that come out of the operator can be written with the non-null contract Avro schema.

--time-mode writer checks sinks.TableWriter on HDFS scratch instead: a batch published again is kept, other rows under the
same name are refused and leave the file as it was.

Input: topic p2.probe.<name> (one partition), messages {"type": "probe", "event_ms": t}, one per micro-batch.

  spark-submit phase2_probe.py --topic p2.probe.events --time-mode none
"""
import argparse
import json
import time

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.streaming import StatefulProcessor, StatefulProcessorHandle

from seismic import config as cfgmod
from seismic import sinks
from seismic.session import build_spark

MESSAGE = T.StructType([T.StructField("type", T.StringType()), T.StructField("event_ms", T.LongType())])
OUTPUT = T.StructType([T.StructField("event_ms", T.LongType()), T.StructField("rows_seen", T.LongType())])
STATE = T.StructType([T.StructField("rows_seen", T.LongType())])


class Counter(StatefulProcessor):
    def init(self, handle: StatefulProcessorHandle) -> None:
        self.state = handle.getValueState("n", STATE)

    def handleInputRows(self, key, rows, timerValues):
        seen = self.state.get()[0] if self.state.exists() else 0
        out = []
        for pdf in rows:
            for event_ms in pdf["event_ms"]:
                seen += 1
                out.append((int(event_ms), seen))
        self.state.update((seen,))
        return iter([pd.DataFrame(out, columns=["event_ms", "rows_seen"])])

    def close(self) -> None:
        pass


def writer_check(spark):
    root = f"/spike/phase2/probe/writer-{int(time.time())}"
    writer = sinks.TableWriter(spark, f"{root}/out", f"{root}/staging", "probe")
    table = f"{root}/out/rows"
    frame = lambda values, wall: spark.createDataFrame([(v, wall, "v1") for v in values], "v long, emitted_wall_ms long, rule_version string")
    result = {"root": root}
    result["first"] = writer.publish(frame([1, 2, 3], 10), table, ["rule_version"], "probe-b0", "parquet")
    result["same_rows_other_wall_clock"] = writer.publish(frame([3, 2, 1], 99), table, ["rule_version"], "probe-b0", "parquet")
    try:
        writer.publish(frame([1, 2, 4], 10), table, ["rule_version"], "probe-b0", "parquet")
        result["other_rows"] = "NOT refused"
    except RuntimeError as e:
        result["other_rows"] = str(e)[str(e).index(" exists") + 1:]
    kept = spark.read.parquet(table).collect()
    result["table_after"] = sorted((r.v, r.emitted_wall_ms) for r in kept)
    try:
        writer.refuse_if_published([table])
        result["fresh_run_with_published_files"] = "NOT refused"
    except RuntimeError as e:
        result["fresh_run_with_published_files"] = "refused"
    print("PROBE " + json.dumps(result), flush=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--topic", default="p2.probe.events")
    ap.add_argument("--time-mode", choices=["none", "eventtime", "writer"], required=True)
    ap.add_argument("--config", default="/work/conf/rules.v1.json")
    args = ap.parse_args()
    if not args.topic.startswith("p2.probe."):
        raise SystemExit("probe topics are named p2.probe.*")
    cfg = cfgmod.load(args.config)
    spark = build_spark("phase2-probe", {
        "spark.sql.streaming.stateStore.providerClass":
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
        "spark.sql.shuffle.partitions": "2"})
    if args.time_mode == "writer":
        writer_check(spark)
        spark.stop()
        return
    stamp = f"{args.time_mode}-{int(time.time())}"
    root = f"/spike/phase2/probe/{stamp}"
    events = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", cfg.kafka["bootstrap"])
              .option("subscribe", args.topic).option("startingOffsets", "earliest")
              .option("maxOffsetsPerTrigger", 1).load()
              .select(F.col("partition").alias("k"), F.from_json(F.col("value").cast("string"), MESSAGE).alias("m"))
              .select("k", F.col("m.event_ms").alias("event_ms"))
              .withColumn("event_time", F.timestamp_millis("event_ms")))
    if args.time_mode == "eventtime":
        events = events.withWatermark("event_time", "10 seconds")
    out = events.groupBy("k").transformWithStateInPandas(
        statefulProcessor=Counter(), outputStructType=OUTPUT, outputMode="Append",
        timeMode="None" if args.time_mode == "none" else "EventTime")
    seen = []

    def handle(df, batch_id):
        df.persist()
        try:
            first = df.count()
            rows = [(r.event_ms, r.rows_seen) for r in df.collect()]
            assert first == len(rows) == df.count()
            seen.extend(rows)
            if rows:
                with open("/contract/avro/triggers_avro.avsc", encoding="utf-8") as f:
                    schema = f.read()
                (df.select(F.lit("probe").alias("run_id"), F.lit("t").alias("trigger_id"), F.lit("s").alias("seed_id"),
                           F.lit("TRIGGER_ON").alias("kind"), F.col("event_ms").alias("trigger_event_ms"),
                           F.col("rows_seen").cast("double").alias("peak_ratio"),
                           F.col("event_ms").alias("emitted_wall_ms"))
                 .coalesce(1).write.format("avro").option("avroSchema", schema).save(f"{root}/b{batch_id}"))
        finally:
            df.unpersist()

    query = (out.writeStream.foreachBatch(handle).outputMode("append")
             .option("checkpointLocation", f"{root}/checkpoint").trigger(availableNow=True).start())
    query.awaitTermination()
    back = spark.read.format("avro").load(f"{root}/b*").count() if seen else 0
    print("PROBE " + json.dumps({"time_mode": args.time_mode, "seen_event_ms": [e for e, _ in seen],
                                 "state_counter": [n for _, n in seen], "avro_rows_read_back": back,
                                 "root": root}), flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
