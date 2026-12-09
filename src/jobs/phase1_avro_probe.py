"""Phase 1 probe: Spark writes Avro rows with the course contract schemas (candidates_avro, predictions_avro) to HDFS,
so a Hive table can read them back. Covers array, map and nullable-union columns and Hive partition folders.

  spark-submit phase1_avro_probe.py
Rows are fixed and documented here; scripts/check-avro-probe.ps1 compares what Hive returns with them.
Avro codec: deflate (set in seismic.session): the course scorer reads Avro with fastavro, which cannot read Spark's default
snappy files without an extra library.
"""
import argparse

from pyspark.sql import types as T

from seismic import config as cfgmod
from seismic.session import build_spark

AVRO_DIR = "/contract/avro"
DEFAULT_RUN_ID = "p1-avro-probe"
DEFAULT_DT = "2019-07-06"

CANDIDATES = T.StructType([
    T.StructField("run_id", T.StringType(), False),
    T.StructField("candidate_id", T.StringType(), False),
    T.StructField("state", T.StringType(), False),
    T.StructField("first_trigger_event_ms", T.LongType(), False),
    T.StructField("stations", T.ArrayType(T.StringType(), False), False),
    T.StructField("catalog_event_id", T.StringType()),
    T.StructField("catalog_version", T.IntegerType()),
    T.StructField("rule_version", T.StringType(), False),
    T.StructField("dt", T.StringType(), False),
])
def candidate_rows(run_id, dt):
    return [
        (run_id, "c-0001", "MATCHED", 1562383193040, ["CI.CLC..HHZ", "CI.TOW2..HHZ", "CI.SRT..HHZ", "CI.JRC2..HHZ"],
         "38457511", 2, "v1", dt),
        (run_id, "c-0002", "PRELIMINARY", 1562383200000, ["CI.SLA..HHZ"], None, None, "v1", dt),
    ]

PREDICTIONS = T.StructType([
    T.StructField("run_id", T.StringType(), False),
    T.StructField("entity_id", T.StringType(), False),
    T.StructField("features", T.MapType(T.StringType(), T.DoubleType(), False), False),
    T.StructField("prediction", T.DoubleType(), False),
    T.StructField("baseline", T.DoubleType()),
    T.StructField("alerted", T.BooleanType()),
    T.StructField("is_warmup", T.BooleanType(), False),
    T.StructField("event_ms", T.LongType(), False),
    T.StructField("third_chunk_arrival_wall_ms", T.LongType()),
    T.StructField("ready_wall_ms", T.LongType()),
    T.StructField("emitted_wall_ms", T.LongType(), False),
    T.StructField("model_name", T.StringType(), False),
    T.StructField("model_version", T.StringType(), False),
    T.StructField("dt", T.StringType(), False),
])
def prediction_rows(run_id, dt):
    return [
        (run_id, "c-0001", {"log10_pd": -3.25, "tau_c": 1.5, "mean_log_dist": 1.75}, 6.8, None, True, False,
         1562383193040, 1700000000100, 1700000000200, 1700000000300, "eew_magnitude", "v1", dt),
        (run_id, "35.5_-118.0", {"n_1d": 3.0}, 0.125, 0.0625, None, False,
         1562382000000, None, None, 1700000000400, "forecast_m3_7d", "v1", dt),
    ]


def write_avro(spark, rows, schema, table, partitions, root):
    with open(f"{AVRO_DIR}/{table}.avsc", encoding="utf-8") as f:
        avro_schema = f.read()
    df = spark.createDataFrame(rows, schema)
    (df.coalesce(1).write.format("avro").option("avroSchema", avro_schema).mode("append")
       .partitionBy(*partitions).save(f"{root}/{table}"))
    print(f"[avro_probe] wrote {df.count()} rows to {root}/{table} partitioned by {partitions}", flush=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--config", default="/work/conf/rules.v1.json")
    ap.add_argument("--run-id", default=DEFAULT_RUN_ID)
    ap.add_argument("--dt", default=DEFAULT_DT, help="partition value; use a new one to add rows without touching earlier ones")
    args = ap.parse_args()
    cfg = cfgmod.load(args.config)
    spark = build_spark("avro-probe")
    root = f"{cfg.output_root}/live/avro_probe"
    write_avro(spark, candidate_rows(args.run_id, args.dt), CANDIDATES, "candidates_avro", ["rule_version", "dt"], root)
    write_avro(spark, prediction_rows(args.run_id, args.dt), PREDICTIONS, "predictions_avro", ["model_name", "model_version", "dt"], root)
    spark.stop()


if __name__ == "__main__":
    main()
