"""Phase 7k, Experiment 3: the one new defaulted prediction field, through the real writer and Spark's Avro codec, on synthetic rows under /spike only.

Writes one file of the course schema (a v1 row, no new column) and one file of the extended schema (a v2 row with calibration) into one table directory with
sinks.TableWriter, reads the table back with the extended schema as reader schema (the old row must take the default) and prints one PROBE line.
  spark-submit p7k_schema_probe.py --root /spike/phase7/p7k-smoke-a"""
import argparse
import json

from pyspark.sql import functions as F

from seismic import sinks, v2
from seismic.session import build_spark

SPEC = {"name": "calibration", "default": "uncalibrated", "value": "stretch"}
COURSE = "/contract/avro/predictions_avro.avsc"


def rows(spark, version, with_field):
    df = spark.createDataFrame([("run", "cand-" + version, {"mean_log_pd": -5.0, "mean_tauc": 0.4}, 3.2, None, False, False, 1000, None, None, 2000, "eew_magnitude", version, "2019-07-06")],
                               "run_id string, entity_id string, features map<string,double>, prediction double, baseline double, alerted boolean, is_warmup boolean, event_ms long, "
                               "third_chunk_arrival_wall_ms long, ready_wall_ms long, emitted_wall_ms long, model_name string, model_version string, dt string")
    return df.withColumn(SPEC["name"], F.lit(SPEC["value"])) if with_field else df


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", required=True)
    a = ap.parse_args()
    if not a.root.startswith("/spike/"):
        raise SystemExit("the probe writes under /spike only")
    spark = build_spark("p7k-schema-probe", {"spark.sql.shuffle.partitions": "1"})
    writer = sinks.TableWriter(spark, f"{a.root}/out", f"{a.root}/staging", "probe")
    table = f"{a.root}/out/predictions_avro"
    with open(COURSE, encoding="utf-8") as f:
        course = f.read()
    parts = ["model_name", "model_version", "dt"]
    writer.publish(rows(spark, "v1", False), table, parts, "old-b0", "avro", course)
    writer.publish(rows(spark, "v2", True), table, parts, "new-b0", "avro", v2.extend_schema(course, SPEC))
    new_schema = v2.extend_schema(course, SPEC)
    back = (spark.read.format("avro").option("avroSchema", new_schema).load(table).select("entity_id", "model_version", "prediction", "calibration").orderBy("entity_id").collect())
    plain = spark.read.format("avro").load(table)       # the files' own schemas: Spark merges nothing, it reads the first file's schema
    print("PROBE " + json.dumps({"rows_with_new_schema": [r.asDict() for r in back], "plain_read_columns": plain.columns,
                                 "files": writer._files(table)}), flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
