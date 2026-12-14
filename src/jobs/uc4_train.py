"""UC4 training (Phase 6c): Spark MLlib ordinary least squares on the training rows written by replay/uc4_training_rows.py. A batch job,
nothing under /seismic.

Reads rows.jsonl (one line per candidate, the course features computed by the UC1+UC2+UC4 core; the label is the catalog magnitude of the
event the picks confirm), keeps the usable rows, fits the course reference model

    M = a + b * mean_log_pd + c * mean_tauc + d * mean_log_dist

on the rows of the training years (the split column: 2010-2017) with LinearRegression (regParam 0, no elastic net, normal equations, the
features as they are, no scaling) and applies it to the training rows and to the validation rows (2018). No other model is fitted and
nothing is chosen on 2018. Rows are sorted by candidate id into one partition so that the sums run in the same order in every run.
It writes under --output-root (HDFS, /spike only):

  uc4_rows    every row of rows.jsonl as a table
  train_pred, valid_pred    the usable rows of each split with the prediction of Spark

and prints one line on stdout,

  P6C_RESULT {json}   counts, coefficients, intercept, Spark's training summary and the predictions of the validation and training rows
                      (the host compares them with mlplatform.score and with a NumPy closed form, scripts/p6c_evaluate.py)

  spark-submit uc4_train.py --rows file:///out/p6c/rows-a/rows.jsonl --run-id p6c-fit-a1 --output-root /spike/phase6/p6c-a/fit-1"""
import argparse
import json
import time
from datetime import datetime, timezone

from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.sql import functions as F
from pyspark.sql import types as T

from seismic import uc4
from seismic.session import build_spark

SCHEMA = T.StructType([
    T.StructField("candidate_id", T.StringType()), T.StructField("cluster", T.IntegerType()),
    T.StructField("first_trigger_event_ms", T.LongType()), T.StructField("state_event_ms", T.LongType()),
    T.StructField("stations", T.ArrayType(T.StringType())), T.StructField("trigger_event_ms", T.ArrayType(T.LongType())),
    T.StructField("consistent", T.BooleanType()),
    *[T.StructField(n, T.DoubleType()) for n in ("mean_log_pd", "mean_tauc", "mean_log_dist", "pd_1", "pd_2", "pd_3", "tauc_1", "tauc_2", "tauc_3")],
    T.StructField("event_id", T.StringType()), T.StructField("magnitude", T.DoubleType()), T.StructField("origin_ms", T.LongType()),
    T.StructField("year", T.IntegerType()), T.StructField("split", T.StringType()), T.StructField("exclusion", T.StringType()),
    T.StructField("usable", T.BooleanType()),
])


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--rows", required=True, help="rows.jsonl of uc4_training_rows.py (file:///out/... in the engine container)")
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--output-root", required=True, help="a new directory under /spike")
    a = ap.parse_args()
    if not a.output_root.startswith("/spike/"):
        raise SystemExit("training writes under /spike only")
    spark = build_spark(f"uc4-train-{a.run_id}", {"spark.sql.shuffle.partitions": "1"})
    started = time.time()
    features = list(uc4.FEATURE_NAMES)
    rows = spark.read.schema(SCHEMA).json(a.rows)
    rows.orderBy("candidate_id").coalesce(1).write.parquet(f"{a.output_root}/uc4_rows")
    counts = {r["k"]: r["n"] for r in rows.groupBy(F.concat_ws("/", F.col("split"), F.col("usable").cast("string")).alias("k"))
              .agg(F.count("*").alias("n")).collect()}
    print("COUNTS " + json.dumps(counts, sort_keys=True), flush=True)

    def split(name):
        return rows.where(F.col("usable") & (F.col("split") == name)).orderBy("candidate_id").coalesce(1)

    assembler = VectorAssembler(inputCols=features, outputCol="features")
    train, valid = assembler.transform(split("train")), assembler.transform(split("valid"))
    # standardization only scales the penalty; with regParam 0 it changes nothing but the conditioning, so it stays off and the
    # coefficients belong to the features as the model file uses them
    lr = LinearRegression(featuresCol="features", labelCol="magnitude", predictionCol="prediction", regParam=0.0, elasticNetParam=0.0,
                          standardization=False, fitIntercept=True, solver="normal")
    model = lr.fit(train)
    summary = model.summary
    keep = ["candidate_id", "event_id", "year", "magnitude", *features, "prediction"]
    outputs = {}
    for name, df in (("train", train), ("valid", valid)):
        pred = model.transform(df).select(*keep).orderBy("candidate_id")
        pred.coalesce(1).write.parquet(f"{a.output_root}/{name}_pred")
        outputs[name] = [r.asDict() for r in pred.collect()]
    result = {
        "run_id": a.run_id, "spark_version": spark.version, "rows": a.rows, "output_root": a.output_root, "counts": counts,
        "features": features, "coefficients": [float(c) for c in model.coefficients], "intercept": float(model.intercept),
        "solver": lr.getSolver(), "regParam": lr.getRegParam(), "elasticNetParam": lr.getElasticNetParam(), "standardization": lr.getStandardization(),
        "training_summary": {"numInstances": int(summary.numInstances), "totalIterations": int(summary.totalIterations),
                             "rootMeanSquaredError": float(summary.rootMeanSquaredError), "meanAbsoluteError": float(summary.meanAbsoluteError),
                             "r2": float(summary.r2), "explainedVariance": float(summary.explainedVariance),
                             "coefficientStandardErrors": [float(x) for x in summary.coefficientStandardErrors],
                             "pValues": [float(x) for x in summary.pValues]},
        "predictions": outputs,
        "seconds": round(time.time() - started, 1), "created_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    print("P6C_RESULT " + json.dumps(result), flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
