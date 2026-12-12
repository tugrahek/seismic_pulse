"""UC3 training: Spark MLlib LogisticRegression on the training rows written by uc3_training_set.py (batch job, nothing under /seismic).

Reads the features and the labels of one training-set run, keeps the last version of every label, joins the two, takes the rows of the
training years (2001-2017; the validation year 2018 and the test year 2019 are not used for the fit), applies the transforms and the
scaling of seismic.uc3_model, and fits one model per regularization strength of REG_GRID with standardization off, so that the
coefficients belong to the scaled features and go straight into the model JSON. It writes no table: one line on stdout,

  P5C_RESULT {json}   row counts, scaling (mean, std), the candidate models (coefficients, intercept, iterations, objective), and
                      the probabilities Spark gives to a sample of validation rows (the host compares them with mlplatform.score)

The choice among the candidates, the metrics and the model file are made on the host (scripts/p5c_evaluate.py) from the 2018 rows
only; the 2019 rows are not read here except for the row counts.

  spark-submit uc3_train.py --features /spike/phase5c/<run>/bounded/uc3_train_features --labels .../uc3_train_labels --run-id p5c-fit-lit-c1"""
import argparse
import json
import time
from datetime import datetime, timezone

from pyspark import StorageLevel
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from seismic import uc3, uc3_model
from seismic.session import build_spark

MS = lambda text: int(datetime.fromisoformat(text + "T00:00:00+00:00").timestamp() * 1000)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--features", required=True)
    ap.add_argument("--labels", required=True)
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--sample-modulus", type=int, default=500, help="every n-th validation row (by hash) goes to the probability sample")
    args = ap.parse_args()
    if args.features.startswith("/seismic") or args.labels.startswith("/seismic"):
        raise SystemExit("training reads /spike only")
    spark = build_spark(f"uc3-train-{args.run_id}", {"spark.sql.shuffle.partitions": "16"})
    t_start = time.time()
    split = uc3_model.SPLIT
    bounds = {k: (MS(v[0]), MS(v[1])) for k, v in split.items()}
    keys = ["entity_id", "event_ms"]

    features = spark.read.parquet(args.features).drop("ym")
    labels = (spark.read.parquet(args.labels).groupBy(*keys)
              .agg(F.max_by("label", "label_version").alias("label"), F.max("label_version").alias("label_version")))
    joined = features.join(labels, keys, "left")
    inside = lambda name: (F.col("event_ms") >= bounds[name][0]) & (F.col("event_ms") < bounds[name][1])
    counts = joined.agg(*[F.sum(inside(k).cast("long")).alias(f"{k}_rows") for k in split],
                        *[F.sum((inside(k) & (F.col("label") == 1)).cast("long")).alias(f"{k}_positives") for k in split],
                        *[F.sum((inside(k) & F.col("label").isNull()).cast("long")).alias(f"{k}_unlabelled") for k in split],
                        F.sum((F.col("label_version") > 1).cast("long")).alias("rows_with_revised_label")).first().asDict()
    print("COUNTS " + json.dumps(counts), flush=True)

    def z(df):
        """The transformed (not yet scaled) feature columns z_<name> and the label as a double."""
        cols = [(F.log1p(F.col(f"f_{n}")) if uc3_model.TRANSFORMS[n] == "log1p" else F.col(f"f_{n}")).alias(f"z_{n}") for n in uc3.FEATURES]
        return df.select(*keys, *cols, F.col("label").cast("double").alias("label"))

    train = z(joined.where(inside("train") & F.col("label").isNotNull()))
    stats = train.agg(*[F.avg(f"z_{n}").alias(f"m_{n}") for n in uc3.FEATURES],
                      *[F.stddev_pop(f"z_{n}").alias(f"s_{n}") for n in uc3.FEATURES]).first()
    mean = [float(stats[f"m_{n}"]) for n in uc3.FEATURES]
    std = [float(stats[f"s_{n}"]) for n in uc3.FEATURES]
    if any(not s > 0 for s in std):
        raise SystemExit(f"a feature has no variance in the training rows: std {std}")
    assembler = VectorAssembler(inputCols=[f"s_{n}" for n in uc3.FEATURES], outputCol="features")

    def scaled(df):
        cols = [((F.col(f"z_{n}") - F.lit(mean[i])) / F.lit(std[i])).alias(f"s_{n}") for i, n in enumerate(uc3.FEATURES)]
        return assembler.transform(df.select(*keys, "label", *cols)).select(*keys, "features", "label")

    fit_set = scaled(train).persist(StorageLevel.MEMORY_AND_DISK)
    print(f"FIT_SET rows={fit_set.count()} prepared in {time.time() - t_start:.0f} s", flush=True)

    sample = z(joined.where(inside("validation") & F.col("label").isNotNull()
                            & (F.abs(F.xxhash64(*keys)) % args.sample_modulus == 0)))
    raw_sample = joined.where(inside("validation") & F.col("label").isNotNull() & (F.abs(F.xxhash64(*keys)) % args.sample_modulus == 0))
    sample_scaled = scaled(sample)

    candidates, sample_probabilities = [], []
    for reg in uc3_model.REG_GRID:
        t0 = time.time()
        est = uc3_model.ESTIMATOR
        lr = LogisticRegression(featuresCol="features", labelCol="label", regParam=reg, elasticNetParam=est["elasticNetParam"],
                                family=est["family"], fitIntercept=est["fitIntercept"], standardization=est["standardization"],
                                maxIter=est["maxIter"], tol=est["tol"])
        model = lr.fit(fit_set)
        summary = model.summary
        candidates.append({"regParam": reg, "coefficients": [float(c) for c in model.coefficients], "intercept": float(model.intercept),
                           "iterations": int(summary.totalIterations), "final_objective": float(summary.objectiveHistory[-1]),
                           "fit_seconds": round(time.time() - t0, 1)})
        print(f"FIT regParam={reg} iterations={summary.totalIterations} {time.time() - t0:.0f} s", flush=True)
        p = (model.transform(sample_scaled).select(*keys, vector_to_array("probability")[1].alias("p")).orderBy(*keys).collect())
        sample_probabilities.append([float(r["p"]) for r in p])
    raw_rows = raw_sample.select(*keys, *[f"f_{n}" for n in uc3.FEATURES], "baseline", "label").orderBy(*keys).collect()
    result = {"run_id": args.run_id, "spark_version": spark.version, "features_dir": args.features, "labels_dir": args.labels,
              "counts": counts, "scaling": {"mean": mean, "std": std}, "candidates": candidates,
              "validation_sample": {"keys": [[r["entity_id"], r["event_ms"]] for r in raw_rows],
                                    "features": [{n: r[f"f_{n}"] for n in uc3.FEATURES} for r in raw_rows],
                                    "spark_probability": sample_probabilities},
              "seconds": round(time.time() - t_start, 1), "created_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}
    print("P5C_RESULT " + json.dumps(result), flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
