"""Writes the single experiment_runs row of a finished run (course section 5, experiment 6).

Every job of a run left a segment row in <output-root>/side/experiment_run_segments when it ended. This merges the rows of
one run id (segments.merge: all values must agree, the offsets of the segments are listed, the run starts with the first
segment and ends with the last) and publishes the result as <output-root>/bounded/experiment_runs/part-<run_id>.parquet.
Run it after the last job of the run. A second call changes nothing: the file exists with the same row and is kept. If the
segments have changed since, the row differs from the file and the job fails instead of replacing it.

  spark-submit finalize_run.py --run-id RUN --output-root /seismic --work-root /spike/phase4
"""
import argparse
import json

from pyspark.sql import functions as F

from seismic import runs, segments
from seismic.session import build_spark
from seismic.sinks import TableWriter


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--output-root", required=True)
    ap.add_argument("--work-root", required=True, help="staging below this directory (outside the tables and /seismic)")
    a = ap.parse_args()
    root = a.output_root.rstrip("/")
    spark = build_spark(f"finalize-{a.run_id}")
    rows = [r.asDict() for r in spark.read.parquet(f"{root}/side/experiment_run_segments")
            .where(F.col("run_id") == a.run_id).collect()]
    row = segments.merge(a.run_id, rows)
    frame = spark.createDataFrame([tuple(row[f.name] for f in runs.EXPERIMENT_RUNS_SCHEMA.fields)],
                                  runs.EXPERIMENT_RUNS_SCHEMA)
    writer = TableWriter(spark, root, f"{a.work_root.rstrip('/')}/staging", a.run_id)
    written = writer.publish(frame, f"{root}/bounded/experiment_runs", [], a.run_id, "parquet")
    print("FINALIZE " + json.dumps({"run_id": a.run_id, "segments": len(rows), "files_written": written,
                                    "file": f"{root}/bounded/experiment_runs/part-{a.run_id}.parquet"}), flush=True)


if __name__ == "__main__":
    main()
