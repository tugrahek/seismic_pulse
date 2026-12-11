"""List-only report on the sink folders of Phase 1 jobs: for every run_id=<id> folder under --sink-root, what the commit log
of the folder says about its data files (sink_cleanup.reconcile_sink without deletion). Nothing is written or deleted. A
folder whose log is missing, unreadable or does not fit the directory is reported as refused, not repaired.

  spark-submit sink_report.py --sink-root /spike/phase1/live/chunk_index_runs_avro --checkpoint-root /spike/phase1/checkpoints/chunk_index
"""
import argparse
import json

from seismic.session import build_spark
from seismic.sink_cleanup import reconcile_sink


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--sink-root", required=True)
    ap.add_argument("--checkpoint-root", required=True)
    a = ap.parse_args()
    spark = build_spark("sink-report")
    path = spark._jvm.org.apache.hadoop.fs.Path(a.sink_root)
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    folders = sorted(s.getPath().getName() for s in fs.listStatus(path) if s.getPath().getName().startswith("run_id="))
    for folder in folders:
        run = folder.split("=", 1)[1]
        record = {"folder": f"{a.sink_root.rstrip('/')}/{folder}", "checkpoint": f"{a.checkpoint_root.rstrip('/')}/{run}"}
        try:
            record.update(reconcile_sink(spark, record["folder"], record["checkpoint"], delete=False))
        except RuntimeError as refusal:
            record["refused"] = str(refusal)
        print("SINK_REPORT " + json.dumps(record), flush=True)
    print("SINK_REPORT_DONE " + json.dumps({"folders": len(folders)}), flush=True)


if __name__ == "__main__":
    main()
