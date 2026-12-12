"""UC3 training rows: the catalog feed (one scratch topic p5.*) -> the features of every (cell, slot) and the labels, in month
partitions, from the SAME core and the SAME Spark query as the forecast job (uc3_forecast.build_df: no second implementation of a
feature). Bounded runs only; nothing is written under /seismic.

Tables below <output-root>/bounded/ (Parquet, partition ym = month of the slot, one set of files per micro-batch):
  uc3_train_features   entity_id, event_ms, the eight features f_<name>, baseline (long-term base rate)
  uc3_train_labels     entity_id, event_ms, label, label_version, decided_ms (a changed label appears again with label_version + 1)
A run is resumed by passing the same --run-id (checkpoint under <work-root>); files of finished batches stay, so a failed run does
not start over. Run it once per parameter set (--override max_mag_min_magnitude=1.5 --override pseudo_count=0.5 for the 5a values).

  spark-submit uc3_training_set.py --mode bounded --topic p5.<name> --window trainset --run-id p5c-feat-lit-c1 \
      --output-root /spike/phase5c/p5c-feat-lit-c1 --work-root /spike/phase5c/work/p5c-feat-lit-c1"""
import json

from pyspark.sql import functions as F

import uc3_forecast   # the job directory is first on sys.path when spark-submit runs the script
from seismic import config as cfgmod
from seismic import launch, uc3

FEATURES_T, LABELS_T = "uc3_train_features", "uc3_train_labels"


def month():
    return F.date_format(F.timestamp_millis("event_ms"), "yyyy-MM").alias("ym")


def split(batch_df, cfg, run_id: str, fmt: str) -> list:
    profile = batch_df.where(F.col("record_type") == "profile").select(
        "entity_id", "event_ms", *[f"f_{n}" for n in uc3.FEATURES], "baseline", month())
    labels = batch_df.where(F.col("record_type") == "label").select(
        "entity_id", "event_ms", "label", "label_version", "decided_ms", month())
    return [(FEATURES_T, profile, ["ym"], None), (LABELS_T, labels, ["ym"], None)]


def parse_overrides(items: list) -> dict:
    out = {}
    for item in items:
        key, value = item.split("=", 1)
        if key not in ("count_min_magnitude", "max_mag_min_magnitude", "pseudo_count"):
            raise SystemExit(f"--override {key}: only the three feature parameters may be overridden")
        out[key] = float(value)
    return out


def main():
    def extra(ap):
        ap.add_argument("--topic", required=True, help="the catalog feed, a scratch topic p5.*")
        ap.add_argument("--window", required=True, help="a window of the config file")
        ap.add_argument("--override", action="append", default=[], help="feature parameter key=value (repeatable)")
        ap.add_argument("--output-root", required=True)
        ap.add_argument("--work-root", required=True, help="checkpoints and staging below this")
        ap.add_argument("--stop-at-offset-sum", type=int, default=0, help="graceful stop once the end offset reaches this")
        ap.add_argument("--fail-after-publishes", type=int, default=0, help="TEST ONLY: raise after this many renamed files")
        ap.set_defaults(replay_log="", config="/work/conf/uc3.v1.json")

    args = launch.parse_args(__doc__, extra=extra)
    if not args.topic.startswith("p5."):
        raise SystemExit("phase 5 reads scratch topics (p5.*) only")
    if args.mode != "bounded":
        raise SystemExit("the training rows are written by bounded runs")
    if args.output_root.startswith("/seismic") or args.work_root.startswith("/seismic"):
        raise SystemExit("training rows stay out of /seismic")
    with open(args.config, encoding="utf-8") as f:
        raw = json.load(f)
    cfg = cfgmod.load(args.config)
    params = uc3.Params.from_config(raw, args.window, (), overrides=parse_overrides(args.override))
    print("PARAMS " + json.dumps({"count_min_magnitude": params.count_min_magnitude,
                                  "max_mag_min_magnitude": params.max_mag_min_magnitude, "pseudo_count": params.pseudo_count,
                                  "emit_from_ms": params.emit_from_ms, "emit_until_ms": params.emit_until_ms}), flush=True)
    conf = {"spark.sql.streaming.stateStore.providerClass": "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
            "spark.sql.shuffle.partitions": "1",  # one key
            "spark.sql.streaming.stateStore.rocksdb.boundedMemoryUsage": "true",
            "spark.sql.streaming.stateStore.rocksdb.maxMemoryUsageMB": "64"}
    work = args.work_root.rstrip("/")
    versions = {"feature_version": params.feature_version, "model_versions": "none"}
    launch.run_table_job(
        "uc3_trainset", args, uc3_forecast.build_df(args.topic, params, True), split, tables=[FEATURES_T, LABELS_T],
        publish_extra=uc3_forecast.log_state, checkpoint_root=f"{work}/checkpoints", output_root=args.output_root,
        staging_root=f"{work}/staging", spark_conf=conf, reorder_lateness_ms=None, versions=versions)


if __name__ == "__main__":
    main()
