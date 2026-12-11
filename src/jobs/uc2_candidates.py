"""UC2 event candidates: the derived trigger topic of UC1 and the catalog feed -> candidates_avro, plus the side tables
side/candidate_transitions_avro (the history of every candidate, with the event time of each step) and
side/late_triggers. The folder is 'side' because 'aux' is a reserved name on Windows, where the export is scored.

The same query runs live (processing-time trigger, Avro) and bounded (Trigger.AvailableNow, Parquet for the contract
table; the side tables are Avro in both). A bounded run needs a closed trigger topic, i.e. one that ends with
end_of_input.

  spark-submit uc2_candidates.py --mode bounded --triggers-topic p3.<name>.triggers --catalog-topic p3.catalog.feed
"""
import json

from pyspark.sql import functions as F

from seismic import config as cfgmod
from seismic import launch, timecols, uc2
from seismic.uc2_stateful import OUTPUT, STATE_SIZE, Uc2Processor

JOB = "uc2"
AVRO_DIR = "/contract/avro"
STATIONS_CSV = "/assets/data/stations.csv"
CANDIDATES, TRANSITIONS, LATE = "candidates_avro", "side/candidate_transitions_avro", "side/late_triggers"


def build_df(topics: list, params: uc2.Params, stations: dict, partitions: int):
    def build(spark, cfg, run_id):
        raw = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", cfg.kafka["bootstrap"])
            .option("subscribe", ",".join(topics))
            .option("startingOffsets", "earliest")
            .option("maxOffsetsPerTrigger", int(cfg.kafka["max_offsets_per_trigger"]))
            .option("failOnDataLoss", "true")
            .load()
        )
        messages = raw.select(F.lit(0).alias("key"), "topic", "partition", "offset",
                              F.col("value").cast("string").alias("value"))
        return messages.groupBy("key").transformWithStateInPandas(
            statefulProcessor=Uc2Processor(params, stations, partitions), outputStructType=OUTPUT,
            outputMode="Append", timeMode="None")
    return build


def day(column: str):
    return F.date_format(F.timestamp_millis(column), "yyyy-MM-dd").alias("dt")


def split(batch_df, cfg, run_id: str, fmt: str) -> list:
    """The union output of the operator as table rows. A candidate stays in the partition of its first trigger. The
    Parquet candidates (bounded runs) also carry the TIMESTAMP twin of first_trigger_event_ms; the side tables are Avro."""
    rule_version = F.lit(cfg.rule_version).alias("rule_version")
    run = F.lit(run_id).alias("run_id")
    rows = batch_df.where(F.col("record_type") == uc2.CANDIDATE)
    candidates = rows.select(run, "candidate_id", "state", "first_trigger_event_ms", "stations", "catalog_event_id",
                             "catalog_version", rule_version, day("first_trigger_event_ms"))
    transitions = rows.select("candidate_id", "state", "state_event_ms", "catalog_event_id", "catalog_version", run,
                              rule_version, day("first_trigger_event_ms"))
    late = batch_df.where(F.col("record_type") == uc2.LATE_TRIGGER).select(
        run, "seed_id", "trigger_event_ms", "frontier_ms", rule_version, day("trigger_event_ms"))
    schema = None
    if fmt == "avro":
        with open(f"{AVRO_DIR}/{CANDIDATES}.avsc", encoding="utf-8") as f:
            schema = f.read()
    return [(CANDIDATES, timecols.add_twins(CANDIDATES, candidates, fmt), ["rule_version", "dt"], schema),
            (TRANSITIONS, transitions, ["rule_version", "dt"], None),
            (LATE, late, ["rule_version", "dt"], None)]


def log_state(batch_df, batch_id):
    for r in batch_df.where(F.col("record_type") == STATE_SIZE).select("state_bytes", "messages").collect():
        print("STATE " + json.dumps({"batch": batch_id, "messages": r["messages"], "bytes": r["state_bytes"]}), flush=True)


def main():
    def extra(ap):
        ap.add_argument("--triggers-topic", required=True)
        ap.add_argument("--catalog-topic", required=True)
        ap.add_argument("--source-partitions", type=int, default=12,
                        help="partitions of the waveform topic UC1 read: the frontier waits for a clock of each")
        ap.add_argument("--output-root", help="override uc2.output_root")
        ap.add_argument("--work-root", help="checkpoints and staging below this instead of the uc2 roots of the rule file")
        ap.add_argument("--stop-at-offset-sum", type=int, default=0,
                        help="graceful stop once the end offsets of both topics add up to this")
        ap.add_argument("--fail-after-publishes", type=int, default=0,
                        help="TEST ONLY: raise after this many files have been renamed into the tables")
        ap.set_defaults(replay_log="")

    args = launch.parse_args(__doc__, extra=extra)
    topics = [args.triggers_topic, args.catalog_topic]
    if not all(t.startswith("p3.") for t in topics):
        raise SystemExit("phase 3 reads scratch topics (p3.*) only")
    cfg = cfgmod.load(args.config)
    rules = cfg.raw["uc2"]
    params = uc2.Params.from_rules(cfg.raw)
    if not args.max_offsets_per_trigger:
        args.max_offsets_per_trigger = int(rules["max_offsets_per_trigger"])
    conf = {"spark.sql.streaming.stateStore.providerClass":
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
            "spark.sql.shuffle.partitions": "1",  # one key
            "spark.sql.streaming.stateStore.rocksdb.boundedMemoryUsage": "true",
            "spark.sql.streaming.stateStore.rocksdb.maxMemoryUsageMB": "64"}
    work = args.work_root.rstrip("/") if args.work_root else None
    launch.run_table_job(
        JOB, args, build_df(topics, params, uc2.load_stations(STATIONS_CSV), args.source_partitions), split,
        tables=[CANDIDATES, TRANSITIONS, LATE], publish_extra=log_state,
        checkpoint_root=f"{work}/checkpoints" if work else rules["checkpoint_root"],
        output_root=args.output_root or rules["output_root"],
        staging_root=f"{work}/staging" if work else rules["staging_root"],
        spark_conf=conf, reorder_lateness_ms=None)


if __name__ == "__main__":
    main()
