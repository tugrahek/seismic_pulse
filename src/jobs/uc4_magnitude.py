"""UC2 candidates and UC4 early magnitude in one query: the derived trigger topic of UC1 (triggers, partition clocks and the UC4
feature records) and the catalog feed -> candidates_avro, side/candidate_transitions_avro, side/late_triggers (exactly the rows
of jobs/uc2_candidates.py, whose split() this job calls) and, per PRELIMINARY candidate, one row of predictions_avro (model_name
eew_magnitude, entity_id = candidate_id), plus the side tables side/uc4_features (the features of every candidate whose three
windows are valid: the training row and the audit of a prediction) and side/uc4_unscored (a candidate without a prediction, with
the reason).

The same query runs live (processing-time trigger, Avro) and bounded (Trigger.AvailableNow, Parquet for the contract tables; the
side tables are Avro in both). A bounded run needs a closed trigger topic, i.e. one that ends with end_of_input. Without --model
there are no predictions, only the features.

  spark-submit uc4_magnitude.py --mode bounded --triggers-topic p6.<name>.triggers --catalog-topic p3.catalog.feed \
      --model /work/conf/models/eew_magnitude.p6b-placeholder.json
"""
import json

from pyspark.sql import functions as F
from pyspark.sql import types as T

import uc2_candidates  # the UC2 job next to this file: its table split is reused, not copied
from seismic import config as cfgmod
from seismic import launch, mlplatform, timecols, uc2, uc4, v2
from seismic.uc4_stateful import OUTPUT, STATE_SIZE, Uc4Processor

JOB = "uc4"
AVRO_DIR = "/contract/avro"
STATIONS_CSV = "/assets/data/stations.csv"
PREDICTIONS, FEATURES, UNSCORED = "predictions_avro", "side/uc4_features", "side/uc4_unscored"
PREDICTION_FIELD = None   # Experiment 3: the extra defaulted field of a v2 model (seismic.v2); None for every model that declares none


def build_df(topics: list, params: uc2.Params, stations: dict, partitions: int, uc4_params: uc4.Params, model: dict):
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
            statefulProcessor=Uc4Processor(params, stations, partitions, uc4_params, model), outputStructType=OUTPUT,
            outputMode="Append", timeMode="None")
    return build


def split(batch_df, cfg, run_id: str, fmt: str) -> list:
    """The UC2 tables as jobs/uc2_candidates.py writes them, and the UC4 tables. Predictions: one row per candidate, partitioned
    by model_name, model_version and the day of the candidate's first trigger; baseline is null, is_warmup false."""
    tables = uc2_candidates.split(batch_df, cfg, run_id, fmt)
    run = F.lit(run_id).alias("run_id")
    day = uc2_candidates.day("event_ms")
    features = F.from_json(F.col("features_json"), T.MapType(T.StringType(), T.DoubleType())).alias("features")
    predictions = batch_df.where(F.col("record_type") == uc4.PREDICTION).select(
        run, "entity_id", features, "prediction", F.lit(None).cast("double").alias("baseline"), "alerted",
        F.lit(False).alias("is_warmup"), "event_ms", "third_chunk_arrival_wall_ms", "ready_wall_ms", "emitted_wall_ms",
        "model_name", "model_version", day)
    if PREDICTION_FIELD:      # a v2 model only: one more column, and its field in the Avro schema below
        predictions = predictions.withColumn(PREDICTION_FIELD["name"], F.lit(PREDICTION_FIELD["value"]))
    schema = None
    if fmt == "avro":
        with open(f"{AVRO_DIR}/{PREDICTIONS}.avsc", encoding="utf-8") as f:
            schema = v2.extend_schema(f.read(), PREDICTION_FIELD)
    audit = batch_df.where(F.col("record_type") == uc4.TRAINING_ROW).select(
        run, "candidate_id", "first_trigger_event_ms", "state_event_ms", "stations", "member_trigger_event_ms", "consistent",
        "features_json", uc2_candidates.day("first_trigger_event_ms"))
    unscored = batch_df.where(F.col("record_type") == uc4.UNSCORED).select(
        run, "candidate_id", "first_trigger_event_ms", "reason", uc2_candidates.day("first_trigger_event_ms"))
    return tables + [(PREDICTIONS, timecols.add_twins(PREDICTIONS, predictions, fmt), ["model_name", "model_version", "dt"], schema),
                     (FEATURES, audit, ["dt"], None), (UNSCORED, unscored, ["dt"], None)]


def log_state(batch_df, batch_id):
    for r in batch_df.where(F.col("record_type") == STATE_SIZE).select("state_bytes", "state_bytes_uc4", "messages").collect():
        print("STATE " + json.dumps({"batch": batch_id, "messages": r["messages"], "bytes": r["state_bytes"],
                                     "bytes_uc4": r["state_bytes_uc4"]}), flush=True)


def main():
    def extra(ap):
        ap.add_argument("--triggers-topic", required=True, help="the derived trigger topic of UC1 run with --uc4-features (p6.*)")
        ap.add_argument("--catalog-topic", required=True)
        ap.add_argument("--uc4-config", default="/work/conf/uc4.v1.json")
        ap.add_argument("--model", help="model JSON of eew_magnitude; none = features only, no predictions")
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
    if not args.triggers_topic.startswith("p6.") or not args.catalog_topic.startswith(("p3.", "p6.")):
        raise SystemExit("phase 6 reads the scratch trigger topic p6.* and a scratch catalog topic (p3.* or p6.*) only")
    cfg = cfgmod.load(args.config)
    rules = cfg.raw["uc2"]
    params = uc2.Params.from_rules(cfg.raw)
    raw4 = cfgmod.load(args.uc4_config).raw
    uc4_params = uc4.Params.from_config(raw4, params.window_ms)
    model = None
    if args.model:
        with open(args.model, encoding="utf-8") as f:
            model = mlplatform.validate(json.load(f))
        if model["model_name"] != uc4_params.model_name:
            raise SystemExit(f"the model is named {model['model_name']}, UC4 writes {uc4_params.model_name}")
        global PREDICTION_FIELD
        PREDICTION_FIELD = v2.prediction_field(model)
    if not args.max_offsets_per_trigger:
        args.max_offsets_per_trigger = int(rules["max_offsets_per_trigger"])
    conf = {"spark.sql.streaming.stateStore.providerClass":
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
            "spark.sql.shuffle.partitions": "1",  # one key
            "spark.sql.streaming.stateStore.rocksdb.boundedMemoryUsage": "true",
            "spark.sql.streaming.stateStore.rocksdb.maxMemoryUsageMB": "64"}
    work = args.work_root.rstrip("/") if args.work_root else None
    versions = {"feature_version": raw4["feature_version"],
                "model_versions": f"{model['model_name']}:{model['model_version']}" if model else "none"}
    launch.run_table_job(
        JOB, args, build_df(topics, params, uc2.load_stations(STATIONS_CSV), args.source_partitions, uc4_params, model), split,
        tables=[uc2_candidates.CANDIDATES, uc2_candidates.TRANSITIONS, uc2_candidates.LATE, PREDICTIONS, FEATURES, UNSCORED],
        publish_extra=log_state,
        checkpoint_root=f"{work}/checkpoints" if work else rules["checkpoint_root"],
        output_root=args.output_root or rules["output_root"],
        staging_root=f"{work}/staging" if work else rules["staging_root"],
        spark_conf=conf, reorder_lateness_ms=None, versions=versions)


if __name__ == "__main__":
    main()
