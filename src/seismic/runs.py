"""Run provenance: run ids and the experiment_runs row (course contract table, one row per run)."""
import ast
import json
import os
from datetime import datetime, timezone

from pyspark.sql import types as T

EXPERIMENT_RUNS_SCHEMA = T.StructType([
    T.StructField("run_id", T.StringType(), False),
    T.StructField("track", T.StringType()),
    T.StructField("run_kind", T.StringType()),
    T.StructField("assets_version", T.StringType()),
    T.StructField("code_commit", T.StringType()),
    T.StructField("rule_version", T.StringType()),
    T.StructField("feature_version", T.StringType()),
    T.StructField("model_versions", T.StringType()),
    T.StructField("source_offsets", T.StringType()),
    T.StructField("replay_speed", T.StringType()),
    T.StructField("replay_offset_ms", T.LongType()),
    T.StructField("reorder_lateness_ms", T.LongType()),
    T.StructField("start_time", T.TimestampType()),
    T.StructField("end_time", T.TimestampType()),
])


def utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def new_run_id(job: str, mode: str, prefix: str = "p1") -> str:
    return f"{prefix}-{job}-{mode}-{utcnow():%Y%m%dT%H%M%S}"


def read_replay_info(log_path: str, producer: str = "waveform") -> dict:
    """Replay offset and speed that the reference producer logged at its start (course README: replay_log.jsonl)."""
    info = {"replay_offset_ms": None, "replay_speed": None}
    if not log_path or not os.path.exists(log_path):
        return info
    with open(log_path, encoding="utf-8") as f:
        for line in f:
            rec = json.loads(line)
            if rec.get("producer") == producer and "replay_offset_ms" in rec:
                info = {"replay_offset_ms": int(rec["replay_offset_ms"]), "replay_speed": str(rec.get("speed"))}
    return info


def _offsets(value):
    """Progress reports offsets as strings (JSON or Python dict text, "None" before the first batch)."""
    if value is None or value == "None":
        return None
    if isinstance(value, str):
        for parse in (json.loads, ast.literal_eval):
            try:
                return parse(value)
            except (ValueError, SyntaxError):
                pass
    return value


def source_offsets(query) -> str:
    """First start offsets and last end offsets of a streaming query, as a JSON string. A query that began at the
    start of the topic (no start offsets in its first batch) reports start 'earliest'."""
    start, end, rows, first = None, None, 0, True
    for p in query.recentProgress:
        if not p.get("sources"):
            continue
        s = p["sources"][0]
        if first:  # only the very first batch decides: a missing start offset there means 'from the beginning'
            start, first = _offsets(s.get("startOffset")), False
        if _offsets(s.get("endOffset")) is not None:
            end = _offsets(s.get("endOffset"))
        rows += int(p.get("numInputRows", 0))
    return json.dumps({"start": start if start is not None else "earliest", "end": end, "input_rows": rows}, sort_keys=True)


def experiment_run_frame(spark, cfg, *, run_id, run_kind, code_commit, offsets, replay, start_time, end_time,
                         reorder_lateness_ms=None, feature_version="none", model_versions="none"):
    row = (run_id, cfg.track, run_kind, cfg.assets_version, code_commit, cfg.rule_version, feature_version, model_versions, offsets,
           replay.get("replay_speed"), replay.get("replay_offset_ms"), reorder_lateness_ms, start_time, end_time)
    return spark.createDataFrame([row], EXPERIMENT_RUNS_SCHEMA)


def write_experiment_run(spark, cfg, **fields):
    df = experiment_run_frame(spark, cfg, **fields)
    df.coalesce(1).write.mode("append").parquet(f"{cfg.output_root}/bounded/experiment_runs")
