"""UTC TIMESTAMP twins of the epoch-millisecond columns in the bounded Parquet tables (course section 7: epoch ms as BIGINT
in Avro, TIMESTAMP in Parquet). The _ms columns stay BIGINT, because the course scorer compares them as numbers; each
point in time gets a column beside it with the same name ending in _ts (trigger_event_ms -> trigger_event_ts), an ordinary
Spark timestamp (the session runs in UTC, Parquet stores microseconds). Avro tables are not changed. A duration
(mean_delay_ms) is not a point in time and gets no twin."""

# table -> its _ms columns that are points in time
POINTS_IN_TIME = {
    "triggers_avro": ("trigger_event_ms", "emitted_wall_ms"),
    "station_health_avro": ("minute_event_ms",),
    "candidates_avro": ("first_trigger_event_ms",),
    "late_chunks": ("start_event_ms", "clock_ms"),
    "predictions_avro": ("event_ms", "third_chunk_arrival_wall_ms", "ready_wall_ms", "emitted_wall_ms"),   # the two UC4 wall fields (null for UC3)
}
DURATIONS = ("mean_delay_ms",)


def twin(column: str) -> str:
    if not column.endswith("_ms"):
        raise ValueError(f"{column} is not an epoch-millisecond column")
    return column[:-3] + "_ts"


def twins(table: str) -> tuple:
    return tuple(twin(c) for c in POINTS_IN_TIME.get(table, ()))


def add_twins(table: str, df, fmt: str):
    """df with the TIMESTAMP columns of the table when it is written as Parquet, unchanged when it is written as Avro."""
    if fmt != "parquet":
        return df
    from pyspark.sql import functions as F  # not at the top: the rest of this module needs no Spark
    for column in POINTS_IN_TIME.get(table, ()):
        df = df.withColumn(twin(column), F.timestamp_millis(column))
    return df
