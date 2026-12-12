"""Spark operator around the UC3 core (transformWithStateInPandas, one key for the whole stream).

Like uc2_stateful: no watermark, no timers (timeMode "None"); the core takes its time from the messages (publications and slot
ticks), the messages of a micro-batch are fed in offset order, and the state is the JSON of uc3.Uc3 in one ValueState. One output
stream carries every record type; the table writer splits it (jobs/uc3_forecast.py). The features of a profile or forecast row travel
as the eight columns f_<name> (a map column does not survive the pandas conversion) and become the map in the table writer."""
import json

import pandas as pd
from pyspark.sql import types as T
from pyspark.sql.streaming import StatefulProcessor, StatefulProcessorHandle

from seismic import uc3

STATE_SIZE = "state"
CHUNK = 20_000                                  # records per output frame
FEATURE_COLUMNS = tuple(f"f_{name}" for name in uc3.FEATURES)

OUTPUT_FIELDS = (
    ("record_type", T.StringType(), "object"),
    ("entity_id", T.StringType(), "object"),
    ("event_ms", T.LongType(), "Int64"),
    ("is_warmup", T.BooleanType(), "boolean"),
    ("model_name", T.StringType(), "object"),
    ("model_version", T.StringType(), "object"),
    ("prediction", T.DoubleType(), "float64"),
    ("baseline", T.DoubleType(), "float64"),
    ("label", T.IntegerType(), "Int32"),
    ("label_version", T.IntegerType(), "Int32"),
    ("decided_ms", T.LongType(), "Int64"),
    ("squared_error", T.DoubleType(), "float64"),
    ("baseline_squared_error", T.DoubleType(), "float64"),
    *((column, T.DoubleType(), "float64") for column in FEATURE_COLUMNS),
    ("state_bytes", T.LongType(), "Int64"),
    ("messages", T.IntegerType(), "Int32"),
)
OUTPUT = T.StructType([T.StructField(name, spark_type) for name, spark_type, _ in OUTPUT_FIELDS])
STATE = T.StructType([T.StructField("blob", T.StringType())])


def flatten(record: dict) -> dict:
    """A core record with its feature dict spread over the f_* columns."""
    flat = dict(record)
    for name, value in (flat.pop("features", None) or {}).items():
        flat[f"f_{name}"] = value
    return flat


def to_frame(records: list) -> pd.DataFrame:
    flat = [flatten(r) for r in records]
    return pd.DataFrame({name: pd.Series([r.get(name) for r in flat], dtype=dtype) for name, _, dtype in OUTPUT_FIELDS})


class Uc3Processor(StatefulProcessor):
    def __init__(self, params: uc3.Params, profiles: bool):
        self.params = params
        self.profiles = profiles      # keep the profile records (bounded runs write region_profiles_pq from them)

    def init(self, handle: StatefulProcessorHandle) -> None:
        self.state = handle.getValueState("uc3", STATE)

    def handleInputRows(self, key, rows, timerValues):
        batch = pd.concat(list(rows), ignore_index=True).sort_values(["partition", "offset"], kind="stable")
        core = uc3.Uc3.load(self.state.get()[0], self.params) if self.state.exists() else uc3.Uc3(self.params)
        out = []
        for value in batch["value"]:
            out += core.feed(json.loads(value))
            if len(out) >= CHUNK:
                yield to_frame(self._keep(out))        # a stretch of quiet feed can issue thousands of slots in one micro-batch
                out = []
        blob = core.dump()
        self.state.update((blob,))
        out.append({"record_type": STATE_SIZE, "state_bytes": len(blob), "messages": len(batch)})
        yield to_frame(self._keep(out))

    def _keep(self, records: list) -> list:
        return records if self.profiles else [r for r in records if r["record_type"] != "profile"]

    def close(self) -> None:
        pass
