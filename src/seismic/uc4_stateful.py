"""Spark operator that runs the UC2 core and the UC4 join in one query (transformWithStateInPandas, one key for the whole stream).

The UC2 core is used exactly as seismic.uc2_stateful uses it: every message of the trigger topic and of the catalog topic goes
to it, in log order, and its records are written as before. The UC4 join sees, in the same order,
  - every TRIGGER_ON message (before UC2 gets it, so the trigger is known when the candidate it creates arrives),
  - every "trigger_features" message of UC1 (UC2 does not get these: its feed() refuses unknown message types),
  - every PRELIMINARY candidate record that UC2 returns, and after the records of a message, UC2's frontier when it moved.
The state is two JSON blobs, one per core, in two ValueStates. No watermark, no timers (timeMode "None"). Each processed batch
also yields one 'state' record with the sizes of both blobs.

UC4 records leave as record types 'prediction', 'uc4_features' and 'unscored'; the table writer splits them. The features of a
record travel as one JSON text (features_json), which the writer turns into the map column of predictions_avro."""
import json
import time

import pandas as pd
from pyspark.sql import types as T
from pyspark.sql.streaming import StatefulProcessor, StatefulProcessorHandle

from seismic import uc2, uc4, uc4_groups
from seismic.uc2_stateful import OUTPUT_FIELDS as UC2_FIELDS, STATE_SIZE

OUTPUT_FIELDS = tuple(f for f in UC2_FIELDS if f[0] not in ("state_bytes", "messages")) + (
    ("entity_id", T.StringType(), "object"),
    ("event_ms", T.LongType(), "Int64"),
    ("prediction", T.DoubleType(), "float64"),
    ("alerted", T.BooleanType(), "boolean"),
    ("third_chunk_arrival_wall_ms", T.LongType(), "Int64"),
    ("ready_wall_ms", T.LongType(), "Int64"),
    ("emitted_wall_ms", T.LongType(), "Int64"),
    ("model_name", T.StringType(), "object"),
    ("model_version", T.StringType(), "object"),
    ("reason", T.StringType(), "object"),
    ("consistent", T.BooleanType(), "boolean"),
    ("member_trigger_event_ms", T.ArrayType(T.LongType()), "object"),
    ("features_json", T.StringType(), "object"),
    ("state_bytes", T.LongType(), "Int64"),
    ("state_bytes_uc4", T.LongType(), "Int64"),
    ("messages", T.IntegerType(), "Int32"),
)
OUTPUT = T.StructType([T.StructField(name, spark_type) for name, spark_type, _ in OUTPUT_FIELDS])
STATE = T.StructType([T.StructField("blob", T.StringType())])


def to_frame(records: list) -> pd.DataFrame:
    return pd.DataFrame({name: pd.Series([r.get(name) for r in records], dtype=dtype) for name, _, dtype in OUTPUT_FIELDS})


def flatten(r: dict) -> dict:
    """A UC4 record as a row of the operator's output."""
    r = dict(r)
    if "features" in r:
        r["features_json"] = json.dumps(r.pop("features"), sort_keys=True)
    if "trigger_event_ms" in r and isinstance(r["trigger_event_ms"], list):
        r["member_trigger_event_ms"] = r.pop("trigger_event_ms")
    return r


class Uc4Processor(StatefulProcessor):
    def __init__(self, params: uc2.Params, stations: dict, partitions: int, uc4_params: uc4.Params, model: dict = None):
        self.params = params
        self.stations = stations
        self.partitions = partitions
        self.uc4_params = uc4_params
        self.model = model

    def init(self, handle: StatefulProcessorHandle) -> None:
        self.state2 = handle.getValueState("uc2", STATE)
        self.state4 = handle.getValueState("uc4", STATE)

    def handleInputRows(self, key, rows, timerValues):
        # the batch of one key arrives as several frames in no guaranteed order: restore each topic's log order
        batch = pd.concat(list(rows), ignore_index=True).sort_values(["topic", "partition", "offset"], kind="stable")
        if self.state2.exists():
            core2 = uc4_groups.GroupTracingUc2.load(self.state2.get()[0], self.params, self.stations, self.partitions)
        else:
            core2 = uc4_groups.GroupTracingUc2(self.params, self.stations, self.partitions)
        if self.state4.exists():
            core4 = uc4.Uc4.load(self.state4.get()[0], self.uc4_params, self.stations, self.model)
        else:
            core4 = uc4.Uc4(self.uc4_params, self.stations, self.model)
        out = []
        for value in batch["value"]:
            out += [flatten(r) for r in uc4.step(core2, core4, json.loads(value), int(time.time() * 1000))]
        blob2, blob4 = core2.dump(), core4.dump()
        self.state2.update((blob2,))
        self.state4.update((blob4,))
        out.append({"record_type": STATE_SIZE, "state_bytes": len(blob2), "state_bytes_uc4": len(blob4), "messages": len(batch)})
        return iter([to_frame(out)])

    def close(self) -> None:
        pass
