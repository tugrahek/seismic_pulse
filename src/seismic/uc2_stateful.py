"""Spark operator around the UC2 core (transformWithStateInPandas, one key for the whole stream).

No watermark and no timers (timeMode "None"): the core takes its clocks from the messages. The messages of a micro-batch
are fed topic by topic in offset order; how the two topics interleave does not change a candidate's rows. The state is the
JSON of uc2.Uc2 in one ValueState. Each processed batch also yields one 'state' record with the size of that JSON."""
import json

import pandas as pd
from pyspark.sql import types as T
from pyspark.sql.streaming import StatefulProcessor, StatefulProcessorHandle

from seismic import uc2

STATE_SIZE = "state"

# one output stream for all record types; the table writer splits it by record_type
OUTPUT_FIELDS = (
    ("record_type", T.StringType(), "object"),
    ("candidate_id", T.StringType(), "object"),
    ("state", T.StringType(), "object"),
    ("state_event_ms", T.LongType(), "Int64"),
    ("first_trigger_event_ms", T.LongType(), "Int64"),
    ("stations", T.ArrayType(T.StringType()), "object"),
    ("catalog_event_id", T.StringType(), "object"),
    ("catalog_version", T.IntegerType(), "Int32"),
    ("seed_id", T.StringType(), "object"),
    ("trigger_event_ms", T.LongType(), "Int64"),
    ("frontier_ms", T.LongType(), "Int64"),
    ("state_bytes", T.LongType(), "Int64"),
    ("messages", T.IntegerType(), "Int32"),
)
OUTPUT = T.StructType([T.StructField(name, spark_type) for name, spark_type, _ in OUTPUT_FIELDS])
STATE = T.StructType([T.StructField("blob", T.StringType())])


def to_frame(records: list) -> pd.DataFrame:
    return pd.DataFrame({name: pd.Series([r.get(name) for r in records], dtype=dtype) for name, _, dtype in OUTPUT_FIELDS})


class Uc2Processor(StatefulProcessor):
    def __init__(self, params: uc2.Params, stations: dict, partitions: int):
        self.params = params
        self.stations = stations
        self.partitions = partitions

    def init(self, handle: StatefulProcessorHandle) -> None:
        self.state = handle.getValueState("uc2", STATE)

    def handleInputRows(self, key, rows, timerValues):
        # the batch of one key arrives as several frames in no guaranteed order: restore each topic's log order
        batch = pd.concat(list(rows), ignore_index=True).sort_values(["topic", "partition", "offset"], kind="stable")
        if self.state.exists():
            core = uc2.Uc2.load(self.state.get()[0], self.params, self.stations, self.partitions)
        else:
            core = uc2.Uc2(self.params, self.stations, self.partitions)
        out = []
        for value in batch["value"]:
            out += core.feed(json.loads(value))
        blob = core.dump()
        self.state.update((blob,))
        out.append({"record_type": STATE_SIZE, "state_bytes": len(blob), "messages": len(batch)})
        return iter([to_frame(out)])

    def close(self) -> None:
        pass
