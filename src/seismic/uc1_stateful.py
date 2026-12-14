"""Spark operator around the UC1 core (transformWithStateInPandas, key = Kafka partition).

No watermark and no timers (timeMode "None"): event time advances only through the records of the partition, which are
processed in offset order. The state of a partition is the JSON blob of uc1.Uc1Partition in one ValueState.

With progress=True (the triggers are also published to a derived topic) each processed partition adds one 'progress'
record holding its clock after the batch; the table writer does not use it."""
import time

import pandas as pd
from pyspark.sql import types as T
from pyspark.sql.streaming import StatefulProcessor, StatefulProcessorHandle

from seismic import uc1, uc4

PROGRESS = "progress"

# one output stream for all record types; the table writer splits it by record_type
OUTPUT_FIELDS = (
    ("record_type", T.StringType(), "object"),
    ("seed_id", T.StringType(), "object"),
    ("kind", T.StringType(), "object"),
    ("trigger_event_ms", T.LongType(), "Int64"),
    ("peak_ratio", T.DoubleType(), "float64"),
    ("minute_event_ms", T.LongType(), "Int64"),
    ("chunks", T.IntegerType(), "Int32"),
    ("duplicates", T.IntegerType(), "Int32"),
    ("chunks_too_late", T.IntegerType(), "Int32"),
    ("gap_seconds", T.DoubleType(), "float64"),
    ("mean_delay_ms", T.LongType(), "Int64"),
    ("start_event_ms", T.LongType(), "Int64"),
    ("n_samples", T.IntegerType(), "Int32"),
    ("clock_ms", T.LongType(), "Int64"),
    ("kafka_partition", T.IntegerType(), "Int32"),
    ("kafka_offset", T.LongType(), "Int64"),
    ("emitted_wall_ms", T.LongType(), "Int64"),
    # UC4 feature records (record_type "features"); null in every other record, and in every record when the hook is off
    ("status", T.StringType(), "object"),
    ("pd", T.DoubleType(), "float64"),
    ("tauc", T.DoubleType(), "float64"),
    ("third_chunk_arrival_wall_ms", T.LongType(), "Int64"),
    ("ready_wall_ms", T.LongType(), "Int64"),
)
OUTPUT = T.StructType([T.StructField(name, spark_type) for name, spark_type, _ in OUTPUT_FIELDS])
STATE = T.StructType([T.StructField("blob", T.StringType())])


def to_frame(records: list) -> pd.DataFrame:
    return pd.DataFrame({name: pd.Series([r.get(name) for r in records], dtype=dtype) for name, _, dtype in OUTPUT_FIELDS})


class Uc1Processor(StatefulProcessor):
    def __init__(self, params: uc1.Params, sensitivity: dict, progress: bool = False, features: uc4.FeatureParams = None):
        self.params = params
        self.sensitivity = sensitivity
        self.progress = progress
        self.features = features  # None: the UC1 of Phase 2; else the UC4 hook (P-wave Pd and tau_c at every TRIGGER_ON)

    def init(self, handle: StatefulProcessorHandle) -> None:
        self.state = handle.getValueState("uc1_partition", STATE)

    def handleInputRows(self, key, rows, timerValues):
        partition = int(key[0])
        # the batch of one key arrives as several frames in no guaranteed order: restore the log order
        batch = pd.concat(list(rows), ignore_index=True).sort_values("kafka_offset", kind="stable")
        if self.state.exists():
            part = uc1.Uc1Partition.load(self.state.get()[0], self.params, self.sensitivity, self.features)
        else:
            part = uc1.Uc1Partition(self.params, self.sensitivity, self.features)
        out = []
        for r in batch.itertuples(index=False):
            if r.is_heartbeat:
                new = part.heartbeat(int(r.event_ms))
            else:
                if r.seed_id is None:
                    raise ValueError(f"unreadable message at partition {partition} offset {r.kafka_offset}")
                new = part.chunk(str(r.seed_id), int(r.start_event_ms), r.samples.tolist(), float(r.sampling_rate),
                                 wall_ms=int(time.time() * 1000) if self.features is not None else None)
            if new:
                now = int(time.time() * 1000)
                for record in new:
                    record["emitted_wall_ms"] = now
                    record["kafka_partition"] = partition
                    record["kafka_offset"] = int(r.kafka_offset)  # the record that caused this output
                out += new
        self.state.update((part.dump(),))
        if self.progress and part.clock is not None:
            out.append({"record_type": PROGRESS, "kafka_partition": partition, "clock_ms": part.clock,
                        "kafka_offset": int(batch["kafka_offset"].iloc[-1]), "emitted_wall_ms": int(time.time() * 1000)})
        return iter([to_frame(out)]) if out else iter([])

    def close(self) -> None:
        pass
