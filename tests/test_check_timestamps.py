"""check_timestamps on a small export: right twins pass; a wrong or missing twin, a wrong type, or a twin in an Avro file
are found."""
import json
import os
import sys
from datetime import datetime, timedelta, timezone

import fastavro
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src", "replay"))
import check_timestamps as ct  # noqa: E402

MS = 1562371237568
TS = ct.EPOCH + timedelta(milliseconds=MS)


def trigger(ms=MS):
    return {"run_id": "b1", "trigger_id": f"A|TRIGGER_ON|{ms}", "seed_id": "A", "kind": "TRIGGER_ON", "trigger_event_ms": ms,
            "peak_ratio": 5.0, "emitted_wall_ms": 7}


def with_twins(row, wrong=False):
    return {**row, "trigger_event_ts": ct.EPOCH + timedelta(milliseconds=row["trigger_event_ms"] + (1 if wrong else 0)),
            "emitted_wall_ts": ct.EPOCH + timedelta(milliseconds=row["emitted_wall_ms"])}


def write_parquet(export, rows, run="b1", columns=None, kind=pa.timestamp("us", tz="UTC")):
    folder = os.path.join(export, "seismic", "bounded", "triggers_avro", "rule_version=v1", "dt=2019-07-06")
    os.makedirs(folder, exist_ok=True)
    columns = columns or ["run_id", "trigger_id", "seed_id", "kind", "trigger_event_ms", "peak_ratio", "emitted_wall_ms",
                          "trigger_event_ts", "emitted_wall_ts"]
    types = {"trigger_event_ts": kind, "emitted_wall_ts": kind}
    table = pa.Table.from_pylist([{c: r[c] for c in columns} for r in rows])
    for name, t in types.items():
        if name in columns:
            table = table.set_column(table.schema.get_field_index(name), name, table[name].cast(t))
    pq.write_table(table, os.path.join(folder, f"part-{run}-b000000.parquet"))


def only_triggers(report):
    return [p for p in report["problems"] if "triggers_avro" in p]


def test_right_twins_pass(tmp_path):
    write_parquet(str(tmp_path), [with_twins(trigger()), with_twins(trigger(MS + 10))])
    t = ct.parquet_table(str(tmp_path), "triggers_avro", "b1")
    assert (t["files"], t["rows"], t["problems"]) == (1, 2, [])


def test_a_twin_that_differs_by_one_millisecond_is_found(tmp_path):
    write_parquet(str(tmp_path), [with_twins(trigger()), with_twins(trigger(MS + 10), wrong=True)])
    problem = ct.parquet_table(str(tmp_path), "triggers_avro", "b1")["problems"][0]
    assert "trigger_event_ts': 1" in problem


def test_a_missing_twin_is_found(tmp_path):
    columns = ["run_id", "trigger_id", "seed_id", "kind", "trigger_event_ms", "peak_ratio", "emitted_wall_ms"]
    write_parquet(str(tmp_path), [trigger()], columns=columns)
    assert any("columns" in p for p in ct.parquet_table(str(tmp_path), "triggers_avro", "b1")["problems"])


def test_a_twin_in_milliseconds_or_without_utc_is_found(tmp_path):
    write_parquet(str(tmp_path), [with_twins(trigger())], kind=pa.timestamp("ms", tz="UTC"))
    assert any("not timestamp[us, tz=UTC]" in p for p in ct.parquet_table(str(tmp_path), "triggers_avro", "b1")["problems"])


def test_other_runs_are_not_read(tmp_path):
    write_parquet(str(tmp_path), [with_twins(trigger(), wrong=True)], run="b10")
    assert ct.parquet_table(str(tmp_path), "triggers_avro", "b1")["files"] == 0


def avro_file(export, extra=None):
    folder = os.path.join(export, "seismic", "live", "triggers_avro", "rule_version=v1", "dt=2019-07-06")
    os.makedirs(folder, exist_ok=True)
    with open(os.path.join(ct.CONTRACT_AVRO, "triggers_avro.avsc"), encoding="utf-8") as f:
        schema = json.load(f)
    row = {f["name"]: None for f in schema["fields"]}
    row.update(run_id="l1", trigger_id="x", seed_id="A", kind="TRIGGER_ON", trigger_event_ms=MS, peak_ratio=5.0, emitted_wall_ms=7)
    if extra:
        schema["fields"].append({"name": "trigger_event_ts", "type": ["null", "long"], "default": None})
        row["trigger_event_ts"] = MS
    with open(os.path.join(folder, "part-l1-b000000.avro"), "wb") as out:
        fastavro.writer(out, fastavro.parse_schema(schema), [row], codec="deflate")


def test_avro_with_the_contract_schema_passes_and_with_a_twin_does_not(tmp_path):
    avro_file(str(tmp_path))
    assert ct.avro_table(str(tmp_path), "triggers_avro", "l1")["problems"] == []
    other = tmp_path / "other"
    avro_file(str(other), extra=True)
    assert ct.avro_table(str(other), "triggers_avro", "l1")["problems"]
