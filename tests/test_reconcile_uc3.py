"""Reconciliation of UC3 runs (slot features and forecasts), on a small export: Avro for the live run, Parquet for the bounded one."""
import copy
import os
import sys

import fastavro
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src", "replay"))
import reconcile  # noqa: E402

FEATURES = ["n_1d", "n_7d", "n_30d", "n_m3_30d", "max_mag_7d", "hours_since_m3", "rate_ratio_7d", "fault_km"]
SLOT = 1_562_198_400_000


def prediction(cell, slot, version, p, features=None, warm=False):
    return {"entity_id": cell, "features": features or {n: float(i) for i, n in enumerate(FEATURES)}, "prediction": p, "baseline": 0.01,
            "alerted": None, "is_warmup": warm, "event_ms": slot, "third_chunk_arrival_wall_ms": None, "ready_wall_ms": None,
            "emitted_wall_ms": 99, "model_name": "forecast_m3_7d", "model_version": version}


def base():
    return [prediction(c, SLOT + k * 21_600_000, v, 0.1 * (k + 1)) for c in ("35.5_-118.0", "35.0_-118.0") for k in range(3)
            for v in ("v1", "v2")]


def avro_schema():
    return {"type": "record", "name": "p", "fields": [
        {"name": "run_id", "type": "string"}, {"name": "entity_id", "type": "string"},
        {"name": "features", "type": {"type": "map", "values": "double"}}, {"name": "prediction", "type": "double"},
        {"name": "baseline", "type": ["null", "double"]}, {"name": "alerted", "type": ["null", "boolean"]},
        {"name": "is_warmup", "type": "boolean"}, {"name": "event_ms", "type": "long"},
        {"name": "third_chunk_arrival_wall_ms", "type": ["null", "long"]}, {"name": "ready_wall_ms", "type": ["null", "long"]},
        {"name": "emitted_wall_ms", "type": "long"}]}


def write(export, run, rows, fmt):
    for version in {r["model_version"] for r in rows}:
        folder = os.path.join(export, fmt, "predictions_avro", "model_name=forecast_m3_7d", f"model_version={version}", "dt=2019-07-04")
        os.makedirs(folder, exist_ok=True)
        data = [{"run_id": run, **{k: v for k, v in r.items() if k not in ("model_name", "model_version")}}
                for r in rows if r["model_version"] == version]
        if fmt == "live":
            with open(os.path.join(folder, f"part-{run}-b000000.avro"), "wb") as f:
                fastavro.writer(f, fastavro.parse_schema(avro_schema()), data)
        else:
            schema = pa.schema([("run_id", pa.string()), ("entity_id", pa.string()), ("features", pa.map_(pa.string(), pa.float64())),
                                ("prediction", pa.float64()), ("baseline", pa.float64()), ("alerted", pa.bool_()),
                                ("is_warmup", pa.bool_()), ("event_ms", pa.int64()), ("third_chunk_arrival_wall_ms", pa.int64()),
                                ("ready_wall_ms", pa.int64()), ("emitted_wall_ms", pa.int64())])
            table = pa.Table.from_pylist([{**d, "features": list(d["features"].items())} for d in data], schema=schema)
            pq.write_table(table, os.path.join(folder, f"part-{run}-b000000.parquet"))


def export(tmp_path, live=None, bounded=None):
    write(str(tmp_path), "live", live if live is not None else base(), "live")
    write(str(tmp_path), "bounded", bounded if bounded is not None else base(), "bounded")
    return str(tmp_path)


def result(tmp_path, **kw):
    return reconcile.reconcile(export(tmp_path, **kw), "live", "bounded", uc3=True)


def test_equal_runs_have_no_difference_and_the_two_model_versions_share_one_slot_feature_row(tmp_path):
    report = result(tmp_path)
    assert report["equal"] and report["differences"] == 0
    assert (report["tables"]["slot_features"]["live"], report["tables"]["forecasts"]["live"]) == (6, 12)
    assert report["tables"]["forecasts"]["key"] == ["model_name", "model_version", "entity_id", "event_ms"]


def test_wall_clock_columns_are_not_compared(tmp_path):
    other = copy.deepcopy(base())
    for r in other:
        r["emitted_wall_ms"] = 12345
    assert result(tmp_path, bounded=other)["equal"]


def test_differences_are_classified(tmp_path):
    other = copy.deepcopy(base())
    other[0]["prediction"] = 0.5                                              # a forecast differs
    other[2]["features"]["n_7d"] = 9.0                                        # a feature differs (both model versions of a slot disagree)
    gone = other.pop()                                                        # a forecast missing in the bounded run
    report = result(tmp_path, bounded=other)
    f, s = report["tables"]["forecasts"], report["tables"]["slot_features"]
    assert f["value_differs"]["count"] == 1 and f["value_differs"]["by_column"] == {"prediction": 1}
    assert f["only_live"]["count"] == 1 and f["only_live"]["examples"][0][1:] == [gone["model_version"], gone["entity_id"], gone["event_ms"]]
    assert s["value_differs"]["count"] == 0 and s["duplicate"]["bounded"] == 1       # one row of the slot has other features than its twin
    assert report["differences"] == 3 and not report["equal"]


def test_a_run_without_rows_cannot_be_compared(tmp_path):
    with pytest.raises(reconcile.NothingToCompare):
        reconcile.reconcile(export(tmp_path), "live", "nothing", uc3=True)
    with pytest.raises(reconcile.NothingToCompare):
        reconcile.reconcile(export(tmp_path), "live", "live", uc3=True)
