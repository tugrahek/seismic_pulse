"""Phase 7k, Experiment 3: the v2 switch. The rules of v2 are the 4f file (one threshold), the v2 model is the v1 model stretched around the training mean and carries one new
defaulted prediction field; a model without the key writes the course schema unchanged (v1 and the placeholder keep their outputs)."""
import hashlib
import io
import json
import os
import re
import sys

import pytest

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "src"))
sys.path.insert(0, os.path.join(ROOT, "scripts"))
from seismic import mlplatform, v2  # noqa: E402
import p7k_train_v2 as tr  # noqa: E402

CONF = os.path.join(ROOT, "conf")


def load(*parts):
    with open(os.path.join(ROOT, *parts), encoding="utf-8") as f:
        return json.load(f)


def course_schema() -> str:
    with open(os.path.join(ROOT, "course-assets-v1", "contract", "avro", "predictions_avro.avsc"), encoding="utf-8") as f:
        return f.read()


def test_rules_v1_is_untouched_and_v2_differs_in_the_version_and_the_on_threshold_only():
    with open(os.path.join(CONF, "rules.v1.json"), "rb") as f:
        assert hashlib.sha256(f.read()).hexdigest() == "83a631c1e2ae6823a228f4bf08264567c45968c11eba6e773eabe88b00586eb3"
    a, b = load("conf", "rules.v1.json"), load("conf", "rules.v2.json")
    diff = {}

    def walk(x, y, path=""):
        if isinstance(x, dict):
            assert x.keys() == y.keys()
            for k in x:
                walk(x[k], y[k], f"{path}/{k}")
        elif x != y:
            diff[path] = (x, y)
    walk(a, b)
    assert diff == {"/rule_version": ("v1", "v2"), "/uc1/on_threshold": (4.0, 3.5)}


def test_a_model_without_the_key_has_no_extra_field_and_the_schema_text_is_unchanged():
    for name in ("eew_magnitude.v1.json", "eew_magnitude.p6b-placeholder.json"):
        assert v2.prediction_field(load("conf", "models", name)) is None
    text = course_schema()
    assert v2.extend_schema(text, None) == text


def test_the_extended_schema_is_the_course_schema_plus_one_defaulted_field_and_reads_old_and_new_files():
    fastavro = pytest.importorskip("fastavro")
    spec = v2.prediction_field(load("conf", "models", "eew_magnitude.v2.json"))
    assert spec == {"name": "calibration", "default": "uncalibrated", "value": "stretch"}
    old, new = json.loads(course_schema()), json.loads(v2.extend_schema(course_schema(), spec))
    assert new["fields"][:-1] == old["fields"] and new["fields"][-1] == {"name": "calibration", "type": ["string", "null"], "default": "uncalibrated"}
    row = {"run_id": "r", "entity_id": "c", "features": {"mean_log_pd": -5.0}, "prediction": 3.2, "baseline": None, "alerted": False, "is_warmup": False, "event_ms": 1,
           "third_chunk_arrival_wall_ms": None, "ready_wall_ms": None, "emitted_wall_ms": 2}
    buf_old, buf_new = io.BytesIO(), io.BytesIO()
    fastavro.writer(buf_old, fastavro.parse_schema(old), [row])
    fastavro.writer(buf_new, fastavro.parse_schema(new), [{**row, "calibration": "stretch"}])
    buf_old.seek(0), buf_new.seek(0)
    # schema resolution: the old file read with the new schema takes the default; the new file read with its own schema has the value (the scorer reads dicts by key)
    assert next(fastavro.reader(buf_old, reader_schema=fastavro.parse_schema(new)))["calibration"] == "uncalibrated"
    assert next(fastavro.reader(buf_new))["calibration"] == "stretch"


def test_a_field_spec_must_be_complete_and_may_not_repeat_a_field():
    with pytest.raises(ValueError):
        v2.prediction_field({"prediction_field": {"name": "calibration", "default": "x"}})
    with pytest.raises(ValueError):
        v2.extend_schema(course_schema(), {"name": "prediction", "default": "d", "value": "v"})


def test_the_v2_model_is_the_v1_model_stretched_around_the_training_mean_in_the_same_linear_format():
    m1, m2 = load("conf", "models", "eew_magnitude.v1.json"), load("conf", "models", "eew_magnitude.v2.json")
    mlplatform.validate(m2)
    assert (m2["model_name"], m2["model_version"], m2["type"], m2["feature_version"], m2["features"]) == ("eew_magnitude", "v2", "linear", "f1", m1["features"])
    t = m2["training"]
    assert t["no_2019_data"] is True and t["train_years"] == "2010-2017" and t["validation_years"] == "2018-2018" and t["stretch"] in tr.GRID and t["stretch"] != 1.0
    s, mean = t["stretch"], t["mean_training_magnitude"]
    for x in ({"mean_log_pd": -5.8, "mean_tauc": 0.3, "mean_log_dist": 1.5}, {"mean_log_pd": -3.0, "mean_tauc": 2.0, "mean_log_dist": 2.1}):
        assert mlplatform.score(m2, x) == pytest.approx(mean + s * (mlplatform.score(m1, x) - mean), abs=1e-12)
    assert t["rows_sha256"] == m1["training"]["rows_sha256"] and t["rows_train"] == m1["training"]["rows_train"]


def test_stretch_model_with_s_one_is_the_v1_estimate():
    m1 = load("conf", "models", "eew_magnitude.v1.json")
    same = v2.stretch_model(m1, 2.98, 1.0, "vx", tr.FIELD)
    x = {"mean_log_pd": -5.0, "mean_tauc": 0.5, "mean_log_dist": 1.7}
    assert mlplatform.score(same, x) == pytest.approx(mlplatform.score(m1, x), abs=1e-12) and same["model_version"] == "vx"


def test_selection_by_balanced_mae_takes_the_smaller_s_on_a_tie_and_one_when_one_is_best():
    truth, est = [2.6, 3.2, 3.8, 4.4], [2.6, 3.2, 3.8, 4.4]
    assert tr.select_s(truth, est, 3.0)["chosen"] == 1.0                          # perfect estimates: stretching only hurts
    # estimates compressed to half the range around the mean: the stretch of 2 restores them
    mean = 3.0
    truth = [2.5, 2.8, 3.2, 3.6, 4.0, 4.4]
    est = [mean + 0.5 * (t - mean) for t in truth]
    sel = tr.select_s(truth, est, mean, grid=(1.0, 1.5, 2.0, 2.5))
    assert sel["chosen"] == 2.0 and min(r["balanced_mae"] for r in sel["grid"]) == pytest.approx(0.0, abs=1e-12)
    tie = tr.select_s([3.0, 3.0], [3.0, 3.0], 3.0, grid=(1.0, 2.0))               # every s gives the same error: the smaller one
    assert tie["chosen"] == 1.0


def test_bins_report_n_mae_and_bias_and_the_balanced_mae_skips_empty_bins():
    bins = tr.by_bin([2.6, 2.7, 4.2], [2.8, 2.5, 3.6])
    assert [b["n"] for b in bins] == [2, 0, 0, 1] and bins[0]["mae"] == pytest.approx(0.2) and bins[0]["bias"] == pytest.approx(0.0) and bins[3]["bias"] == pytest.approx(-0.6)
    assert tr.balanced_mae(bins) == pytest.approx((0.2 + 0.6) / 2)


def test_the_job_switch_is_active_only_for_a_model_that_declares_the_field():
    job = open(os.path.join(ROOT, "src", "jobs", "uc4_magnitude.py"), encoding="utf-8").read()
    assert re.search(r"^PREDICTION_FIELD = None", job, re.M)
    assert "PREDICTION_FIELD = v2.prediction_field(model)" in job and "if PREDICTION_FIELD:" in job
    assert "v2.extend_schema(f.read(), PREDICTION_FIELD)" in job
    assert job.count("withColumn") == 1                                           # the one column of a v2 model, nothing else added to the course columns


def test_the_training_rows_checked_by_the_script_are_those_of_v1():
    m1 = load("conf", "models", "eew_magnitude.v1.json")
    assert m1["training"]["rows_sha256"] == "64f6512c9bb9a82b9df18ead76ef3744bd6855535fd6dbcd7498e66d305f117a"
    res = load("docs", "results", "p7k-v2-training.json")
    assert res["rows_sha256"] == m1["training"]["rows_sha256"] and res["uses_2019"] is False and res["v1_refit_difference_max"] < 1e-9
    assert res["v2"]["stretch"] == load("conf", "models", "eew_magnitude.v2.json")["training"]["stretch"]
