"""Phase 6c: the helpers of the training-row builder and of the host evaluation, and the trained model file.

The builder itself needs ObsPy (a Linux image) and the course windows; here only its pure helpers run. The numbers of the real run
are checked against the model file that came out of it."""
import json
import math
import os
import sys

import numpy as np
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "scripts"))
sys.path.insert(0, os.path.join(ROOT, "src", "replay"))
import p6c_evaluate as ev  # noqa: E402
import uc4_training_rows as rows  # noqa: E402

from seismic import mlplatform, uc4  # noqa: E402

MODEL = os.path.join(ROOT, "conf", "models", "eew_magnitude.v1.json")
ROWS = os.path.join(ROOT, "out", "p6c", "rows-c1", "rows.jsonl")


# ------------------------------------------------------------------------------------------------ builder helpers
def test_magnitude_bins_cover_the_training_range():
    assert [rows.mag_bin(m) for m in (2.5, 2.99, 3.0, 3.49, 3.5, 3.99, 4.0, 4.45, 4.5, 7.1)] == [
        "2.5-3.0", "2.5-3.0", "3.0-3.5", "3.0-3.5", "3.5-4.0", "3.5-4.0", "4.0-4.5", "4.0-4.5", "4.5+", "4.5+"]


def test_clusters_split_at_the_gap_only():
    w = lambda s, e: {"start": s, "end": e}
    windows = [w(0, 70_000), w(10_000, 80_000), w(150_000, 220_000), w(400_000, 470_000)]
    assert [len(c) for c in rows.clusters_of(windows, 120_000)] == [3, 1]       # 150 s starts 70 s after the end of the first two
    assert [len(c) for c in rows.clusters_of(windows, 60_000)] == [2, 1, 1]
    assert rows.clusters_of([], 1000) == []


def test_clusters_keep_a_long_window_open():
    # the second window ends after the third starts: the end that counts is the largest so far, not the last
    w = lambda s, e: {"start": s, "end": e}
    windows = [w(0, 500_000), w(10_000, 20_000), w(300_000, 310_000)]
    assert [len(c) for c in rows.clusters_of(windows, 1000)] == [3]


def test_whole_trace_window_needs_the_sample_grid_and_the_whole_window():
    segments = [(1000, list(range(1000))), (50_000, list(range(400)))]
    assert rows.whole_trace_window(segments, 1000 + 10 * 5) == list(range(5, 305))
    assert rows.whole_trace_window(segments, 1000 + 10 * 5 + 3) is None             # off the grid
    assert rows.whole_trace_window(segments, 1000 + 10 * 701) is None              # 299 samples left only
    assert rows.whole_trace_window(segments, 50_000 + 10 * 100) == list(range(100, 400))


# ------------------------------------------------------------------------------------------------ evaluation helpers
def test_metrics_of_known_errors():
    m = ev.metrics([3.0, 3.0, 4.0], [3.5, 2.5, 4.0])
    assert m["n"] == 3 and m["bias"] == 0.0
    assert math.isclose(m["mae"], 1 / 3) and math.isclose(m["rmse"], math.sqrt(0.5 / 3))
    assert ev.metrics([], []) == {"n": 0}


def test_metrics_by_bin_and_alerts():
    true, pred = [2.6, 3.1, 3.6, 4.2, 4.4], [2.7, 3.0, 3.0, 3.9, 4.1]
    bins = ev.by_bin(true, pred)
    assert [bins[k]["n"] for k in ("2.5-3.0", "3.0-3.5", "3.5-4.0", "4.0+")] == [1, 1, 1, 2]
    assert math.isclose(bins["4.0+"]["bias"], -0.3)
    assert ev.alerts(true, pred) == {"events_m4_or_more": 2, "alerted": 1, "hits": 1, "misses": 1, "false_alarms": 0}
    assert ev.alerts([3.0], [4.5]) == {"events_m4_or_more": 0, "alerted": 1, "hits": 0, "misses": 0, "false_alarms": 1}


def test_residual_slope_shows_the_shrinking_towards_the_mean():
    true = np.linspace(2.5, 4.5, 21)
    pred = 3.5 + 0.5 * (true - 3.5)                     # half of the distance to the mean: error = -0.5 * (true - 3.5)
    r = ev.residual_slope(true, pred)
    assert math.isclose(r["slope"], -0.5) and math.isclose(r["correlation"], -1.0)
    assert ev.residual_slope([3.0], [3.0]) is None


# ------------------------------------------------------------------------------------------------ the model file
def test_model_file_is_a_valid_shared_model():
    model = json.load(open(MODEL, encoding="utf-8"))
    mlplatform.validate(model)
    assert (model["model_name"], model["model_version"], model["type"]) == ("eew_magnitude", "v1", "linear")
    assert model["features"] == list(uc4.FEATURE_NAMES)
    t = model["training"]
    assert t["no_2019_data"] and t["train_years"] == "2010-2017" and t["validation_years"] == "2018-2018"
    assert t["train_magnitude_range"][1] < 4.5          # the model has never seen anything above M4.45
    assert "transforms" not in model and "scaling" not in model


def test_model_scores_a_row_inside_the_training_ranges_with_a_plausible_magnitude():
    model = json.load(open(MODEL, encoding="utf-8"))
    ranges = model["training"]["train_feature_ranges"]
    middle = {f: sum(ranges[f]) / 2 for f in model["features"]}
    assert 2.0 < mlplatform.score(model, middle) < 5.0


def test_model_equals_a_least_squares_fit_of_the_rows_of_the_run():
    if not os.path.exists(ROWS):
        pytest.skip("the rows of the 6c run are local (out/p6c)")
    model = json.load(open(MODEL, encoding="utf-8"))
    data = [json.loads(line) for line in open(ROWS, encoding="utf-8")]
    train = [r for r in data if r["usable"] and r["split"] == "train"]
    assert len(train) == model["training"]["rows_train"]
    assert {r["year"] for r in train} <= set(range(2010, 2018))
    X = np.array([[1.0] + [r[f] for f in model["features"]] for r in train])
    beta = np.linalg.lstsq(X, np.array([r["magnitude"] for r in train]), rcond=None)[0]
    assert np.max(np.abs(beta - np.array([model["intercept"]] + model["coefficients"]))) < 1e-9
