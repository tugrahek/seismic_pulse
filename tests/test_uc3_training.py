"""Metrics and model-file helpers of the UC3 training (Phase 5c): no Spark."""
import math
import os
import sys

import numpy as np
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src"))
from seismic import mlplatform, uc3, uc3_metrics as M, uc3_model  # noqa: E402


def test_brier_and_skill_follow_the_scorer():
    p, y, b = np.array([0.1, 0.9, 0.5, 0.0]), np.array([0, 1, 1, 0]), np.array([0.2, 0.2, 0.2, 0.0])
    s = M.summary(p, y, b)
    assert s["brier"] == pytest.approx((0.01 + 0.01 + 0.25 + 0.0) / 4)
    assert s["brier_base_rate"] == pytest.approx((0.04 + 0.64 + 0.64 + 0.0) / 4)
    assert s["brier_skill"] == pytest.approx(1 - s["brier"] / s["brier_base_rate"])
    # rows with a zero base rate leave the second skill figure
    assert s["brier_skill_where_base_rate_positive"] == pytest.approx(1 - (0.01 + 0.01 + 0.25) / (0.04 + 0.64 + 0.64))
    assert s["positives"] == 2 and s["n"] == 4


def test_log_loss_clips_a_certain_miss():
    assert M.log_loss(np.array([0.0]), np.array([1])) == pytest.approx(-math.log(1e-15))
    assert M.log_loss(np.array([0.5, 0.5]), np.array([0, 1])) == pytest.approx(math.log(2))


def test_auc_matches_the_pair_count_with_ties():
    rng = np.random.default_rng(3)
    p = np.round(rng.random(300), 1)                       # many ties
    y = (rng.random(300) < 0.3).astype(int)
    pos, neg = p[y == 1], p[y == 0]
    wins = sum((a > b) + 0.5 * (a == b) for a in pos for b in neg)
    assert M.auc(p, y) == pytest.approx(wins / (len(pos) * len(neg)))
    assert M.auc(np.array([0.1, 0.2]), np.array([0, 0])) is None
    assert M.auc(np.array([0.1, 0.9]), np.array([0, 1])) == 1.0


def test_reliability_bins_are_the_scorers():
    p, y = np.array([0.0, 0.09, 0.1, 0.95, 1.0]), np.array([0, 0, 1, 1, 1])
    table = M.reliability(p, y)
    assert [r["n"] for r in table] == [2, 1, 0, 0, 0, 0, 0, 0, 0, 2]           # p = 1.0 falls into the last bin
    assert table[1]["observed"] == 1.0 and table[9]["mean_forecast"] == pytest.approx(0.975)
    assert table[4]["mean_forecast"] is None


def test_zero_base_rate_counts():
    base = np.array([0.0, 0.1, 0.0, 0.0, 0.2, 0.3])
    cells = np.array(["a", "b", "a", "b", "a", "b"])
    slots = np.array([1, 1, 2, 2, 3, 3])
    z = M.zero_base_rate(base, cells, slots)
    assert z["cell_slots_zero"] == 3 and z["cells_zero_at_first_slot"] == 1 and z["cells_zero_at_last_slot"] == 0 and z["cells"] == 2


def test_transforms_cover_the_features_and_the_hash_depends_on_everything():
    assert tuple(uc3_model.TRANSFORMS) == uc3.FEATURES
    a = uc3_model.params_hash({"max_mag_min_magnitude": 0.0, "pseudo_count": 0.0}, 1e-4)
    assert a == uc3_model.params_hash({"pseudo_count": 0.0, "max_mag_min_magnitude": 0.0}, 1e-4)   # key order is irrelevant
    assert a != uc3_model.params_hash({"max_mag_min_magnitude": 1.5, "pseudo_count": 0.5}, 1e-4)
    assert a != uc3_model.params_hash({"max_mag_min_magnitude": 0.0, "pseudo_count": 0.0}, 1e-3)


def test_model_json_scores_as_the_plain_formula():
    n = len(uc3.FEATURES)
    model = uc3_model.model_json("forecast_m3_7d", "t", "f1", [0.1] * n, -2.0, [1.0] * n, [2.0] * n, {"note": "test"})
    features = {name: 3.0 for name in uc3.FEATURES}
    total = -2.0
    for name in uc3.FEATURES:
        z = math.log1p(3.0) if uc3_model.TRANSFORMS[name] == "log1p" else 3.0
        total += 0.1 * (z - 1.0) / 2.0
    assert mlplatform.score(model, features) == pytest.approx(1.0 / (1.0 + math.exp(-total)), abs=1e-15)
    assert model["training"] == {"note": "test"}
    # the transforms and scaling keys are the ones mlplatform reads, and the model passes its validation
    assert mlplatform.validate(model)["transforms"] == uc3_model.transform_names()
