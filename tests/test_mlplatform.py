"""The shared model format and its one scoring function."""
import math

import pytest

from seismic import mlplatform

BASE = {"model_name": "m", "model_version": "v1", "type": "logistic", "feature_version": "f1",
        "features": ["a", "b"], "coefficients": [2.0, -1.0]}


def test_plain_logistic_and_linear():
    assert mlplatform.score(BASE, {"a": 0.0, "b": 0.0}) == 0.5
    p = mlplatform.score(BASE, {"a": 1.0, "b": 0.5})
    assert p == pytest.approx(1 / (1 + math.exp(-1.5)))
    lin = dict(BASE, type="linear", intercept=0.25)
    assert mlplatform.score(lin, {"a": 1.0, "b": 0.5}) == pytest.approx(1.75)


def test_transform_then_scaling_then_weights():
    m = dict(BASE, type="linear", intercept=1.0, transforms=["log1p", "identity"],
             scaling={"mean": [math.log1p(3.0), 10.0], "std": [2.0, 5.0]})
    # a: (log1p(7) - log1p(3)) / 2 * 2 ; b: (20 - 10) / 5 * -1
    expected = 1.0 + (math.log1p(7.0) - math.log1p(3.0)) / 2.0 * 2.0 - (20.0 - 10.0) / 5.0
    assert mlplatform.score(m, {"a": 7.0, "b": 20.0}) == pytest.approx(expected)


def test_very_negative_sum_does_not_overflow():
    m = dict(BASE, intercept=-1e4)
    assert mlplatform.score(m, {"a": 0.0, "b": 0.0}) == 0.0
    assert mlplatform.score(dict(BASE, intercept=1e4), {"a": 0.0, "b": 0.0}) == 1.0


def test_extra_keys_are_optional_and_features_are_looked_up_by_name():
    assert mlplatform.score(BASE, {"b": 0.0, "a": 0.0, "unused": 9.0}) == 0.5
    with pytest.raises(KeyError):
        mlplatform.score(BASE, {"a": 0.0})


@pytest.mark.parametrize("change", [
    {"type": "tree"}, {"coefficients": [1.0]}, {"features": ["a", "a"]}, {"transforms": ["log1p"]},
    {"transforms": ["sqrt", "identity"]}, {"scaling": {"mean": [0.0, 0.0], "std": [1.0, 0.0]}}, {"scaling": {"mean": [0.0]}}])
def test_validate_refuses_a_broken_model(change):
    with pytest.raises(ValueError):
        mlplatform.validate(dict(BASE, **change))


def test_validate_names_missing_keys():
    broken = {k: v for k, v in BASE.items() if k != "feature_version"}
    with pytest.raises(ValueError, match="feature_version"):
        mlplatform.validate(broken)
    assert mlplatform.validate(BASE) is BASE
