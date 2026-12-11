"""The shared model format and the one scoring function of the ML platform (course section 4.5), used by UC3 and UC4.

A model is a small JSON object, so every track scores it the same way:

  model_name, model_version, type ("logistic" | "linear"), feature_version,
  features      list of feature names, the order of `coefficients`
  coefficients  one weight per feature
  intercept     added to the weighted sum                                   (extra key, default 0)
  transforms    per feature "identity" or "log1p", applied before scaling   (extra key, default identity)
  scaling       {"mean": [...], "std": [...]} applied after the transform   (extra key, default none)

score() returns the value of a linear model or the probability of a logistic one. Only the six course keys are required; the
three extra keys are additive, so a model written by another track without them scores as the plain weighted sum."""
import math

REQUIRED = ("model_name", "model_version", "type", "feature_version", "features", "coefficients")
TYPES = ("logistic", "linear")
TRANSFORMS = {"identity": lambda x: x, "log1p": math.log1p}


def validate(model: dict) -> dict:
    """The model unchanged, or ValueError naming what is wrong."""
    missing = [k for k in REQUIRED if k not in model]
    if missing:
        raise ValueError(f"model lacks {missing}")
    if model["type"] not in TYPES:
        raise ValueError(f"model type {model['type']!r} is not one of {TYPES}")
    n = len(model["features"])
    if len(set(model["features"])) != n or len(model["coefficients"]) != n:
        raise ValueError("features must be distinct and match coefficients one to one")
    transforms = model.get("transforms", ["identity"] * n)
    if len(transforms) != n or any(t not in TRANSFORMS for t in transforms):
        raise ValueError(f"transforms must be {n} names out of {sorted(TRANSFORMS)}")
    scaling = model.get("scaling")
    if scaling is not None:
        if len(scaling.get("mean", ())) != n or len(scaling.get("std", ())) != n or any(s <= 0 for s in scaling["std"]):
            raise ValueError("scaling needs a mean and a positive std per feature")
    return model


def score(model: dict, features: dict) -> float:
    """Linear: intercept + sum(coefficient * z). Logistic: the logistic function of that sum. z is the feature after its
    transform and scaling. A feature the model needs but `features` lacks raises KeyError."""
    n = len(model["features"])
    transforms = model.get("transforms") or ["identity"] * n
    scaling = model.get("scaling")
    total = float(model.get("intercept", 0.0))
    for i, name in enumerate(model["features"]):
        z = TRANSFORMS[transforms[i]](float(features[name]))
        if scaling:
            z = (z - scaling["mean"][i]) / scaling["std"][i]
        total += model["coefficients"][i] * z
    if model["type"] == "linear":
        return total
    if total >= 0:
        return 1.0 / (1.0 + math.exp(-total))
    e = math.exp(total)           # no overflow for a very negative sum
    return e / (1.0 + e)
