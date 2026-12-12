"""UC3 model training, the parts that need no Spark: which transform each feature gets, the hash of the training settings and the
model JSON in the shared format (mlplatform).

The fit itself is Spark MLlib LogisticRegression (jobs/uc3_train.py) on the features after the transforms below and a scaling by the
mean and standard deviation of the training rows. MLlib then runs with standardization off, so its coefficients are the weights of the
scaled features and go into the model JSON as they are: mlplatform.score(model, features) is the one scoring function, in Spark's
live job and on the host. The transforms are fixed before any fit (counts and times grow like a heavy-tailed variable; log1p), never
chosen on validation or test data."""
import hashlib
import json

from . import mlplatform, uc3

TRANSFORMS = {"n_1d": "log1p", "n_7d": "log1p", "n_30d": "log1p", "n_m3_30d": "log1p", "max_mag_7d": "identity",
              "hours_since_m3": "log1p", "rate_ratio_7d": "log1p", "fault_km": "identity"}
assert tuple(TRANSFORMS) == uc3.FEATURES

# the split of the project (course section 4.5): fit on 2001-2017, choose the regularization on 2018, report on 2019
SPLIT = {"train": ["2001-01-01", "2018-01-01"], "validation": ["2018-01-01", "2019-01-01"], "test": ["2019-01-01", "2020-01-01"]}
REG_GRID = (0.0, 1e-6, 1e-5, 1e-4, 1e-3)      # L2 strength of the candidates; the one with the lowest log loss on 2018 is kept
ESTIMATOR = {"class": "pyspark.ml.classification.LogisticRegression", "family": "binomial", "elasticNetParam": 0.0,
             "fitIntercept": True, "standardization": False, "maxIter": 200, "tol": 1e-8}


def transform_names() -> list:
    return [TRANSFORMS[f] for f in uc3.FEATURES]


def canonical(obj) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"))


def params_hash(feature_params: dict, regularization: float) -> str:
    """SHA-256 (hex, first 16 digits) of everything that decides the fitted numbers apart from the data itself: the feature definition
    parameters, the feature list and transforms, the split, the estimator settings and the chosen regularization."""
    return hashlib.sha256(canonical({"feature_params": feature_params, "features": list(uc3.FEATURES), "transforms": transform_names(),
                                     "split": SPLIT, "estimator": ESTIMATOR, "regParam": regularization}).encode()).hexdigest()[:16]


def model_json(name: str, version: str, feature_version: str, coefficients, intercept: float, mean, std, training: dict) -> dict:
    """The model in the shared format plus the three extra keys of mlplatform (intercept, transforms, scaling) and the `training`
    block (metadata; not read by the scorer)."""
    model = {"model_name": name, "model_version": version, "type": "logistic", "feature_version": feature_version,
             "features": list(uc3.FEATURES), "coefficients": [float(c) for c in coefficients], "intercept": float(intercept),
             "transforms": transform_names(), "scaling": {"mean": [float(m) for m in mean], "std": [float(s) for s in std]},
             "training": training}
    return mlplatform.validate(model)
