"""Phase 7k, Experiment 3, step 2: eew_magnitude v2 (batch step, host only, no cluster, no 2019 data).

The same training rows as v1 (out/p6c/.../rows.jsonl of Phase 6c, the SHA-256 is checked against the one the v1 model records; the feature function f1 is not touched). The v1
least-squares fit is repeated in NumPy and must reproduce the v1 coefficients (Phase 6c: Spark and NumPy agree to 5.5e-13). The ONE change: the estimate is stretched around
the mean training magnitude, M2 = m + s*(M1 - m). s is chosen on the 2018 validation rows from a fixed grid by the balanced MAE (mean over the magnitude bins of the MAE of the
bin); ties go to the smaller s. Nothing from 2019 is read. Writes the model JSON and one result file.

  python -B scripts/p7k_train_v2.py --rows out/p6c/rows-c1/rows.jsonl --model-out conf/models/eew_magnitude.v2.json --result docs/results/p7k-v2-training.json"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys

sys.dont_write_bytecode = True
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))
from seismic import mlplatform, v2  # noqa: E402

GRID = (1.0, 1.25, 1.5, 1.75, 2.0)
BINS = ((2.5, 3.0), (3.0, 3.5), (3.5, 4.0), (4.0, 99.0))
FIELD = {"name": "calibration", "default": "uncalibrated", "value": "stretch"}


def by_bin(truth: list, estimate: list) -> list:
    """Per magnitude bin: n, MAE and bias (estimate - truth); a bin without rows has n 0 and None."""
    out = []
    for lo, hi in BINS:
        e = [p - t for t, p in zip(truth, estimate) if lo <= t < hi]
        out.append({"bin": f"{lo}-{hi}" if hi < 99 else f"{lo}+", "n": len(e), "mae": sum(map(abs, e)) / len(e) if e else None, "bias": sum(e) / len(e) if e else None})
    return out


def balanced_mae(bins: list) -> float:
    """The mean over the non-empty bins of the bin MAE: the large events weigh like the many small ones."""
    maes = [b["mae"] for b in bins if b["n"]]
    return sum(maes) / len(maes)


def stretch(estimate: list, mean_magnitude: float, s: float) -> list:
    return [mean_magnitude + s * (p - mean_magnitude) for p in estimate]


def select_s(truth: list, v1_estimate: list, mean_magnitude: float, grid=GRID) -> dict:
    """The grid evaluated on the validation rows and the choice: the smallest balanced MAE, ties to the smaller s."""
    table = []
    for s in grid:
        est = stretch(v1_estimate, mean_magnitude, s)
        err = [p - t for t, p in zip(truth, est)]
        bins = by_bin(truth, est)
        table.append({"s": s, "mae": sum(map(abs, err)) / len(err), "rmse": (sum(e * e for e in err) / len(err)) ** 0.5, "bias": sum(err) / len(err),
                      "balanced_mae": balanced_mae(bins), "bins": bins})
    best = min(table, key=lambda r: (round(r["balanced_mae"], 12), r["s"]))
    return {"grid": table, "chosen": best["s"]}


def lstsq(rows: list, features: list) -> tuple:
    import numpy as np
    a = np.array([[r[f] for f in features] + [1.0] for r in rows])
    y = np.array([r["magnitude"] for r in rows])
    w = np.linalg.lstsq(a, y, rcond=None)[0]
    return [float(x) for x in w[:-1]], float(w[-1])


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--rows", default=os.path.join(ROOT, "out", "p6c", "rows-c1", "rows.jsonl"))
    ap.add_argument("--v1", default=os.path.join(ROOT, "conf", "models", "eew_magnitude.v1.json"))
    ap.add_argument("--model-out", required=True)
    ap.add_argument("--result", required=True)
    a = ap.parse_args(argv)
    with open(a.v1, encoding="utf-8") as f:
        v1 = mlplatform.validate(json.load(f))
    with open(a.rows, "rb") as f:
        digest = hashlib.sha256(f.read()).hexdigest()
    if digest != v1["training"]["rows_sha256"]:
        raise SystemExit(f"the rows file is not the one v1 was trained on ({digest} against {v1['training']['rows_sha256']})")
    with open(a.rows, encoding="utf-8") as f:
        rows = [r for r in (json.loads(x) for x in f) if r["usable"]]
    train = [r for r in rows if r["split"] == "train"]
    valid = [r for r in rows if r["split"] == "valid"]
    if {r["year"] for r in train} - set(range(2010, 2018)) or {r["year"] for r in valid} != {2018}:
        raise SystemExit("the split is not 2010-2017 / 2018")
    features = list(v1["features"])
    coef, intercept = lstsq(train, features)
    worst = max([abs(x - y) for x, y in zip(coef, v1["coefficients"])] + [abs(intercept - v1["intercept"])])
    if worst > 1e-9:
        raise SystemExit(f"the v1 fit is not reproduced (largest difference {worst})")
    m = sum(r["magnitude"] for r in train) / len(train)
    est_valid = [mlplatform.score(v1, r) for r in valid]
    truth_valid = [r["magnitude"] for r in valid]
    est_train = [mlplatform.score(v1, r) for r in train]
    truth_train = [r["magnitude"] for r in train]
    sel = select_s(truth_valid, est_valid, m)
    s = sel["chosen"]
    if s == 1.0:
        print(json.dumps({"stop": "s = 1.0 wins on 2018: v2 would equal v1; no model written", "selection": sel}, indent=1))
        return 3
    train_info = {
        "method": "v1 least-squares fit reproduced in NumPy (largest difference to the v1 coefficients %.2e), then one change: the estimate is stretched around the mean training magnitude, "
                  "M2 = m + s*(M1 - m), folded into the same linear format" % worst,
        "stretch": s, "mean_training_magnitude": m, "grid": list(GRID), "selection": "balanced MAE on the 2018 validation rows (mean over the bins 2.5-3.0, 3.0-3.5, 3.5-4.0, 4.0+), ties to the smaller s",
        "train_years": v1["training"]["train_years"], "validation_years": v1["training"]["validation_years"], "no_2019_data": True,
        "rows_train": len(train), "rows_validation": len(valid), "rows_sha256": digest, "builder": v1["training"]["builder"], "feature_version": v1["feature_version"],
        "derived_from": f"{v1['model_name']}:{v1['model_version']}", "train_magnitude_range": v1["training"]["train_magnitude_range"],
        "script": "scripts/p7k_train_v2.py",
        "note": "Same features, same feature function, same training rows as v1. The stretch widens the estimate range; it cannot add physics above the training maximum of M4.45.",
    }
    model = mlplatform.validate(v2.stretch_model(v1, m, s, "v2", FIELD, train_info))
    with open(a.model_out, "w", encoding="utf-8", newline="\n") as f:
        json.dump(model, f, indent=2)
        f.write("\n")
    check = [mlplatform.score(model, r) for r in valid]
    drift = max(abs(x - y) for x, y in zip(check, stretch(est_valid, m, s)))
    result = {
        "v1": {"model_version": v1["model_version"], "validation": {"n": len(valid), "mae": sum(abs(p - t) for p, t in zip(est_valid, truth_valid)) / len(valid), "bins": by_bin(truth_valid, est_valid),
               "balanced_mae": balanced_mae(by_bin(truth_valid, est_valid))}, "training_bins": by_bin(truth_train, est_train)},
        "v2": {"model_version": "v2", "stretch": s, "validation": next(r for r in sel["grid"] if r["s"] == s),
               "training_bins": by_bin(truth_train, stretch(est_train, m, s))},
        "selection": sel, "mean_training_magnitude": m, "coefficients": model["coefficients"], "intercept": model["intercept"],
        "folding_difference_max": drift, "v1_refit_difference_max": worst, "model_sha256": hashlib.sha256(open(a.model_out, "rb").read()).hexdigest(),
        "rows_sha256": digest, "uses_2019": False,
    }
    with open(a.result, "w", encoding="utf-8", newline="\n") as f:
        json.dump(result, f, indent=1)
        f.write("\n")
    print(json.dumps({k: result[k] for k in ("v1", "v2", "folding_difference_max", "model_sha256")}, indent=1, default=str)[:6000])
    return 0


if __name__ == "__main__":
    sys.exit(main())
