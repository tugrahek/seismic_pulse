"""Phase 6c evaluation on the host (NumPy and the project's own scoring function; no Spark, no ObsPy).

  python -B scripts/p6c_evaluate.py --tag a

Inputs: out/p6c/rows-<tag>/ (rows.jsonl, report.json of uc4_training_rows.py) and the two P6C_RESULT lines of the fits
(out/logs/p6c_<tag>_fit_fit1_out.txt and fit2). It checks, writes the model file and the results file, and prints the acceptance numbers:

  determinism   the coefficients and the intercept of the two fits, bit for bit; their predictions
  closed form   the same least squares in NumPy (lstsq and the normal equations) against Spark's coefficients
  scoring       Spark's predictions against seismic.mlplatform.score of the model file, on every training and validation row
  metrics       MAE, RMSE and bias on the 2018 rows (and on the training rows), by magnitude bin, the residual against magnitude, and the
                alert counts at the threshold of 4.0 on the rows (the scorer is run on the contract rows in 6d)
  model file    conf/models/eew_magnitude.v1.json (refused if it exists), docs/results/p6c-uc4-training.json

Nothing is chosen on the 2018 rows: the reference model has no hyperparameter and there is one fit."""
import argparse
import hashlib
import json
import math
import os
import subprocess
import sys

import numpy as np

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))
sys.path.insert(0, os.path.join(ROOT, "course-assets-v1", "seismohelpers", "python"))
from seismic import mlplatform  # noqa: E402

FEATURES = ["mean_log_pd", "mean_tauc", "mean_log_dist"]
BINS = ((2.5, 3.0), (3.0, 3.5), (3.5, 4.0), (4.0, 99.0))
ALERT = 4.0


def label(lo, hi):
    return f"{lo:.1f}-{hi:.1f}" if hi < 99 else f"{lo:.1f}+"


def read_result(path):
    with open(path, encoding="utf-8", errors="replace") as f:
        for line in f:
            if line.startswith("P6C_RESULT "):
                return json.loads(line[len("P6C_RESULT "):])
    raise SystemExit(f"no P6C_RESULT line in {path}")


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        h.update(f.read())
    return h.hexdigest()


def metrics(true, pred):
    e = np.asarray(pred) - np.asarray(true)
    if len(e) == 0:
        return {"n": 0}
    return {"n": int(len(e)), "mae": float(np.mean(np.abs(e))), "rmse": float(math.sqrt(np.mean(e * e))), "bias": float(np.mean(e)),
            "min_error": float(e.min()), "max_error": float(e.max())}


def by_bin(true, pred):
    true, pred = np.asarray(true), np.asarray(pred)
    out = {}
    for lo, hi in BINS:
        m = (true >= lo) & (true < hi)
        out[label(lo, hi)] = metrics(true[m], pred[m])
    return out


def residual_slope(true, pred):
    """Slope of (prediction - true) on the true magnitude: 0 would be no trend; negative = the larger the event, the lower the estimate."""
    true, e = np.asarray(true), np.asarray(pred) - np.asarray(true)
    if len(true) < 3:
        return None
    slope, intercept = np.polyfit(true, e, 1)
    return {"slope": float(slope), "intercept": float(intercept), "correlation": float(np.corrcoef(true, e)[0, 1])}


def alerts(true, pred):
    true, pred = np.asarray(true), np.asarray(pred)
    big, alert = true >= ALERT, pred >= ALERT
    return {"events_m4_or_more": int(big.sum()), "alerted": int(alert.sum()), "hits": int((big & alert).sum()),
            "misses": int((big & ~alert).sum()), "false_alarms": int((~big & alert).sum())}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--tag", required=True)
    ap.add_argument("--model-out", default=os.path.join(ROOT, "conf", "models", "eew_magnitude.v1.json"))
    ap.add_argument("--results-out", default=None)
    a = ap.parse_args()
    rows_dir = os.path.join(ROOT, "out", "p6c", f"rows-{a.tag}")
    results_out = a.results_out or os.path.join(ROOT, "docs", "results", f"p6c-uc4-training-{a.tag}.json")
    if os.path.exists(a.model_out):
        raise SystemExit(f"{a.model_out} exists: not overwritten")
    report = json.load(open(os.path.join(rows_dir, "report.json"), encoding="utf-8"))
    fit1 = read_result(os.path.join(ROOT, "out", "logs", f"p6c_{a.tag}_fit_fit1_out.txt"))
    fit2 = read_result(os.path.join(ROOT, "out", "logs", f"p6c_{a.tag}_fit_fit2_out.txt"))
    rows = [json.loads(line) for line in open(os.path.join(rows_dir, "rows.jsonl"), encoding="utf-8")]
    train = sorted((r for r in rows if r["usable"] and r["split"] == "train"), key=lambda r: r["candidate_id"])
    valid = sorted((r for r in rows if r["usable"] and r["split"] == "valid"), key=lambda r: r["candidate_id"])
    checks = {}

    # determinism of the two fits
    same_coef = fit1["coefficients"] == fit2["coefficients"] and fit1["intercept"] == fit2["intercept"]
    same_pred = fit1["predictions"] == fit2["predictions"]
    checks["determinism"] = {
        "coefficients_bit_identical": same_coef, "intercept_bit_identical": fit1["intercept"] == fit2["intercept"],
        "predictions_identical": same_pred,
        "max_abs_coefficient_difference": float(max(abs(x - y) for x, y in zip(fit1["coefficients"] + [fit1["intercept"]], fit2["coefficients"] + [fit2["intercept"]]))),
        "fit1_seconds": fit1["seconds"], "fit2_seconds": fit2["seconds"]}

    # row counts against the builder's report
    checks["row_counts"] = {"spark_counts": fit1["counts"], "builder_usable_train": report["rows_usable_train"], "builder_usable_valid": report["rows_usable_valid"],
                            "host_train": len(train), "host_valid": len(valid),
                            "equal": fit1["counts"].get("train/true") == len(train) == report["rows_usable_train"]
                            and fit1["counts"].get("valid/true") == len(valid) == report["rows_usable_valid"]}

    # NumPy closed form on the same rows
    X = np.array([[1.0] + [r[f] for f in FEATURES] for r in train])
    y = np.array([r["magnitude"] for r in train])
    lstsq = np.linalg.lstsq(X, y, rcond=None)[0]
    normal = np.linalg.solve(X.T @ X, X.T @ y)
    spark = np.array([fit1["intercept"]] + fit1["coefficients"])
    checks["closed_form"] = {"numpy_lstsq": lstsq.tolist(), "numpy_normal_equations": normal.tolist(), "spark": spark.tolist(),
                             "max_abs_difference_lstsq": float(np.max(np.abs(lstsq - spark))),
                             "max_abs_difference_normal": float(np.max(np.abs(normal - spark))),
                             "max_relative_difference_lstsq": float(np.max(np.abs(lstsq - spark) / np.abs(lstsq))),
                             "condition_number_of_X": float(np.linalg.cond(X))}

    # the model file (the same JSON that scores everywhere)
    train_ranges = {f: [min(r[f] for r in train), max(r[f] for r in train)] for f in FEATURES}
    head = subprocess.run(["git", "-C", ROOT, "rev-parse", "--short", "HEAD"], capture_output=True, text=True).stdout.strip()
    dirty = bool(subprocess.run(["git", "-C", ROOT, "status", "--porcelain"], capture_output=True, text=True).stdout.strip())
    model = {
        "model_name": "eew_magnitude", "model_version": "v1", "type": "linear", "feature_version": "f1", "features": FEATURES,
        "coefficients": fit1["coefficients"], "intercept": fit1["intercept"],
        "training": {
            "method": "ordinary least squares, Spark MLlib LinearRegression (regParam 0, elasticNetParam 0, normal equations, no scaling)",
            "spark_version": fit1["spark_version"], "label": "catalog magnitude of the event whose P picks confirm the three member triggers (+-1 s)",
            "train_years": report["train_years"], "validation_years": report["valid_years"], "no_2019_data": True,
            "rows_train": len(train), "rows_validation": len(valid),
            "events_train": len({r["event_id"] for r in train}), "events_validation": len({r["event_id"] for r in valid}),
            "train_magnitude_range": [min(r["magnitude"] for r in train), max(r["magnitude"] for r in train)],
            "train_feature_ranges": train_ranges, "alert_magnitude": ALERT,
            "source_commit": f"{head}{'-dirty' if dirty else ''}", "rows_sha256": sha256(os.path.join(rows_dir, "rows.jsonl")),
            "builder": "src/replay/uc4_training_rows.py", "fit_job": "src/jobs/uc4_train.py",
            "note": "Trained on M2.5-M4.45 events within 100 km of the M7.1 epicentre; larger events are an extrapolation and are expected to be underestimated."}}
    mlplatform.validate(model)

    # Spark's predictions against the scoring function, on every row
    worst = 0.0
    for name, ref in (("train", train), ("valid", valid)):
        got = {r["candidate_id"]: r for r in fit1["predictions"][name]}
        if sorted(got) != [r["candidate_id"] for r in ref]:
            raise SystemExit(f"{name}: Spark's rows differ from the host's rows")
        for r in ref:
            worst = max(worst, abs(mlplatform.score(model, {f: r[f] for f in FEATURES}) - got[r["candidate_id"]]["prediction"]))
    checks["spark_predictions_against_mlplatform_score"] = {"rows_compared": len(train) + len(valid), "max_abs_difference": worst}

    # metrics: predictions from the scoring function (equal to Spark's within the difference above)
    pred_train = [mlplatform.score(model, {f: r[f] for f in FEATURES}) for r in train]
    pred_valid = [mlplatform.score(model, {f: r[f] for f in FEATURES}) for r in valid]
    y_train, y_valid = [r["magnitude"] for r in train], [r["magnitude"] for r in valid]
    mean_train = float(np.mean(y_train))
    metrics_out = {
        "validation_2018": {**metrics(y_valid, pred_valid), "by_magnitude_bin": by_bin(y_valid, pred_valid),
                            "residual_against_magnitude": residual_slope(y_valid, pred_valid), "alerts_at_4.0_on_rows": alerts(y_valid, pred_valid),
                            "constant_baseline_train_mean": {"value": mean_train, **metrics(y_valid, [mean_train] * len(y_valid))}},
        "training_2010_2017": {**metrics(y_train, pred_train), "by_magnitude_bin": by_bin(y_train, pred_train),
                               "residual_against_magnitude": residual_slope(y_train, pred_train), "alerts_at_4.0_on_rows": alerts(y_train, pred_train),
                               "constant_baseline_train_mean": {"value": mean_train, **metrics(y_train, [mean_train] * len(y_train))}},
        "spark_training_summary": fit1["training_summary"]}
    validation_rows = [{"candidate_id": r["candidate_id"], "event_id": r["event_id"], "magnitude": r["magnitude"], "prediction": p,
                        "error": p - r["magnitude"]} for r, p in zip(valid, pred_valid)]

    result = {
        "tag": a.tag, "source_commit": model["training"]["source_commit"], "rows_dir": f"out/p6c/rows-{a.tag}", "spike": f"/spike/phase6/p6c-{a.tag}",
        "fits": [fit1["run_id"], fit2["run_id"]], "model_file": "conf/models/eew_magnitude.v1.json",
        "row_counts": {"index_events": report["index_events"], "index_windows_ok": report["index_windows_ok"], "windows_ok_by_year": report["windows_ok_by_year"],
                       "clusters": report["clusters"], "trigger_on": report["trigger_on"], "feature_records_by_status": report["feature_records_by_status"],
                       "candidates_preliminary": report["candidates_preliminary"], "uc4_unscored": report["uc4_unscored"],
                       "candidates_with_three_valid_windows": report["candidates_with_three_valid_windows"], "excluded_by_reason": report["excluded_by_reason"],
                       "rows_usable": report["rows_usable"], "rows_usable_train": report["rows_usable_train"], "rows_usable_valid": report["rows_usable_valid"],
                       "rows_usable_by_year_and_bin": report["rows_usable_by_year_and_bin"], "events_with_a_usable_row": report["events_with_a_usable_row"],
                       "events_without_a_row_by_reason": report["events_without_a_row_by_reason"], "rows_per_event": report["rows_per_event"],
                       "train_magnitude_min_max": report["train_magnitude_min_max"], "valid_magnitude_min_max": report["valid_magnitude_min_max"]},
        "builder_checks": {"feature_parity_with_unchunked_trace": report["feature_parity_with_unchunked_trace"],
                           "same_station_overlapping_window_pairs": report["same_station_overlapping_window_pairs"],
                           "rounding_differences_at_a_join": report["station_streams_with_a_one_sample_rounding_difference_at_a_join"],
                           "streams_off_by_more_than_the_joins": report["station_streams_where_samples_fed_differ_from_the_union_by_more_than_the_joins"],
                           "builder_seconds": report["seconds"]},
        "checks": checks, "model": {k: model[k] for k in ("model_name", "model_version", "features", "coefficients", "intercept")},
        "train_feature_ranges": train_ranges, "metrics": metrics_out, "validation_rows": validation_rows,
        "variants_compared": "none: one model (the course reference), nothing chosen on 2018"}
    ok = (checks["determinism"]["coefficients_bit_identical"] and checks["determinism"]["predictions_identical"] and checks["row_counts"]["equal"]
          and checks["closed_form"]["max_abs_difference_lstsq"] <= 1e-9 and checks["spark_predictions_against_mlplatform_score"]["max_abs_difference"] <= 1e-9)
    result["all_checks_pass"] = bool(ok)
    os.makedirs(os.path.dirname(results_out), exist_ok=True)
    with open(results_out, "w", encoding="utf-8", newline="\n") as f:
        json.dump(result, f, indent=1)
        f.write("\n")
    if ok:
        text = json.dumps(model, indent=2) + "\n"
        with open(a.model_out, "w", encoding="utf-8", newline="\n") as f:
            f.write(text)
        result["model_sha256"] = sha256(a.model_out)
        with open(results_out, "w", encoding="utf-8", newline="\n") as f:
            json.dump(result, f, indent=1)
            f.write("\n")
    print(json.dumps({k: result[k] for k in ("checks", "model", "metrics", "all_checks_pass")}, indent=1))
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
