"""Host checks, model choice, metrics and the model file of Phase 5c, for one parameter set (lit = conf/uc3.v1.json, 5a = the Phase 5a values).

  python -B scripts/p5c_evaluate.py --set lit --tag c1 --export out/export/p5c-lit-c1/bounded \\
      --train-log out/logs/p5c_c1_train_lit_train_out.txt --out docs/results/p5c-metrics-lit-p5c-fit-lit-c1.json

Inputs: the training rows of the features run (Parquet, exported from HDFS) and the line P5C_RESULT of the fit run (the candidate models
of the MLlib fit on 2001-2017). Nothing is read from 2019 for any choice.
Checks (all must hold; exit code 0 only then):
  1. the training rows: one feature row per (cell, slot) for 2001-01-01..2019-12-31 18:00 (140 x 27,756), no duplicates, every row labelled
  2. the features of 50 random slots (all 140 cells) equal a recomputation from the raw rows that keeps no state (check_uc3_core.Oracle),
     relative difference <= 1e-12; the base rate too
  3. every label equals the course scorer's rule on the final catalog (scorer.labels): 0 mismatches over all rows
  4. the probabilities Spark gives to a sample of validation rows equal mlplatform.score of the model JSON to 1e-9 (the transforms and
     the scaling of the model file are the ones MLlib was fitted with), and the features of the sample equal the exported rows
Then: every candidate is scored on 2018 with mlplatform.score; the one with the lowest log loss on 2018 is kept (nothing is looked up on
2019 for this choice); metrics on 2018 and 2019 (Brier, Brier skill against the base rate of the `baseline` column, log loss, AUC,
10-bin reliability table, positives, zero base rates); the model file conf/models/forecast_m3_7d.<version>.json with its training metadata."""
import argparse
import dataclasses
import json
import os
import random
import subprocess
import sys
import time
from datetime import datetime, timezone

import numpy as np
import pyarrow.dataset as ds

sys.dont_write_bytecode = True
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "scripts"))
import check_uc3_core as core_check  # noqa: E402  (puts src, the course scorer and the helpers on sys.path)
from seismic import mlplatform, uc3, uc3_metrics, uc3_model  # noqa: E402

scorer = core_check.scorer
MS = core_check.MS
DATA = core_check.DATA
KEYS = ["entity_id", "event_ms"]
SETS = {"lit": {"version": "v1", "overrides": None, "mmin": 0.0, "pc": 0.0},
        "5a": {"version": "v1-5a", "overrides": {"max_mag_min_magnitude": 1.5, "pseudo_count": 0.5}, "mmin": 1.5, "pc": 0.5}}
NAME = "forecast_m3_7d"


def text(path: str) -> str:
    raw = open(path, "rb").read()
    return (raw.decode("utf-16") if raw[:2] in (b"\xff\xfe", b"\xfe\xff") else raw.decode("utf-8", errors="replace")).replace("\x00", "")


def result_of(log_path: str) -> dict:
    lines = [ln for ln in text(log_path).splitlines() if ln.startswith("P5C_RESULT ")]
    if len(lines) != 1:
        sys.exit(f"{log_path}: {len(lines)} lines P5C_RESULT")
    return json.loads(lines[0][len("P5C_RESULT "):])


def load_table(directory: str) -> dict:
    """A training table as numpy arrays by column (no pandas in the project's environment)."""
    t = ds.dataset(directory, format="parquet", partitioning="hive").to_table().drop_columns(["ym"])
    return {name: t.column(name).to_numpy(zero_copy_only=False) for name in t.column_names}


STRIDE = 4_000_000_000_000        # key = cell code * STRIDE + event_ms (event_ms < 4e12 until the year 2096)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--set", choices=sorted(SETS), required=True)
    ap.add_argument("--tag", required=True)
    ap.add_argument("--export", required=True, help="out/export/p5c-<set>-<tag>/bounded")
    ap.add_argument("--train-log", required=True)
    ap.add_argument("--out", required=True, help="the metrics JSON under docs/results")
    ap.add_argument("--models-dir", default=os.path.join(ROOT, "conf", "models"))
    ap.add_argument("--slots", type=int, default=50)
    ap.add_argument("--seed", type=int, default=11)
    a = ap.parse_args()
    cfg = SETS[a.set]
    t_begin = time.time()
    feat_run, fit_run = f"p5c-feat-{a.set}-{a.tag}", f"p5c-fit-{a.set}-{a.tag}"
    topic = f"p5.catalog-{a.tag}.feed"
    checks = {}

    def check(name, ok, detail):
        checks[name] = {"ok": bool(ok), "detail": detail}
        print(("PASS " if ok else "FAIL ") + name, flush=True)

    fit = result_of(a.train_log)
    assert fit["run_id"] == fit_run, (fit["run_id"], fit_run)
    raw = json.load(open(os.path.join(ROOT, "conf", "uc3.v1.json"), encoding="utf-8"))
    raw["uc3"]["regions_geojson"] = os.path.join(DATA, "regions.geojson")
    cells = uc3.load_cells(raw["uc3"]["regions_geojson"])
    feature_params = dataclasses.asdict(dataclasses.replace(uc3.Params.from_config(raw, "trainset", cells=cells, overrides=cfg["overrides"]),
                                                            cells=(), models=()))
    feature_params = {k: feature_params[k] for k in ("count_min_magnitude", "max_mag_min_magnitude", "pseudo_count", "feature_version")}

    # ---- 1. the training rows
    feat = load_table(os.path.join(a.export, "uc3_train_features"))
    lab = load_table(os.path.join(a.export, "uc3_train_labels"))
    code = {c: i for i, (c, _) in enumerate(cells)}
    keyf = np.array([code[c] for c in feat["entity_id"]], dtype=np.int64) * STRIDE + feat["event_ms"].astype(np.int64)
    keyl = np.array([code[c] for c in lab["entity_id"]], dtype=np.int64) * STRIDE + lab["event_ms"].astype(np.int64)
    revised = int((lab["label_version"] > 1).sum())
    order = np.lexsort((lab["label_version"], keyl))                            # by key, the last version of a key last
    keyl, last = keyl[order], np.r_[keyl[order][1:] != keyl[order][:-1], True]
    final_key, final_label = keyl[last], lab["label"][order][last].astype(np.int64)
    of = np.argsort(keyf, kind="stable")
    keyf = keyf[of]
    rows = {name: values[of] for name, values in feat.items()}
    rows["key"] = keyf
    slots = list(range(MS("2001-01-01T00:00:00Z"), MS("2019-12-31T18:00:00Z") + 1, 6 * uc3.HOUR))
    expected = len(slots) * len(cells)
    unique = len(np.unique(keyf)) == len(keyf)
    aligned = len(final_key) == len(keyf) and bool((final_key == keyf).all())      # every row labelled once, no label without a row
    rows["label"] = final_label if aligned else np.zeros(len(keyf), dtype=np.int64)
    rows["cell"] = keyf // STRIDE
    rows["event_ms"] = keyf % STRIDE
    check("training rows: one feature row per (cell, slot) 2001-01-01..2019-12-31 18:00, no duplicates, every row labelled",
          len(keyf) == expected and unique and aligned and set(np.unique(rows["event_ms"]).tolist()) == set(slots)
          and set(np.unique(rows["cell"]).tolist()) == set(range(len(cells))),
          {"feature_rows": len(keyf), "expected": expected, "slots": len(slots), "label_records": int(len(lab["label"])),
           "labels_revised_after_the_first_decision": revised})
    if not (aligned and unique):
        sys.exit("the training rows are not one per (cell, slot) with one label each: stop")
    cell_of = np.array([c for c, _ in cells])

    # ---- 2. the features against the stateless oracle on random slots
    oracle = core_check.Oracle(cells)
    picked = sorted(random.Random(a.seed).sample(slots, a.slots))
    worst, compared = 0.0, 0
    for t in picked:
        want = oracle.at(t, cfg["mmin"], cfg["pc"])
        at = np.flatnonzero(rows["event_ms"] == t)
        if len(at) != len(cells):
            sys.exit(f"slot {t} has {len(at)} rows")
        for i in range(len(cells)):
            r = at[rows["cell"][at] == i][0]
            for k in uc3.FEATURES + ("baseline",):
                w, g = float(want[k][i]), float(rows["baseline" if k == "baseline" else f"f_{k}"][r])
                worst = max(worst, abs(w - g) / max(1.0, abs(w)))
            compared += 1
    check(f"features and base rate of {a.slots} random slots x 140 cells equal the stateless oracle (relative difference <= 1e-12)",
          worst <= 1e-12 and compared == a.slots * 140, {"slots": a.slots, "cell_slots": compared, "max_relative_difference": worst, "seed": a.seed,
                                                       "first_slot": datetime.fromtimestamp(picked[0] / 1000, timezone.utc).isoformat(),
                                                       "last_slot": datetime.fromtimestamp(picked[-1] / 1000, timezone.utc).isoformat()})

    # ---- 3. the labels against the course scorer's rule
    by_cell = scorer.labels(scorer.final_catalog(DATA), None)
    mismatches = positives = 0
    t_all, y_all, c_all = rows["event_ms"], rows["label"], rows["cell"]
    for i, (cell, _) in enumerate(cells):
        g = np.flatnonzero(c_all == i)
        origins = np.sort(np.array(by_cell.get(cell, []), dtype=np.int64))
        t = t_all[g]
        y = np.zeros(len(t), dtype=np.int64)
        if len(origins):
            first = np.searchsorted(origins, t, side="right")                   # first origin after t
            y = ((first < len(origins)) & (origins[np.minimum(first, len(origins) - 1)] <= t + 7 * uc3.DAY)).astype(np.int64)
        mismatches += int((y != y_all[g]).sum())
        positives += int(y.sum())
    check("labels equal scorer.labels on the final catalog: 0 mismatches over all training, validation and test rows",
          mismatches == 0 and positives == int(y_all.sum()), {"pairs": len(y_all), "mismatches": mismatches, "positives": positives})

    # ---- the three periods
    bounds = {k: (MS(v[0] + "T00:00:00Z"), MS(v[1] + "T00:00:00Z")) for k, v in uc3_model.SPLIT.items()}
    part = {k: {name: values[(rows["event_ms"] >= lo) & (rows["event_ms"] < hi)] for name, values in rows.items()}
            for k, (lo, hi) in bounds.items()}
    counts = {k: {"rows": int(len(v["label"])), "positives": int(v["label"].sum())} for k, v in part.items()}
    spark_counts = fit["counts"]
    check("row and positive counts of the three periods equal those the fit job saw",
          all(counts[k]["rows"] == spark_counts[f"{k}_rows"] and counts[k]["positives"] == spark_counts[f"{k}_positives"]
              and spark_counts[f"{k}_unlabelled"] == 0 for k in part), {"host": counts, "spark": spark_counts})

    # ---- candidates: Spark's probabilities against mlplatform.score, then the choice on 2018
    mean, std = fit["scaling"]["mean"], fit["scaling"]["std"]
    models = [uc3_model.model_json(NAME, f"cand-{c['regParam']:g}", raw["feature_version"], c["coefficients"], c["intercept"], mean, std, {})
              for c in fit["candidates"]]
    sample = fit["validation_sample"]
    at_key = lambda k: int(np.searchsorted(rows["key"], code[k[0]] * STRIDE + k[1]))
    sample_same = all(rows["key"][at_key(k)] == code[k[0]] * STRIDE + k[1] and all(float(rows[f"f_{n}"][at_key(k)]) == f[n] for n in uc3.FEATURES)
                      for k, f in zip(sample["keys"], sample["features"]))
    gap = max(abs(mlplatform.score(m, f) - p) for m, probs in zip(models, sample["spark_probability"]) for f, p in zip(sample["features"], probs))
    check("Spark's probabilities for a sample of validation rows equal mlplatform.score of the model JSON (<= 1e-9), on the same exported features",
          sample_same and gap <= 1e-9 and len(sample["keys"]) > 100,
          {"sample_rows": len(sample["keys"]), "candidates": len(models), "max_abs_difference": gap, "features_equal_exported_rows": sample_same})

    def predict(model, frame):
        columns = {n: frame[f"f_{n}"] for n in uc3.FEATURES}
        return np.array([mlplatform.score(model, {n: columns[n][i] for n in uc3.FEATURES}) for i in range(len(frame["label"]))])

    val, test = part["validation"], part["test"]
    y_val, b_val = val["label"], val["baseline"]
    candidates = []
    for c, m in zip(fit["candidates"], models):
        p = predict(m, val)
        s = uc3_metrics.summary(p, y_val, b_val)
        candidates.append({"regParam": c["regParam"], "iterations": c["iterations"], "fit_seconds": c["fit_seconds"],
                           "validation": {k: s[k] for k in ("brier", "brier_skill", "log_loss", "auc")}})
        print(f"  regParam {c['regParam']:g}: 2018 log loss {s['log_loss']:.6f} brier {s['brier']:.6f} auc {s['auc']:.4f}", flush=True)
    best = min(range(len(candidates)), key=lambda i: (candidates[i]["validation"]["log_loss"], candidates[i]["regParam"]))
    chosen, chosen_fit = models[best], fit["candidates"][best]
    p_val, p_test = predict(chosen, val), predict(chosen, test)
    metrics = {"validation_2018": uc3_metrics.summary(p_val, y_val, b_val),
               "test_2019": uc3_metrics.summary(p_test, test["label"], test["baseline"])}
    zero = {"validation_2018": uc3_metrics.zero_base_rate(b_val, cell_of[val["cell"]], val["event_ms"]),
            "test_2019": uc3_metrics.zero_base_rate(test["baseline"], cell_of[test["cell"]], test["event_ms"])}

    # ---- the model file
    reg = chosen_fit["regParam"]
    commit = subprocess.run(["git", "-C", ROOT, "rev-parse", "--short", "HEAD"], capture_output=True, text=True).stdout.strip()
    dirty = bool(subprocess.run(["git", "-C", ROOT, "status", "--porcelain"], capture_output=True, text=True).stdout.strip())
    training = {"purpose": "P(M >= 3 in a cell within 7 days) per 0.5 degree cell and 6-hourly slot (UC3)",
                "estimator": {**uc3_model.ESTIMATOR, "regParam": reg, "iterations": chosen_fit["iterations"]},
                "data_ranges": {"train": uc3_model.SPLIT["train"], "validation": uc3_model.SPLIT["validation"], "test_not_used_for_fitting": uc3_model.SPLIT["test"],
                                "slot_hours_utc": [0, 6, 12, 18]},
                "rows": counts, "feature_params": feature_params, "features": list(uc3.FEATURES), "transforms": uc3_model.transform_names(),
                "params_hash": uc3_model.params_hash(feature_params, reg), "spark_version": fit["spark_version"],
                "regularization_choice": {"grid": list(uc3_model.REG_GRID), "rule": "lowest log loss on 2018 (validation); 2019 not used",
                                          "validation_log_loss": {f"{c['regParam']:g}": c["validation"]["log_loss"] for c in candidates}},
                "runs": {"topic": topic, "training_rows": feat_run, "fit": fit_run}, "code_commit": commit + ("-dirty" if dirty else ""),
                "created_utc": fit["created_utc"]}
    model = uc3_model.model_json(NAME, cfg["version"], raw["feature_version"], chosen_fit["coefficients"], chosen_fit["intercept"], mean, std, training)
    model_path = os.path.join(a.models_dir, f"{NAME}.{cfg['version']}.json")
    if os.path.exists(model_path):
        sys.exit(f"{model_path} exists: not overwritten")
    ok = all(c["ok"] for c in checks.values())
    result = {"ok": ok, "run_ids": {"topic": topic, "training_rows": feat_run, "fit": fit_run}, "parameter_set": a.set, "feature_params": feature_params,
              "model": {"file": os.path.relpath(model_path, ROOT).replace(os.sep, "/"), "model_name": NAME, "model_version": cfg["version"],
                        "params_hash": training["params_hash"], "regParam": reg, "coefficients": dict(zip(uc3.FEATURES, chosen_fit["coefficients"])),
                        "intercept": chosen_fit["intercept"], "scaling_mean": dict(zip(uc3.FEATURES, mean)), "scaling_std": dict(zip(uc3.FEATURES, std))},
              "periods": {k: {"range": uc3_model.SPLIT[k], **counts[k]} for k in counts},
              "candidates_on_validation": candidates, "chosen_regParam": reg, "metrics": metrics, "zero_base_rate": zero, "checks": checks,
              "seconds": round(time.time() - t_begin, 1)}
    if ok:
        with open(model_path, "w", encoding="utf-8", newline="\n") as f:
            f.write(json.dumps(model, indent=1) + "\n")
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        f.write(json.dumps(result, indent=1) + "\n")
    print(json.dumps({k: result[k] for k in ("ok", "chosen_regParam")}), flush=True)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
