"""Phase 7k, Experiment 3 (ROADMAP: reprocessing with v2): v1 against v2 from the baseline export, the exports of the two v2 runs and the course scorer (nothing is rerun on the
cluster, nothing is written to /seismic).

  python -B scripts/p7k_report.py --tag a --score --out docs/results/p7k-reprocessing-v2.json

Baseline v1: run p7-exp1b-0706-live of Experiment 1 (export out/export/p7g-p7-exp1c, read only). v2 runs (scripts/p7k.ps1): p7k-<tag>-v2 (rules v2 + eew_magnitude v2) and p7k-<tag>-r2 (rules v2 +
eew_magnitude v1). Per run the course scorer (UC1, UC2, UC4, window 2019-07-06), the UC4 figures that the scorer does not print (error at M>=4, by magnitude bin, the large events, alerts),
the rows of all tables against the baseline and against the other v2 run (run id, wall-clock columns, rule_version, model_version and the new field left out), and the course
reconcile tool with the baseline as the first run."""
from __future__ import annotations

import argparse
import json
import os
import shutil
import statistics
import subprocess
import sys
import time

sys.dont_write_bytecode = True
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "scripts"))
sys.path.insert(0, os.path.join(ROOT, "src", "replay"))
ASSETS = os.path.join(ROOT, "course-assets-v1", "data")
SCORER_DIR = os.path.join(ROOT, "course-assets-v1", "scorer")
EXPORT = os.path.join(ROOT, "out", "export")
OUT = os.path.join(ROOT, "out", "p7k")
BASE_EXPORT = os.path.join(EXPORT, "p7g-p7-exp1c", "seismic")
BASE_RUN = "p7-exp1b-0706-live"
WINDOW = ("2019-07-06T00:00:00Z", "2019-07-07T00:00:00Z")
TABLES = ("triggers_avro", "station_health_avro", "candidates_avro", "candidate_transitions_avro", "uc4_features", "predictions_avro", "uc4_unscored", "late_triggers")
MAY_BE_EMPTY = ("uc4_unscored", "late_triggers")
V2_RULES_AFFECTED = ("triggers_avro", "candidates_avro", "candidate_transitions_avro", "uc4_features", "predictions_avro", "uc4_unscored", "late_triggers")
DROP_KEYS = ("run_id", "rule_version", "model_version", "calibration")
BINS = ((2.5, 3.0), (3.0, 3.5), (3.5, 4.0), (4.0, 5.0), (5.0, 99.0))


# ---------------------------------------------------------------------------------------------------------------------- pure helpers
def compared(key: str) -> bool:
    return key not in DROP_KEYS and not key.endswith("_wall_ms") and not key.endswith("_ts")


def canonical(rows: list, run: str, extra_drop: tuple = ()) -> list:
    return sorted(json.dumps({k: v for k, v in r.items() if compared(k) and k not in extra_drop}, sort_keys=True, default=str) for r in rows if r.get("run_id") == run)


def table_diff(a_rows: list, a_run: str, b_rows: list, b_run: str, extra_drop: tuple = ()) -> dict:
    a, b = canonical(a_rows, a_run, extra_drop), canonical(b_rows, b_run, extra_drop)
    return {"a": len(a), "b": len(b), "equal": a == b, "only_a": len(set(a) - set(b)), "only_b": len(set(b) - set(a))}


def prediction_diff(a_rows: list, a_run: str, b_rows: list, b_run: str) -> dict:
    """Predictions of two runs over the same candidates: which columns differ. Keyed by entity_id."""
    a = {r["entity_id"]: r for r in a_rows if r.get("run_id") == a_run}
    b = {r["entity_id"]: r for r in b_rows if r.get("run_id") == b_run}
    common = sorted(set(a) & set(b))
    changed = {"prediction": 0, "alerted": 0, "other_columns": 0}
    for e in common:
        x, y = a[e], b[e]
        changed["prediction"] += x["prediction"] != y["prediction"]
        changed["alerted"] += bool(x.get("alerted")) != bool(y.get("alerted"))
        keys = [k for k in x if compared(k) and k not in ("prediction", "alerted") and k in y]
        changed["other_columns"] += any(x[k] != y[k] for k in keys)
    return {"entities_a": len(a), "entities_b": len(b), "common": len(common), "only_a": len(set(a) - set(b)), "only_b": len(set(b) - set(a)), "changed_rows": changed}


def by_bin(pairs: list) -> list:
    """pairs of (catalog magnitude, estimate): per bin n, MAE and bias (estimate - magnitude)."""
    out = []
    for lo, hi in BINS:
        e = [p - m for m, p in pairs if lo <= m < hi]
        out.append({"bin": f"{lo}-{hi}" if hi < 99 else f"{lo}+", "n": len(e), "mae": sum(map(abs, e)) / len(e) if e else None, "bias": sum(e) / len(e) if e else None})
    return out


def summary(xs: list) -> dict:
    return {"n": len(xs), "min": min(xs), "median": statistics.median(xs), "max": max(xs)} if xs else {"n": 0}


def uc4_figures(preds: list, matches: dict, cands: dict, catalog: dict, t0: int, t1: int) -> dict:
    """What the scorer does not print: per run, from its predictions, the scorer's own matches and the final catalog."""
    pairs, alerted, true_alert, false_alert = [], 0, 0, 0
    big = {}
    for r in preds:
        e = matches.get(r["entity_id"])
        if e:
            pairs.append((catalog[e]["magnitude"], r["prediction"]))
            if catalog[e]["magnitude"] >= 5.0:
                big.setdefault(e, []).append(r)
        if r.get("alerted"):
            alerted += 1
            if e and catalog[e]["magnitude"] >= 4.0 and cands.get(r["entity_id"], {}).get("state") != "DISCARDED":
                true_alert += 1
            else:
                false_alert += 1
    m4 = [(m, p) for m, p in pairs if m >= 4.0]
    events = {}
    for e, rows in sorted(big.items(), key=lambda kv: -catalog[kv[0]]["magnitude"]):
        events[f"M{catalog[e]['magnitude']} {e}"] = {"predictions": summary([r["prediction"] for r in rows]), "alerted": sum(bool(r.get("alerted")) for r in rows),
                                                  "bias_median": statistics.median([r["prediction"] - catalog[e]["magnitude"] for r in rows])}
    return {"predictions": len(preds), "matched": len(pairs), "mae_matched": sum(abs(p - m) for m, p in pairs) / len(pairs) if pairs else None,
            "m4_matched": len(m4), "mae_m4": sum(abs(p - m) for m, p in m4) / len(m4) if m4 else None, "bias_m4": sum(p - m for m, p in m4) / len(m4) if m4 else None,
            "bins": by_bin(pairs), "alerted_rows": alerted, "alerted_true_rows": true_alert, "alerted_false_rows": false_alert,
            "estimate_ge_4_rows": sum(r["prediction"] >= 4.0 for r in preds), "events_m5_plus": events}


# ---------------------------------------------------------------------------------------------------------------------- host work
def load_scorer():
    sys.path.insert(0, SCORER_DIR)
    import scorer
    return scorer


def run_scorer(export: str, run: str, out: str) -> dict:
    t = time.time()
    p = subprocess.run([sys.executable, "-B", os.path.join(SCORER_DIR, "scorer.py"), "--export", export, "--assets", ASSETS, "--run-id", run, "--uc", "1,2,4", "--start", WINDOW[0], "--end", WINDOW[1]],
                       capture_output=True, text=True)
    if p.returncode != 0:
        raise SystemExit(f"scorer failed for {run}: {p.stderr[-600:]}")
    with open(out, "w", encoding="utf-8", newline="\n") as f:
        f.write(p.stdout)
    res = json.loads(p.stdout)
    res["_seconds"] = round(time.time() - t)
    return res


def figures_of(scorer, export: str, run: str, cat: dict, sta: dict) -> dict:
    t0, t1 = scorer.ms(WINDOW[0]), scorer.ms(WINDOW[1])
    _res2, cands, matches = scorer.uc2(export, ASSETS, run, t0, t1, cat, sta)
    preds = [r for r in scorer.load(export, "predictions_avro", run) if r.get("model_name") == "eew_magnitude" and t0 <= r["event_ms"] < t1]
    return uc4_figures(preds, matches, cands, cat, t0, t1)


def trigger_figures(rows: list, run: str) -> dict:
    r = [x for x in rows if x.get("run_id") == run]
    return {"rows": len(r), "on": sum(x["kind"] == "TRIGGER_ON" for x in r), "off": sum(x["kind"] == "TRIGGER_OFF" for x in r), "stations": len({x["seed_id"] for x in r})}


def candidate_figures(rows: list, run: str) -> dict:
    r = [x for x in rows if x.get("run_id") == run]
    states = {}
    for x in r:
        states[x["state"]] = states.get(x["state"], 0) + 1
    return {"rows": len(r), "states": dict(sorted(states.items()))}


def reconcile_pair(tag: str, base_run: str, run: str, run_export: str) -> dict:
    import p7g_subset
    import reconcile
    merged = os.path.join(OUT, f"_merged_{tag}_{run}")
    if os.path.exists(merged):
        shutil.rmtree(merged)
    p7g_subset.make_subset(BASE_EXPORT, [base_run], os.path.join(merged, "base", "seismic"))
    p7g_subset.make_subset(run_export, [run], os.path.join(merged, "run", "seismic"))
    rep = reconcile.reconcile(merged, base_run, run, uc4=True)
    return {"differences": rep["differences"], "equal": rep["equal"], "keys": {k: [v["live"], v["bounded"]] for k, v in rep["tables"].items()}}


def session_figures(tag: str) -> dict:
    """Peaks of the two job containers and the stack from the session sampler, the VM sampler's lowest MemAvailable, the runs' times."""
    import p7h_report as h
    out = {"runs": []}
    runs = os.path.join(OUT, f"{tag}-runs_runs.jsonl")
    samples_path = os.path.join(OUT, f"{tag}-runs_session_samples.jsonl")
    samples = [json.loads(x) for x in open(samples_path, encoding="utf-8")] if os.path.exists(samples_path) else []
    if os.path.exists(runs):
        for line in open(runs, encoding="utf-8"):
            r = json.loads(line)
            window = [s for s in samples if r["start"] <= s["t"] <= r["end"]]
            out["runs"].append({**{k: r[k] for k in ("run", "run_id", "model", "seconds", "uc1_caught_up_s", "messages") if k in r},
                                "uc1": h.memory_figures(window, r["uc1_container"]), "uc2_uc4": h.memory_figures(window, r["uc4_container"])})
    vm_path = os.path.join(OUT, f"{tag}-runs_vm_samples.jsonl")
    if os.path.exists(vm_path):
        vm = [json.loads(x) for x in open(vm_path, encoding="utf-8")]
        out["vm"] = h.cpu_figures(vm)
        avail = [s["mem_available_mib"] for s in vm if "mem_available_mib" in s]
        out["vm"]["mem_available_min_mib"] = min(avail) if avail else None
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--tag", default="a")
    ap.add_argument("--score", action="store_true", help="run the course scorer for the v2 runs (host time, minutes per run id); otherwise the scorer files out/p7k/scorer_<run>.json are read")
    ap.add_argument("--out", required=True)
    a = ap.parse_args(argv)
    import p7h_report as h
    run_export = os.path.join(EXPORT, f"p7k-{a.tag}", "seismic")
    runs = {"v2": f"p7k-{a.tag}-v2", "r2": f"p7k-{a.tag}-r2"}
    scorer = load_scorer()
    cat, sta = scorer.final_catalog(ASSETS), scorer.stations(ASSETS)
    result = {"baseline": {"run_id": BASE_RUN, "export": os.path.relpath(BASE_EXPORT, ROOT)}, "runs": {}, "window": list(WINDOW)}
    score_of = {}
    with open(os.path.join(ROOT, "out", "p7g", "d-scorer_p7-exp1b-0706-live.json"), encoding="utf-8") as f:
        score_of[BASE_RUN] = json.load(f)
    for name, run in runs.items():
        path = os.path.join(OUT, f"scorer_{run}.json")
        if a.score or not os.path.exists(path):
            score_of[run] = run_scorer(run_export, run, path)
        else:
            score_of[run] = json.load(open(path, encoding="utf-8"))
    exports = {BASE_RUN: BASE_EXPORT, **{r: run_export for r in runs.values()}}
    tables = {run: {t: h.load_table(exports[run], t) for t in TABLES} for run in exports}
    figs = {run: figures_of(scorer, exports[run], run, cat, sta) for run in exports}
    result["scorer"] = {run: {k: v for k, v in s.items() if k in ("uc1", "station_health", "uc2", "uc4", "_seconds")} for run, s in score_of.items()}
    result["uc4_figures"] = figs
    result["triggers"] = {run: trigger_figures(tables[run]["triggers_avro"], run) for run in exports}
    result["candidates"] = {run: candidate_figures(tables[run]["candidates_avro"], run) for run in exports}
    result["table_rows"] = {run: {t: sum(1 for x in tables[run][t] if x.get("run_id") == run) for t in TABLES} for run in exports}

    def compare(x: str, y: str) -> dict:
        res = {t: table_diff(tables[x][t], x, tables[y][t], y) for t in TABLES}
        res["predictions_by_entity"] = prediction_diff(tables[x]["predictions_avro"], x, tables[y]["predictions_avro"], y)
        res["tables_equal"] = [t for t in TABLES if res[t]["equal"]]
        res["tables_different"] = [t for t in TABLES if not res[t]["equal"]]
        return res
    result["against_baseline"] = {name: compare(BASE_RUN, run) for name, run in runs.items()}
    result["v2_against_r2"] = compare(runs["r2"], runs["v2"])
    result["checks"] = {
        "station_health_equal_to_baseline": {name: result["against_baseline"][name]["station_health_avro"]["equal"] for name in runs},
        "only_rule_affected_tables_differ": {name: set(result["against_baseline"][name]["tables_different"]) <= set(V2_RULES_AFFECTED) for name in runs},
        "model_effect_only_predictions": result["v2_against_r2"]["tables_different"] == ["predictions_avro"] or result["v2_against_r2"]["tables_different"] == [],
        "rule_version_in_v2_rows": {name: sorted({x.get("rule_version") for t in ("triggers_avro", "candidates_avro") for x in tables[run][t] if x.get("run_id") == run}) for name, run in runs.items()},
        "model_versions_in_predictions": {name: sorted({x.get("model_version") for x in tables[run]["predictions_avro"] if x.get("run_id") == run}) for name, run in runs.items()},
        "calibration_values": {name: sorted({str(x.get("calibration", "<absent>")) for x in tables[run]["predictions_avro"] if x.get("run_id") == run}) for name, run in runs.items()},
    }
    result["reconcile_course_tool"] = {name: reconcile_pair(a.tag, BASE_RUN, run, run_export) for name, run in runs.items()}
    result["reconcile_v2_against_r2"] = None
    try:
        import p7g_subset
        import reconcile
        merged = os.path.join(OUT, f"_merged_{a.tag}_v2r2")
        if os.path.exists(merged):
            shutil.rmtree(merged)
        p7g_subset.make_subset(run_export, [runs["r2"]], os.path.join(merged, "base", "seismic"))
        p7g_subset.make_subset(run_export, [runs["v2"]], os.path.join(merged, "run", "seismic"))
        rep = reconcile.reconcile(merged, runs["r2"], runs["v2"], uc4=True)
        result["reconcile_v2_against_r2"] = {"differences": rep["differences"], "equal": rep["equal"], "keys": {k: [v["live"], v["bounded"]] for k, v in rep["tables"].items()}}
    except Exception as e:  # reported, not hidden
        result["reconcile_v2_against_r2"] = {"error": repr(e)}
    result["session"] = session_figures(a.tag)
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        json.dump(result, f, indent=1, default=str)
        f.write("\n")
    print(json.dumps({k: result[k] for k in ("checks", "table_rows")}, indent=1, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
