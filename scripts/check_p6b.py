"""Host checks of Phase 6b (no Spark): the UC2+UC4 job and the UC4 flag of UC1 on the Dev hour, and the interrupted runs.

  check_p6b.py main --export out/export/p6b-<tag> --dir hour-<tag> --live RUN --bounded RUN --off RUN \\
      --ref-export out/export/p4d-hour-a --ref-live p4d-live-a --ref-bounded p4d-bounded-a --expected out/p6b/expected_hour.jsonl --out F
  check_p6b.py recovery --export out/export/p6b-<tag> --dir rec-<tag> --ref RUN --runs RUN... [--ignore-wall] --out F

main: UC1 with the flag off equals the Phase 4 run row by row; with it on, triggers and health rows equal the flag-off ones; the UC2
tables equal the Phase 4 runs; every PRELIMINARY candidate has exactly one prediction, equal (features, prediction, alert) to the rows
that the UC2 core and the UC4 join give in bulk on the offline feature table (uc4_expected.py, run in the replay image).
recovery: every run holds exactly the rows of the reference run in the six UC2/UC4 tables (nothing missing, extra or repeated)."""
import argparse
import json
import os
import sys
from collections import Counter

sys.dont_write_bytecode = True
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src", "replay"))
from compare_uc1 import canon, load  # noqa: E402
from reconcile import feature_map  # noqa: E402

UC1_TABLES = ("triggers_avro", "station_health_avro", "late_chunks")
UC2_TABLES = ("candidates_avro", "candidate_transitions_avro", "late_triggers")
UC4_TABLES = ("predictions_avro", "uc4_features", "uc4_unscored")
WALL = ("emitted_wall_ms", "third_chunk_arrival_wall_ms", "ready_wall_ms")


def rows_of(export: str, table: str, run: str) -> list:
    rows = [r for r in load(export, table) if r["run_id"] == run]
    for r in rows:
        if "features" in r:
            r["features"] = feature_map(r["features"])
    return rows


def normal(rows: list, drop=("run_id", "emitted_wall_ms")) -> Counter:
    return Counter(json.dumps({k: v for k, v in r.items() if k not in drop and not k.endswith("_ts")}, sort_keys=True, default=str)
                   for r in rows)


def diff(a: Counter, b: Counter) -> dict:
    return {"rows": sum(a.values()), "other_rows": sum(b.values()), "only_here": sum((a - b).values()), "only_other": sum((b - a).values())}


def equal(d: dict) -> bool:
    return d["rows"] > 0 and not d["only_here"] and not d["only_other"] and d["rows"] == d["other_rows"]


def read_jsonl(path: str) -> list:
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f]


def main_checks(a) -> dict:
    e, r = os.path.join(a.export, a.dir), a.ref_export
    out = {}
    off = {t: rows_of(e, t, a.off) for t in UC1_TABLES}
    ref = {t: rows_of(r, t, a.ref_bounded) for t in UC1_TABLES}
    out["flag_off_equals_phase4_bounded"] = {t: diff(normal(off[t]), normal(ref[t])) for t in UC1_TABLES[:2]}
    out["flag_off_late_rows"] = len(off["late_chunks"])
    for name, run in (("live", a.live), ("bounded", a.bounded)):
        out[f"flag_on_{name}_equals_flag_off"] = {t: diff(normal(rows_of(e, t, run)), normal(off[t])) for t in UC1_TABLES[:2]}
        refrun = a.ref_live if name == "live" else a.ref_bounded
        out[f"uc2_{name}_equals_phase4"] = {
            t: diff(normal(rows_of(e, t, run)), normal(rows_of(r, t, refrun))) for t in UC2_TABLES[:2]}
        out[f"uc2_{name}_late_triggers"] = len(rows_of(e, "late_triggers", run))
    expected = read_jsonl(a.expected)
    want = {x["entity_id"]: x for x in expected if x["record_type"] == "prediction"}
    want_rows = {x["candidate_id"]: x for x in expected if x["record_type"] == "uc4_features"}
    prelim = {x["candidate_id"] for x in expected if x["record_type"] == "candidate" and x["state"] == "PRELIMINARY"}
    for name, run in (("live", a.live), ("bounded", a.bounded)):
        preds = rows_of(e, "predictions_avro", run)
        ids = Counter(p["entity_id"] for p in preds)
        phase4 = {x["candidate_id"] for x in rows_of(r, "candidates_avro", a.ref_live) if x["state"] == "PRELIMINARY"}
        worst_f = worst_p = 0.0
        mismatch = 0
        for p in preds:
            w = want.get(p["entity_id"])
            if w is None or p["features"].keys() != w["features"].keys():
                mismatch += 1
                continue
            worst_f = max([worst_f] + [abs(p["features"][k] - w["features"][k]) for k in w["features"]])
            worst_p = max(worst_p, abs(p["prediction"] - w["prediction"]))
            same = (p["alerted"] == w["alerted"] and p["event_ms"] == w["event_ms"] and p["model_name"] == "eew_magnitude"
                    and p["model_version"] == w["model_version"] and p["baseline"] is None and p["is_warmup"] is False)
            mismatch += not same
        walls = [(p["third_chunk_arrival_wall_ms"], p["ready_wall_ms"], p["emitted_wall_ms"]) for p in preds]
        feats = rows_of(e, "uc4_features", run)
        feat_expected = Counter(json.dumps([c, w["stations"], w["trigger_event_ms"], w["consistent"],
                                            sorted(w["features"].items())], default=str) for c, w in want_rows.items())
        feat_got = Counter(json.dumps([f["candidate_id"], list(f["stations"]), list(f["member_trigger_event_ms"]), f["consistent"],
                                       sorted(json.loads(f["features_json"]).items())], default=str) for f in feats)
        out[f"predictions_{name}"] = {
            "rows": len(preds), "distinct_candidates": len(ids), "repeated": sum(n - 1 for n in ids.values()),
            "candidates_of_the_core": len(prelim), "candidates_of_phase4": len(phase4),
            "same_candidates": set(ids) == prelim == phase4, "mismatching_rows": mismatch,
            "max_feature_difference": worst_f, "max_prediction_difference": worst_p,
            "alerted": sum(bool(p["alerted"]) for p in preds), "uc4_features_rows": diff(feat_got, feat_expected),
            "unscored_rows": len(rows_of(e, "uc4_unscored", run)),
            "wall_order_third_ready_emitted": all(t <= rd <= em for t, rd, em in walls),
            "scoring_latency_ms_median": sorted(em - rd for _, rd, em in walls)[len(walls) // 2] if walls else None}
    ok = (all(equal(d) for k in ("flag_off_equals_phase4_bounded", "flag_on_live_equals_flag_off", "flag_on_bounded_equals_flag_off",
                                 "uc2_live_equals_phase4", "uc2_bounded_equals_phase4") for d in out[k].values())
          and not out["flag_off_late_rows"] and not out["uc2_live_late_triggers"] and not out["uc2_bounded_late_triggers"])
    for name in ("live", "bounded"):
        p = out[f"predictions_{name}"]
        ok = ok and p["rows"] == p["distinct_candidates"] == p["candidates_of_the_core"] > 0 and not p["repeated"] and p["same_candidates"]
        ok = ok and not p["mismatching_rows"] and p["max_feature_difference"] <= 1e-12 and p["max_prediction_difference"] <= 1e-12
        ok = ok and equal(p["uc4_features_rows"]) and not p["unscored_rows"] and p["wall_order_third_ready_emitted"]
    out["ok"] = bool(ok)
    return out


def recovery_checks(a) -> dict:
    e = os.path.join(a.export, a.dir)
    drop = ("run_id",) + WALL if a.ignore_wall else ("run_id", "emitted_wall_ms")
    ref = {t: normal(rows_of(e, t, a.ref), drop) for t in UC2_TABLES + UC4_TABLES}
    out = {"reference_rows": {t: sum(c.values()) for t, c in ref.items()}, "runs": {}}
    ok = all(ref[t] for t in ("candidates_avro", "candidate_transitions_avro", "predictions_avro", "uc4_features"))
    for run in a.runs:
        entry = {t: diff(normal(rows_of(e, t, run), drop), ref[t]) for t in UC2_TABLES + UC4_TABLES}
        entry["ok"] = all(d["only_here"] == 0 and d["only_other"] == 0 and d["rows"] == d["other_rows"] for d in entry.values())
        out["runs"][run] = entry
        ok = ok and entry["ok"]
    if a.uc1_ref_run:  # UC1 killed and resumed: its triggers and health rows equal those of an uninterrupted UC1 run
        ref_dir = os.path.join(a.uc1_ref_export, a.uc1_ref_dir)
        out["uc1_tables_equal_uninterrupted_uc1"] = {}
        for run in a.runs:
            tables = {t: diff(normal(rows_of(e, t, run)), normal(rows_of(ref_dir, t, a.uc1_ref_run))) for t in UC1_TABLES[:2]}
            out["uc1_tables_equal_uninterrupted_uc1"][run] = tables
            ok = ok and all(equal(d) for d in tables.values())
    out["ok"] = bool(ok)
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("mode", choices=("main", "recovery"))
    ap.add_argument("--export", required=True)
    ap.add_argument("--dir", required=True)
    ap.add_argument("--live"); ap.add_argument("--bounded"); ap.add_argument("--off")
    ap.add_argument("--ref-export"); ap.add_argument("--ref-live"); ap.add_argument("--ref-bounded"); ap.add_argument("--expected")
    ap.add_argument("--ref"); ap.add_argument("--runs", nargs="+"); ap.add_argument("--ignore-wall", action="store_true")
    ap.add_argument("--uc1-ref-export"); ap.add_argument("--uc1-ref-dir"); ap.add_argument("--uc1-ref-run")
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    result = main_checks(a) if a.mode == "main" else recovery_checks(a)
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        json.dump(result, f, indent=1, default=str)
    print(json.dumps(result, indent=1, default=str))
    sys.exit(0 if result["ok"] else 1)


if __name__ == "__main__":
    main()
