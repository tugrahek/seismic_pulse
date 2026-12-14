"""Host checks of the Phase 6b Dev-day run through the live path (no Spark).

  check_p6b_day.py --export out/export/p6d-<tag> --dir day-<tag> --run p6b-day-<tag> --out F [--ref-export out/export/p4g-a --ref-run p4-live-dev-a]

membership   the candidates of the run (the triggers of the run through the UC2 core, with the anchors UC2 itself holds recorded) are the
             candidates of the Phase 4 run, and the three stations and trigger times that the Spark job joined (side/uc4_features) are those of
             UC2's own group, for every candidate
features     every prediction has its Pd and tau_c from the offline table of 6a (same station and trigger time, exactly), its mean features and
             prediction equal the formula of the placeholder model within 1e-12, one row per candidate, none unscored
tables       UC1 triggers and health rows and the UC2 candidate and history rows equal those of the Phase 4 run"""
import argparse
import json
import os
import sys

sys.dont_write_bytecode = True
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src", "replay"))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import check_uc4_oracle as oracle  # noqa: E402
from check_p6b import diff, equal, normal, rows_of, UC1_TABLES  # noqa: E402
from seismic import mlplatform, uc4  # noqa: E402


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--export", required=True)
    ap.add_argument("--dir", required=True)
    ap.add_argument("--run", required=True)
    ap.add_argument("--ref-export", default=os.path.join(ROOT, "out", "export", "p4g-a"))
    ap.add_argument("--ref-run", default="p4-live-dev-a")
    ap.add_argument("--features", default=os.path.join(ROOT, "out", "p6a", "dev_day_features.jsonl"))
    ap.add_argument("--model", default=os.path.join(ROOT, "conf", "models", "eew_magnitude.p6b-placeholder.json"))
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    e = os.path.join(a.export, a.dir)
    out = {"run": a.run}
    triggers = rows_of(e, "triggers_avro", a.run)
    on = [r for r in triggers if r["kind"] == "TRIGGER_ON"]
    out["tables_equal_phase4"] = {t: diff(normal(rows_of(e, t, a.run)), normal(rows_of(a.ref_export, t, a.ref_run))) for t in UC1_TABLES[:2]}
    for t in ("candidates_avro", "candidate_transitions_avro"):
        out["tables_equal_phase4"][t] = diff(normal(rows_of(e, t, a.run)), normal(rows_of(a.ref_export, t, a.ref_run)))
    out["late_triggers"] = len(rows_of(e, "late_triggers", a.run))
    prelim, truth = oracle.association(on)
    ref_ids = {r["candidate_id"] for r in rows_of(a.ref_export, "candidates_avro", a.ref_run) if r["state"] == "PRELIMINARY"}
    audit = {r["candidate_id"]: r for r in rows_of(e, "uc4_features", a.run)}
    wrong, inconsistent = [], 0
    for c in prelim:
        r = audit.get(c["candidate_id"])
        want = truth[c["candidate_id"]]
        if r is None or list(r["stations"]) != [s for s, _ in want] or list(r["member_trigger_event_ms"]) != [t for _, t in want]:
            wrong.append(c["candidate_id"])
        inconsistent += r is not None and not r["consistent"]
    out["membership"] = {"triggers_on": len(on), "candidates_of_uc2_core": len(prelim), "candidates_of_phase4": len(ref_ids),
                         "same_candidates": {c["candidate_id"] for c in prelim} == ref_ids == set(audit),
                         "members_equal_uc2": len(prelim) - len(wrong), "members_different": wrong[:10], "inconsistent_first_third": inconsistent}
    table = {(r["seed_id"], r["trigger_event_ms"]): r for r in oracle.read_jsonl(a.features)}
    with open(a.model, encoding="utf-8") as f:
        model = mlplatform.validate(json.load(f))
    preds = rows_of(e, "predictions_avro", a.run)
    ids = [p["entity_id"] for p in preds]
    worst_pd = worst_mean = worst_pred = 0.0
    bad = alert_bad = 0
    for p in preds:
        r = audit.get(p["entity_id"])
        if r is None:
            bad += 1
            continue
        pd = [table[(s, t)]["pd"] for s, t in zip(r["stations"], r["member_trigger_event_ms"])]
        tc = [table[(s, t)]["tauc"] for s, t in zip(r["stations"], r["member_trigger_event_ms"])]
        got = [p["features"][f"pd_{i}"] for i in (1, 2, 3)] + [p["features"][f"tauc_{i}"] for i in (1, 2, 3)]
        worst_pd = max(worst_pd, max(abs(x - y) for x, y in zip(got, pd + tc)))
        feats = uc4.window_features(oracle.STATIONS, list(r["stations"]), pd, tc)
        worst_mean = max(worst_mean, max(abs(p["features"][k] - v) for k, v in feats.items()))
        value = mlplatform.score(model, feats)
        worst_pred = max(worst_pred, abs(p["prediction"] - value))
        alert_bad += p["alerted"] != (p["prediction"] >= 4.0)
    walls = [(p["third_chunk_arrival_wall_ms"], p["ready_wall_ms"], p["emitted_wall_ms"]) for p in preds]
    out["predictions"] = {"rows": len(preds), "distinct_candidates": len(set(ids)), "same_candidates_as_core": set(ids) == {c["candidate_id"] for c in prelim},
                          "rows_without_audit_row": bad, "max_pd_tauc_difference": worst_pd, "max_mean_feature_difference": worst_mean,
                          "max_prediction_difference": worst_pred, "alert_flag_wrong": alert_bad,
                          "alerted": sum(bool(p["alerted"]) for p in preds), "unscored_rows": len(rows_of(e, "uc4_unscored", a.run)),
                          "wall_order_third_ready_emitted": all(t <= r <= m for t, r, m in walls)}
    m, p = out["membership"], out["predictions"]
    out["ok"] = bool(all(equal(d) for d in out["tables_equal_phase4"].values()) and not out["late_triggers"]
                     and m["same_candidates"] and m["members_equal_uc2"] == m["candidates_of_uc2_core"] == 986 and not m["inconsistent_first_third"]
                     and p["rows"] == p["distinct_candidates"] == 986 and p["same_candidates_as_core"] and not p["rows_without_audit_row"]
                     and p["max_pd_tauc_difference"] == 0.0 and p["max_mean_feature_difference"] <= 1e-12
                     and p["max_prediction_difference"] <= 1e-12 and not p["alert_flag_wrong"] and not p["unscored_rows"]
                     and p["wall_order_third_ready_emitted"])
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        json.dump(out, f, indent=1, default=str)
    print(json.dumps(out, indent=1, default=str))
    sys.exit(0 if out["ok"] else 1)


if __name__ == "__main__":
    main()
