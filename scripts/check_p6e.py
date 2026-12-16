"""Host checks and latency figures of one Phase 6e latency window (no Spark).

  check_p6e.py --export out/export/p6e-<tag>-<w> --live p6-lat-<w>-<tag> --bounded p6-latb-<w>-<tag> \\
      --features out/p6e/<w>/dev_day_features.jsonl --triggers out/p6e/<w>/dev_day_triggers.jsonl \\
      --model conf/models/eew_magnitude.v1.json --start 2019-07-06T02:45:00Z --end 2019-07-06T03:45:00Z --out F

The export directory holds /seismic (as seismic/) and the bounded scratch run (as bounded/<name>/).

triggers      the UC1 rows of the live run (seed, kind, trigger time) are those of the offline pass of the same window (uc4_offline_features.py, cold
              start at the window start, same chunks)
membership    every PRELIMINARY candidate of the live run: the three stations and trigger times that the join used are those of UC2's own group
              (the group UC2 builds from the same triggers, recorded by uc4_groups), one prediction per candidate, none unscored, none late
predictions   Pd and tau_c equal the offline table, the mean features and the prediction equal the formula of eew_magnitude v1 (max differences),
              the alert flag is prediction >= 4.0, third chunk arrival <= ready <= emitted on every row
events        every catalog event of M >= 4 within 100 km of the scorer's reference point in the window: its matched candidate, the first prediction
              row of that candidate, the origin to row time (row time = emitted_wall_ms minus the logged replay offset), the estimate, the alert,
              and for M >= 6 the lead time per city with the scorer's formula (cross-checked against scorer.uc4), the blind-zone cities
              (negative lead) and the lead times shifted by 4 s for L = 5 s (analytic)
components   for every prediction: sample to arrival, arrival to ready, ready to emitted (the scorer's scoring latency), emitted minus third trigger
              (+ the logged offset); median, 95th percentile, extremes. The budget of L = 1 s (measured) and L = 5 s (L = 1 s plus 4 s, analytic)."""
import argparse
import json
import math
import os
import sys
from collections import Counter
from datetime import datetime, timezone

sys.dont_write_bytecode = True
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ASSETS = os.path.join(ROOT, "course-assets-v1")
sys.path.insert(0, os.path.join(ROOT, "src", "replay"))
sys.path.insert(0, os.path.join(ROOT, "src"))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ASSETS, "seismohelpers", "python"))
sys.path.insert(0, os.path.join(ASSETS, "scorer"))
import check_uc4_oracle as oracle  # noqa: E402
import scorer  # noqa: E402
from check_p6b import diff, equal, rows_of  # noqa: E402
from seismic import mlplatform, uc4  # noqa: E402

CHUNK_MS = 2000
WINDOW_MS = 3000
L_RULE_S = 1.0          # the lateness of rules.v1.json: what the measured windows ran with
L_OTHER_S = 5.0         # the other value the course compares


def lead_times(alert_wall_ms: int, offset_ms: int, event: dict, cities: list) -> dict:
    """The lead time of one alert per city, the formula of scorer.uc4: S arrival (hypocentral distance at 3.5 km/s) minus the alert's event time,
    in seconds rounded to 0.01 s; the alert's event time is its wall time minus the replay offset."""
    alert_event = alert_wall_ms - offset_ms
    out = {}
    for c in cities:
        d = math.hypot(scorer.distance_km(event["lat"], event["lon"], float(c["lat"]), float(c["lon"])), event["depth_km"])
        s_arr = event["origin_ms"] + d / scorer.S_WAVE_KMS * 1000
        out[c["city"]] = round((s_arr - alert_event) / 1000, 2)
    return out


def summary(values: list) -> dict:
    if not values:
        return {"n": 0}
    return {"n": len(values), "median": scorer.pct(values, 0.5), "p95": scorer.pct(values, 0.95), "min": min(values), "max": max(values)}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--export", required=True)
    ap.add_argument("--live", required=True)
    ap.add_argument("--bounded", required=True)
    ap.add_argument("--features", required=True)
    ap.add_argument("--triggers", required=True)
    ap.add_argument("--model", required=True)
    ap.add_argument("--start", required=True)
    ap.add_argument("--end", required=True)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    if os.path.exists(a.out):
        raise SystemExit(f"{a.out} exists: a result is not overwritten")
    e = os.path.join(a.export, "seismic")
    t0, t1 = scorer.ms(a.start), scorer.ms(a.end)
    out = {"live": a.live, "bounded": a.bounded, "window": [a.start, a.end]}

    # ------------------------------------------------------------------ triggers against the offline pass
    triggers = rows_of(e, "triggers_avro", a.live)
    on = [r for r in triggers if r["kind"] == "TRIGGER_ON"]
    offline = [r for r in oracle.read_jsonl(a.triggers) if r["record_type"] == "trigger"]
    key = lambda r: (r["seed_id"], r["kind"], r["trigger_event_ms"])
    out["triggers"] = {"live": len(triggers), "trigger_on": len(on), "offline": len(offline),
                       "equal": diff(Counter(map(key, triggers)), Counter(map(key, offline)))}
    out["late_triggers"] = len(rows_of(e, "late_triggers", a.live))

    # ------------------------------------------------------------------ membership
    prelim, truth = oracle.association(on)
    ids = {c["candidate_id"] for c in prelim}
    in_table = {r["candidate_id"] for r in rows_of(e, "candidates_avro", a.live) if r["state"] == "PRELIMINARY"}
    audit = {r["candidate_id"]: r for r in rows_of(e, "uc4_features", a.live)}
    wrong, inconsistent = [], 0
    for c in prelim:
        r = audit.get(c["candidate_id"])
        want = truth[c["candidate_id"]]
        if r is None or list(r["stations"]) != [s for s, _ in want] or list(r["member_trigger_event_ms"]) != [t for _, t in want]:
            wrong.append(c["candidate_id"])
        inconsistent += r is not None and not r["consistent"]
    out["membership"] = {"candidates_of_uc2_core": len(prelim), "preliminary_in_table": len(in_table), "same_candidates": ids == in_table == set(audit),
                         "members_equal_uc2": len(prelim) - len(wrong), "members_different": wrong[:10], "inconsistent_first_third": inconsistent}

    # ------------------------------------------------------------------ predictions against the offline features and the model
    table = {(r["seed_id"], r["trigger_event_ms"]): r for r in oracle.read_jsonl(a.features)}
    with open(a.model, encoding="utf-8") as f:
        model = mlplatform.validate(json.load(f))
    preds = rows_of(e, "predictions_avro", a.live)
    pids = [p["entity_id"] for p in preds]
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
        worst_pred = max(worst_pred, abs(p["prediction"] - mlplatform.score(model, feats)))
        alert_bad += p["alerted"] != (p["prediction"] >= 4.0)
    order_ok = all(p["third_chunk_arrival_wall_ms"] <= p["ready_wall_ms"] <= p["emitted_wall_ms"] for p in preds)
    out["predictions"] = {"rows": len(preds), "distinct_candidates": len(set(pids)), "same_candidates_as_core": set(pids) == ids,
                          "rows_without_audit_row": bad, "max_pd_tauc_difference": worst_pd, "max_mean_feature_difference": worst_mean,
                          "max_prediction_difference": worst_pred, "alert_flag_wrong": alert_bad,
                          "alerted": sum(bool(p["alerted"]) for p in preds), "unscored_rows": len(rows_of(e, "uc4_unscored", a.live)),
                          "wall_order_third_ready_emitted": order_ok}

    # ------------------------------------------------------------------ the replay of the run
    runs = rows_of(e, "experiment_runs", a.live)
    offset = runs[0].get("replay_offset_ms") if runs else None
    speed = str(runs[0].get("replay_speed")) if runs else None
    out["replay"] = {"speed": speed, "offset_ms": offset}

    # ------------------------------------------------------------------ events, lead times (the scorer's matching and formula)
    data = os.path.join(ASSETS, "data")
    catalog = scorer.final_catalog(data)
    _, cands, matches = scorer.uc2(a.export, data, a.live, t0, t1, catalog, scorer.stations(data))
    cities = scorer.read_csv(os.path.join(data, "cities.csv"))
    by_candidate = {p["entity_id"]: p for p in preds}
    by_event = {}
    for cid, ev in matches.items():
        by_event.setdefault(ev, []).append(cid)
    big = sorted((ev for ev in catalog.values() if t0 <= ev["origin_ms"] < t1 and ev["magnitude"] >= 4.0
                  and scorer.distance_km(35.770, -117.599, ev["lat"], ev["lon"]) <= 100), key=lambda ev: ev["origin_ms"])
    official = scorer.uc4(a.export, data, a.live, t0, t1, catalog, cands, matches)
    official_lead = {}
    for v in official.values():
        official_lead.update(v.get("lead_time_s", {}))
    events = []
    shift = L_OTHER_S - L_RULE_S
    for ev in big:
        rec = {"event_id": ev["event_id"], "magnitude": ev["magnitude"], "origin_ms": ev["origin_ms"],
               "origin_utc": datetime.fromtimestamp(ev["origin_ms"] / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"}
        cs = by_event.get(ev["event_id"], [])
        rec["matched_candidates"] = len(cs)
        # every prediction whose first trigger lies from 10 s before to 120 s after the origin, and the earliest row among them
        near = sorted((p for p in preds if ev["origin_ms"] - 10_000 <= p["event_ms"] <= ev["origin_ms"] + 120_000), key=lambda p: p["emitted_wall_ms"])
        if near and offset is not None:
            p = near[0]
            rec["first_row_near_origin"] = {"candidate_id": p["entity_id"], "first_trigger_after_origin_s": (p["event_ms"] - ev["origin_ms"]) / 1000,
                                            "prediction": round(p["prediction"], 3), "alerted": bool(p["alerted"]),
                                            "origin_to_row_s": round((p["emitted_wall_ms"] - offset - ev["origin_ms"]) / 1000, 3),
                                            "matched_to_this_event": ev["event_id"] == matches.get(p["entity_id"])}
        if not cs:
            rec["matched_row"] = None
        else:
            p = by_candidate.get(cs[0])
            rec["matched_row"] = None if p is None else {
                "candidate_id": p["entity_id"], "first_trigger_after_origin_s": (p["event_ms"] - ev["origin_ms"]) / 1000,
                "prediction": round(p["prediction"], 3), "error_vs_catalog": round(p["prediction"] - ev["magnitude"], 3), "alerted": bool(p["alerted"]),
                "origin_to_row_s": None if offset is None else round((p["emitted_wall_ms"] - offset - ev["origin_ms"]) / 1000, 3),
                "scoring_latency_s": (p["emitted_wall_ms"] - p["ready_wall_ms"]) / 1000}
            if p is not None and p["alerted"] and ev["magnitude"] >= 6.0 and offset is not None and speed in ("1", "1.0"):
                lead = lead_times(p["emitted_wall_ms"], offset, ev, cities)
                rec["lead_time_s"] = lead
                rec["lead_time_s_equals_scorer"] = lead == official_lead.get(f"M{ev['magnitude']} {ev['event_id']}")
                rec["blind_zone_cities"] = sorted((c for c, v in lead.items() if v <= 0), key=lambda c: lead[c])
                rec["lead_time_s_L5_analytic"] = {c: round(v - shift, 2) for c, v in lead.items()}
                rec["blind_zone_cities_L5_analytic"] = sorted((c for c, v in lead.items() if v - shift <= 0), key=lambda c: lead[c])
        events.append(rec)
    out["events_m4_or_more"] = events
    out["scorer_uc4_lead_time_events"] = sorted(official_lead)

    # ------------------------------------------------------------------ components and the budget
    comp = {"sample_to_arrival_s": [], "arrival_to_ready_s": [], "ready_to_emitted_s": [], "third_trigger_to_emitted_s": [], "chunk_remainder_s": [],
            "chunk_send_to_ready_s": []}
    if offset is not None:
        for p in preds:
            r = audit[p["entity_id"]]
            t3 = int(r["member_trigger_event_ms"][2])
            we = t3 + WINDOW_MS
            chunk_end = -(-we // CHUNK_MS) * CHUNK_MS
            comp["sample_to_arrival_s"].append((p["third_chunk_arrival_wall_ms"] - (t3 + offset)) / 1000)
            comp["arrival_to_ready_s"].append((p["ready_wall_ms"] - p["third_chunk_arrival_wall_ms"]) / 1000)
            comp["ready_to_emitted_s"].append((p["emitted_wall_ms"] - p["ready_wall_ms"]) / 1000)
            comp["third_trigger_to_emitted_s"].append((p["emitted_wall_ms"] - (t3 + offset)) / 1000)
            comp["chunk_remainder_s"].append((chunk_end - we) / 1000)
            comp["chunk_send_to_ready_s"].append((p["ready_wall_ms"] - (chunk_end + offset)) / 1000)
    out["components"] = {k: summary(v) for k, v in comp.items()}
    out["scorer_latencies_ms"] = {mv: {"scoring": v["scoring_latency_ms"], "end_to_end": v["end_to_end_latency_ms"]} for mv, v in official.items()}
    total = comp["third_trigger_to_emitted_s"]
    out["budget_third_trigger_to_alert_s"] = {
        "terms": "3 s window + chunk remainder (0 to 2 s, 2 s chunks) + lateness L + hops (UC1 publish, micro-batch waits of both jobs, compute)",
        "L=1 s (measured, this run)": {"window_s": WINDOW_MS / 1000, "chunk_remainder": summary(comp["chunk_remainder_s"]),
                                       "lateness_s": L_RULE_S, "scoring_latency_ready_to_emitted": summary(comp["ready_to_emitted_s"]),
                                       "hops_after_ready_s_without_L": summary([x - L_RULE_S for x in comp["ready_to_emitted_s"]]),
                                       "third_trigger_to_emitted": summary(total)},
        "L=5 s (analytic: the L=1 s rows shifted by 4 s)": {"third_trigger_to_emitted": summary([x + shift for x in total])},
        "alert_time_vs_trigger3_for_the_alerted_events": [
            {"event_id": r["event_id"], "magnitude": r["magnitude"], "third_trigger_to_alert_s": None} for r in events if r.get("lead_time_s")]}
    for item in out["budget_third_trigger_to_alert_s"]["alert_time_vs_trigger3_for_the_alerted_events"]:
        p = by_candidate[by_event[item["event_id"]][0]]
        r = audit[p["entity_id"]]
        item["third_trigger_to_alert_s"] = round((p["emitted_wall_ms"] - offset - int(r["member_trigger_event_ms"][2])) / 1000, 3)
        item["third_trigger_after_origin_s"] = round((int(r["member_trigger_event_ms"][2]) - catalog[item["event_id"]]["origin_ms"]) / 1000, 3)

    m, p = out["membership"], out["predictions"]
    out["ok"] = bool(equal(out["triggers"]["equal"]) and not out["late_triggers"]
                     and m["same_candidates"] and m["members_equal_uc2"] == m["candidates_of_uc2_core"] > 0 and not m["inconsistent_first_third"]
                     and p["rows"] == p["distinct_candidates"] == m["candidates_of_uc2_core"] and p["same_candidates_as_core"] and not p["rows_without_audit_row"]
                     and p["max_pd_tauc_difference"] == 0.0 and p["max_mean_feature_difference"] <= 1e-12
                     and p["max_prediction_difference"] <= 1e-12 and not p["alert_flag_wrong"] and not p["unscored_rows"]
                     and p["wall_order_third_ready_emitted"] and speed in ("1", "1.0") and offset is not None
                     and all(r.get("lead_time_s_equals_scorer", True) for r in events))
    text = json.dumps(out, indent=1, default=str)
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        f.write(text + "\n")
    print(text)
    sys.exit(0 if out["ok"] else 1)


if __name__ == "__main__":
    main()
