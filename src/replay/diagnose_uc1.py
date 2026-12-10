"""Why a UC1 run scores the precision and recall it does. Analysis only: nothing is tuned and the official metrics stay those
of the course scorer. Runs in the Linux replay image.

It runs the course helpers over each station's full trace (keeping the STA/LTA ratio of every sample), checks that this
gives exactly the run's triggers and that the matching below gives the scorer's matched count, and then breaks the picks
and triggers down: per station, per hour, by pick tolerance, by magnitude, and one cause for every missed pick.

  python /work/src/replay/diagnose_uc1.py --triggers /out/logs/triggers.json --out /out/logs/diagnosis.json
"""
import argparse
import bisect
import csv
import json
import os
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone

TOLERANCE_MS = 2000  # the scorer's one-to-one matching window


def iso_ms(text):
    return int(datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp() * 1000)


def match(ons, picks, tolerance_ms):
    """The scorer's matching (scorer.py uc1): closest first, one-to-one, ties to the earlier trigger."""
    pairs = []
    for t in ons:
        for i in range(bisect.bisect_left(picks, t - tolerance_ms), bisect.bisect_right(picks, t + tolerance_ms)):
            pairs.append((abs(t - picks[i]), t, picks[i]))
    pairs.sort()
    used_t, used_p, out = set(), set(), []
    for _, t, p in pairs:
        if t not in used_t and p not in used_p:
            used_t.add(t)
            used_p.add(p)
            out.append((t, p))
    return out


def ratios_of(sh, path, sensitivity, t0, t1):
    """Ratio of every sample in [t0, t1) from the helpers, state carried over one-hour blocks: (first sample ms, array)."""
    import numpy as np
    from obspy import UTCDateTime, read
    st = read(path, format="MSEED", starttime=UTCDateTime((t0 - 1000) / 1000), endtime=UTCDateTime((t1 + 1000) / 1000))
    st.merge(method=-1)
    if len(st) != 1:
        raise SystemExit(f"{path}: {len(st)} traces; this analysis needs gap-free data")
    tr = st[0]
    start = int(round(tr.stats.starttime.timestamp * 1000))
    i0 = max(0, -((start - t0) // 10))          # first sample at or after t0
    i1 = min(len(tr.data), -((start - t1) // 10))
    first = start + i0 * 10
    ratios = np.zeros(i1 - i0)
    bp, state = sh.bandpass_init(), sh.stalta_init()
    for a in range(i0, i1, 360_000):
        block = [int(v) for v in tr.data[a:min(a + 360_000, i1)]]
        r = sh.recursive_stalta(sh.bandpass(sh.counts_to_velocity(block, sensitivity), bp), state)
        ratios[a - i0:a - i0 + len(r)] = r
    return first, ratios


def pr(matched, triggers, picks):
    p = matched / triggers if triggers else None
    r = matched / picks if picks else None
    return {"triggers": triggers, "picks": picks, "matched": matched, "precision": p and round(p, 4),
            "recall": r and round(r, 4), "f1": round(2 * p * r / (p + r), 4) if p and r else None}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--triggers", required=True, help="JSON list of [seed_id, kind, trigger_event_ms] of one run")
    ap.add_argument("--assets", default="/assets")
    ap.add_argument("--cache", default="/cache")
    ap.add_argument("--start", default="2019-07-06T00:00:00Z")
    ap.add_argument("--end", default="2019-07-07T00:00:00Z")
    ap.add_argument("--lateness-ms", type=int, default=1000)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    sys.path.insert(0, os.path.join(a.assets, "seismohelpers", "python"))
    import numpy as np
    import seismohelpers as sh

    data = os.path.join(a.assets, "data")
    t0, t1 = iso_ms(a.start), iso_ms(a.end)
    date = a.start[:10]
    sens = {r["seed_id"]: float(r["sensitivity_counts_per_m_s"]) for r in csv.DictReader(open(os.path.join(data, "stations.csv")))}
    keys = {r["seed_id"]: r["s3_key"] for r in csv.DictReader(open(os.path.join(data, "manifest.csv")))
            if r["date"] == date and r["status"] != "missing"}
    run = defaultdict(list)
    for seed, kind, t in json.load(open(a.triggers)):
        run[seed].append((t, kind))
    picks, s_picks = defaultdict(list), defaultdict(list)
    for r in csv.DictReader(open(os.path.join(data, "picks_2019-07-04_17.csv"))):
        t = int(r["pick_ms"])
        if t0 <= t < t1 and r["seed_id"] in run:
            (picks if r["phase"] == "P" else s_picks)[r["seed_id"]].append((t, float(r["event_magnitude"]), float(r["distance_km"])))

    # the replay releases audio up to the last chunk whose end + lateness <= the final clock (the last heartbeat or chunk)
    released_until = t1 - a.lateness_ms
    total = Counter()
    stations, checks = {}, {}
    causes, causes_by_station = Counter(), {}
    hours = defaultdict(Counter)
    magnitude, distance = defaultdict(Counter), defaultdict(Counter)
    tolerances = {tol: Counter() for tol in (500, 1000, 2000, 3000, 5000, 10000)}
    delays, extra, since_previous = [], Counter(), Counter()
    causes_by_period = defaultdict(Counter)
    near_threshold = Counter()  # missed picks whose peak ratio within 2 s is above a lower value than ON = 4.0
    late = defaultdict(list)  # distance band -> (late trigger - P pick, expected S - P) in seconds
    all_run_ons = {s: sorted(t for t, k in e if k == "TRIGGER_ON") for s, e in run.items()}
    coincidence = {"matched": Counter(), "unmatched, no pick within 10 s": Counter()}
    unpicked_by_hour = defaultdict(Counter)

    def other_stations(seed, t, within_ms=5000):
        """How many of the other stations have a TRIGGER_ON within within_ms of t."""
        n = 0
        for other, ons_ in all_run_ons.items():
            i = bisect.bisect_left(ons_, t - within_ms)
            n += other != seed and i < len(ons_) and ons_[i] <= t + within_ms
        return n

    for seed in sorted(run):
        first, ratios = ratios_of(sh, os.path.join(a.cache, os.path.basename(keys[seed])), sens[seed], t0, t1)
        # events from the ratios with the helper's own thresholds
        on, events = False, []
        for i in np.flatnonzero((ratios > sh.TRIGGER_ON) | (ratios < sh.TRIGGER_OFF)).tolist():
            if not on and ratios[i] > sh.TRIGGER_ON:
                on = True
                events.append((first + i * 10, "TRIGGER_ON"))
            elif on and ratios[i] < sh.TRIGGER_OFF:
                on = False
                events.append((first + i * 10, "TRIGGER_OFF"))
        got = sorted(run[seed])
        until = max((t for t, _ in got), default=0)
        missing_tail = [e for e in events if e not in set(got)]
        checks[seed] = {"run_events": len(got), "trace_events": len(events),
                        "run_is_subset_of_trace": set(got) <= set(events),
                        "events_only_in_trace": len(missing_tail),
                        "all_of_them_in_unreleased_tail": all(t >= released_until - 2000 for t, _ in missing_tail)}
        ons = [t for t, k in got if k == "TRIGGER_ON" and t0 <= t < t1]
        mine = sorted(picks[seed])
        pick_times = [p[0] for p in mine]
        pairs = match(ons, pick_times, TOLERANCE_MS)
        matched_p = {p for _, p in pairs}
        matched_t = {t for t, _ in pairs}
        delays += [t - p for t, p in pairs]
        stations[seed] = pr(len(pairs), len(ons), len(mine))
        total.update(matched=len(pairs), triggers=len(ons), picks=len(mine))
        for tol, c in tolerances.items():
            c.update(matched=len(match(ons, pick_times, tol)), triggers=len(ons), picks=len(mine))
        offs = [t for t, k in got if k == "TRIGGER_OFF"]
        all_ons = [t for t, k in got if k == "TRIGGER_ON"]
        for t in ons:
            hours[(t - t0) // 3_600_000].update(triggers=1, matched=int(t in matched_t))
        per_station = Counter()
        previous = None
        for p, mag, dist in mine:
            hit = p in matched_p
            h = (p - t0) // 3_600_000
            hours[h].update(picks=1, picks_matched=int(hit))
            band = "M<1" if mag < 1 else "M1-2" if mag < 2 else "M2-3" if mag < 3 else "M3-4" if mag < 4 else "M>=4"
            magnitude[band].update(picks=1, matched=int(hit))
            distance["<10 km" if dist < 10 else "10-20 km" if dist < 20 else "20-40 km" if dist < 40 else ">=40 km"].update(
                picks=1, matched=int(hit))
            gap = None if previous is None else (p - previous) / 1000
            previous = p
            g = "first" if gap is None else "<5 s" if gap < 5 else "5-30 s" if gap < 30 else "30-60 s" if gap < 60 else ">=60 s"
            since_previous[(g, "picks")] += 1
            since_previous[(g, "matched")] += int(hit)
            if hit:
                continue
            i0 = max(0, (p - TOLERANCE_MS - first) // 10)
            i1 = min(len(ratios), (p + TOLERANCE_MS - first) // 10 + 1)
            peak = float(ratios[i0:i1].max()) if i1 > i0 else 0.0
            k = bisect.bisect_right(all_ons, p) - 1  # last ON at or before the pick
            already_on = k >= 0 and not any(all_ons[k] < o <= p for o in offs[bisect.bisect_right(offs, all_ons[k]):][:1])
            near = [t for t in all_ons if abs(t - p) <= TOLERANCE_MS]
            later = [t for t in all_ons if TOLERANCE_MS < t - p <= 10_000]
            if p < first + 30_000:
                cause = "warm-up (first 30 s of the day)"
            elif p >= released_until - TOLERANCE_MS and not near:
                cause = "unprocessed tail of the replay"
            elif near:
                cause = "its trigger is already matched to another pick"
            elif already_on:
                cause = "station still triggered from an earlier onset (no new ON possible)"
            elif later:
                cause = "triggered 2-10 s after the pick"
            elif peak > sh.TRIGGER_ON:
                cause = "ratio above 4 in the window but no new ON"
            elif peak >= 2.5:
                cause = "peak ratio 2.5-4 (below the ON threshold)"
            elif peak >= 1.5:
                cause = "peak ratio 1.5-2.5"
            else:
                cause = "peak ratio below 1.5"
            causes[cause] += 1
            if peak > 3.5 and cause != "its trigger is already matched to another pick" and not already_on:
                near_threshold[cause] += 1
            period = "00-03 h (before the M7.1)" if h < 3 else "03-09 h (peak aftershocks)" if h < 9 else "09-24 h"
            causes_by_period[period][cause] += 1
            if cause == "triggered 2-10 s after the pick":
                band = "<10 km" if dist < 10 else "10-20 km" if dist < 20 else "20-40 km" if dist < 40 else ">=40 km"
                late[band].append(((min(later) - p) / 1000, dist / 8.0))  # course section 1: S - P grows 1 s per 8 km
            per_station[cause] += 1
        causes_by_station[seed] = dict(per_station)
        # triggers without a P pick: what else is there
        s_times = sorted(x[0] for x in s_picks[seed])
        for t in ons:
            if t in matched_t:
                coincidence["matched"][other_stations(seed, t)] += 1
                continue
            near_p = any(abs(t - p) <= TOLERANCE_MS for p in pick_times)
            near_s = any(abs(t - s) <= TOLERANCE_MS for s in s_times)
            near_any = any(abs(t - x) <= 10_000 for x in pick_times + s_times)
            if not near_any:
                coincidence["unmatched, no pick within 10 s"][other_stations(seed, t)] += 1
                unpicked_by_hour[seed][f"{(t - t0) // 3_600_000:02d}"] += 1
            extra["within 2 s of an S pick" if near_s else "second trigger near an already matched P pick" if near_p
                  else "a P or S pick 2-10 s away" if near_any else "no catalog pick within 10 s"] += 1

    n_missed = sum(causes.values())
    result = {
        "window": [a.start, a.end],
        "reproduces_run": checks,
        "overall": pr(total["matched"], total["triggers"], total["picks"]),
        "by_station": stations,
        "by_hour": {f"{h:02d}": {"picks": c["picks"], "triggers": c["triggers"], "matched": c["matched"],
                                 "precision": round(c["matched"] / c["triggers"], 3) if c["triggers"] else None,
                                 "recall": round(c["picks_matched"] / c["picks"], 3) if c["picks"] else None}
                    for h, c in sorted(hours.items())},
        "by_tolerance_ms": {str(t): pr(c["matched"], c["triggers"], c["picks"]) for t, c in tolerances.items()},
        "trigger_minus_pick_ms_of_matches": {q: float(np.percentile(delays, int(q[1:]))) for q in ("p05", "p50", "p95")},
        "recall_by_magnitude": {k: {**c, "recall": round(c["matched"] / c["picks"], 3)} for k, c in sorted(magnitude.items())},
        "recall_by_distance": {k: {**c, "recall": round(c["matched"] / c["picks"], 3)} for k, c in sorted(distance.items())},
        "recall_by_time_since_previous_pick": {
            g: {"picks": since_previous[(g, "picks")],
                "recall": round(since_previous[(g, "matched")] / since_previous[(g, "picks")], 3)}
            for g in ("first", "<5 s", "5-30 s", "30-60 s", ">=60 s") if since_previous[(g, "picks")]},
        "missed_picks": n_missed,
        "missed_by_cause": {k: {"picks": v, "share": round(v / n_missed, 3)} for k, v in causes.most_common()},
        "missed_by_cause_and_station": causes_by_station,
        "unmatched_triggers": {k: v for k, v in extra.most_common()},
        "missed_picks_with_peak_ratio_above_3_5": {"total": sum(near_threshold.values()), **dict(near_threshold)},
        "missed_by_cause_and_period": {k: dict(v.most_common()) for k, v in sorted(causes_by_period.items())},
        "late_triggers_against_expected_s_arrival": {
            band: {"picks": len(x), "median_trigger_minus_p_s": float(np.median([d for d, _ in x])),
                   "median_expected_s_minus_p_s": round(float(np.median([e for _, e in x])), 2),
                   "share_within_1_s_of_expected_s": round(sum(abs(d - e) <= 1 for d, e in x) / len(x), 3)}
            for band, x in sorted(late.items())},
        "p_and_s_picks_of_the_day": {"P": sum(len(v) for v in picks.values()), "S": sum(len(v) for v in s_picks.values())},
        "other_stations_triggering_within_5_s": {
            k: {str(n): v[n] for n in range(len(run))} for k, v in coincidence.items()},
        "unmatched_no_pick_triggers_by_station_and_hour": {s: dict(sorted(v.items())) for s, v in sorted(unpicked_by_hour.items())},
    }
    with open(a.out, "w", encoding="utf-8") as f:
        f.write(json.dumps(result, indent=1) + "\n")
    print(json.dumps({k: result[k] for k in ("overall", "missed_by_cause", "unmatched_triggers")}, indent=1))


if __name__ == "__main__":
    main()
