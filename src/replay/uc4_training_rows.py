"""UC4 training rows from the course training windows (Phase 6c). Runs in the Linux replay image (ObsPy) and writes under --out:

  rows.jsonl        one line per PRELIMINARY candidate whose three windows are valid: the course features, the member triggers, the
                    label event (catalog magnitude) when the picks confirm one, the split and the reason for leaving it out if any
  unscored.jsonl    the candidates that got no features (UC4's own reasons: gap, incomplete, flat, ...)
  events.jsonl      one line per event of the index: windows, usable windows, candidates, usable rows, why it has none
  report.json       the counts of every step, the exclusions by magnitude bin and station, the feature parity check, the run time

No feature code is written here. Every window goes through the code of the live pipeline: seismic.uc1.Uc1Partition with the UC4 hook
switched on (a trigger, its 300 samples of velocity, dsp.pd_tauc), the UC2 core (uc2.Uc2, unchanged, through uc4_groups.GroupTracingUc2 that also notes UC2's group) for the PRELIMINARY candidates and the
join seismic.uc4.Uc4 through uc4.step, with no model. The windows are fed as the reference producer feeds a stream: 2 s chunks cut by
miniseed_to_chunks, a heartbeat for every second of event time, a chunk when its end is reached. Windows of one station that overlap in
time (events less than 70 s apart) are one stream: the files are concatenated and the helper merges the identical samples, as it does for
duplicate records of a day file. Windows are fed in clusters (a gap of more than --cluster-gap-s between the windows starts a new
cluster); every cluster starts from empty UC1, UC2 and UC4 state.

The label of a candidate is the magnitude of the index event for which each of its three member triggers lies within +-1 s of that
station's P pick (course: the picks only confirm the P wave); the picks are not a feature. Candidates are left out, with the reason
counted, when: a window is not valid (UC4's unscored reasons), the join's member rule differs from UC2's own group (the row's
`consistent` flag), a member trigger confirms no event or more than one, the three members
confirm different events, or the event origin is within 90 s of another event of the index.

  .\\scripts\\replay.ps1 uc4_training_rows --out /out/p6c/a --years 2010-2018
"""
import argparse
import csv
import hashlib
import io
import json
import math
import os
import random
import sys
import time
from collections import Counter, defaultdict
from datetime import datetime, timezone

sys.path.insert(0, "/work/src")

PICK_TOLERANCE_MS = 1000
NEIGHBOUR_MS = 90_000
BINS = ((2.5, 3.0), (3.0, 3.5), (3.5, 4.0), (4.0, 4.5), (4.5, 99.0))


def mag_bin(m):
    for lo, hi in BINS:
        if lo <= m < hi:
            return f"{lo:.1f}-{hi:.1f}" if hi < 99 else f"{lo:.1f}+"
    return "below 2.5"


def year_of(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).year


def read_index(path, y0, y1):
    rows = list(csv.DictReader(open(path, encoding="utf-8")))
    events, windows = {}, []
    for r in rows:
        ms = int(r["origin_ms"])
        e = events.setdefault(r["event_id"], {"event_id": r["event_id"], "origin_ms": ms, "magnitude": float(r["magnitude"]),
                                              "windows": 0, "usable_windows": 0})
        e["windows"] += 1
        if r["status"] == "ok":
            e["usable_windows"] += 1
            windows.append({"event_id": r["event_id"], "seed_id": r["seed_id"], "pick_ms": int(r["pick_ms"]),
                            "start": int(r["window_start_ms"]), "end": int(r["window_end_ms"]), "path": r["path"]})
    events = {k: v for k, v in events.items() if y0 <= year_of(v["origin_ms"]) <= y1}
    windows = [w for w in windows if w["event_id"] in events]
    return events, sorted(windows, key=lambda w: (w["start"], w["seed_id"], w["event_id"]))


def clusters_of(windows, gap_ms):
    out, cur, end = [], [], None
    for w in windows:
        if cur and w["start"] > end + gap_ms:
            out.append(cur)
            cur, end = [], None
        cur.append(w)
        end = w["end"] if end is None else max(end, w["end"])
    if cur:
        out.append(cur)
    return out


def trace_segments(blob):
    """The unchunked traces of a station's concatenated window files: [(start_ms, [counts...])] after the helper's own merge."""
    from obspy import read
    st = read(io.BytesIO(blob), format="MSEED")
    st.merge(method=-1)
    st.sort(keys=["starttime"])
    return [(int(round(tr.stats.starttime.timestamp * 1000)), [int(v) for v in tr.data]) for tr in st]


def whole_trace_window(segments, t, n=300):
    for t0, counts in segments:
        idx, rest = divmod(t - t0, 10)
        if not rest and 0 <= idx and idx + n <= len(counts):
            return counts[idx:idx + n]
    return None


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--assets", default="/assets")
    ap.add_argument("--rules", default="/work/conf/rules.v1.json")
    ap.add_argument("--uc4-config", default="/work/conf/uc4.v1.json")
    ap.add_argument("--years", default="2010-2018")
    ap.add_argument("--cluster-gap-s", type=int, default=120)
    ap.add_argument("--parity-modulus", type=int, default=6, help="every n-th candidate (by hash of its id) is checked against the unchunked trace")
    ap.add_argument("--train-years", default="2010-2017")
    ap.add_argument("--valid-years", default="2018-2018")
    ap.add_argument("--dump-cluster", type=int, action="append", default=[], help="write the trigger log and the PRELIMINARY candidates of this cluster to cluster_<n>.json (test fixtures)")
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    sys.path.insert(0, os.path.join(a.assets, "seismohelpers", "python"))
    import seismohelpers as sh
    from seismohelpers import dsp
    from seismic import config as cfgmod
    from seismic import uc1, uc2, uc4, uc4_groups

    started = time.perf_counter()
    y0, y1 = map(int, a.years.split("-"))
    ty0, ty1 = map(int, a.train_years.split("-"))
    vy0, vy1 = map(int, a.valid_years.split("-"))
    index_path = os.path.join(a.assets, "data", "training_windows", "index.csv")
    events, windows = read_index(index_path, y0, y1)
    # origins of every event of the index (usable windows or not) for the 90 s rule
    all_origins = sorted((int(r["origin_ms"]), r["event_id"]) for r in {r["event_id"]: r for r in csv.DictReader(open(index_path, encoding="utf-8"))}.values())
    origin_list = [t for t, _ in all_origins]
    import bisect

    def near_other(eid):
        t = events[eid]["origin_ms"]
        lo, hi = bisect.bisect_left(origin_list, t - NEIGHBOUR_MS), bisect.bisect_right(origin_list, t + NEIGHBOUR_MS)
        return any(e != eid for _, e in all_origins[lo:hi])

    rules = cfgmod.load(a.rules).raw
    params1 = uc1.Params.from_rules(rules)
    params2 = uc2.Params.from_rules(rules)
    params4 = uc4.Params.from_config(cfgmod.load(a.uc4_config).raw, int(rules["uc2"]["window_ms"]))
    sens = uc1.load_sensitivities(os.path.join(a.assets, "data", "stations.csv"))
    stations = uc2.load_stations(os.path.join(a.assets, "data", "stations.csv"))
    picks = defaultdict(list)
    for w in windows:
        picks[w["seed_id"]].append((w["pick_ms"], w["event_id"]))

    clusters = clusters_of(windows, a.cluster_gap_s * 1000)
    rows, unscored, report_counts = [], [], Counter()
    parity = {"candidates_checked": 0, "windows_checked": 0, "windows_equal": 0, "candidates_equal": 0, "not_in_one_trace": 0,
              "max_abs_difference_pd": 0.0, "max_abs_difference_tauc": 0.0, "max_abs_difference_features": 0.0}
    chunks_total = samples_total = union_samples = overlap_pairs = overlap_unmerged = 0
    unmerged_detail, rounding_only = [], 0
    triggers_on, features_status = 0, Counter()
    candidates_n = 0
    cand_per_cluster = []

    for ci, cluster in enumerate(clusters):
        by_seed = defaultdict(list)
        for w in cluster:
            by_seed[w["seed_id"]].append(w)
        blobs, chunk_list = {}, []
        for seed, ws in sorted(by_seed.items()):
            ws.sort(key=lambda w: w["start"])
            for prev, cur in zip(ws, ws[1:]):
                overlap_pairs += cur["start"] < prev["end"]
            blobs[seed] = b"".join(open(os.path.join(a.assets, "data", w["path"]), "rb").read() for w in ws)
            got = list(sh.miniseed_to_chunks(blobs[seed]))
            n = sum(len(c["samples"]) for c in got)
            span, seg_start, seg_len, joins = 0, None, 0, 0  # the samples of the merged trace: a chain of overlapping windows is one segment
            for w in ws:
                npts = (w["end"] - w["start"]) // 10
                if seg_start is not None and w["start"] < seg_start + seg_len * 10:
                    joins += 1
                    seg_len = max(seg_len, int(math.floor((w["start"] - seg_start) / 10 + 0.5)) + npts)
                else:
                    span += seg_len
                    seg_start, seg_len = w["start"], npts
            span += seg_len
            union_samples += span
            samples_total += n
            rounding_only += n != span and abs(n - span) <= joins  # sub-millisecond start times: at most one sample per join
            if abs(n - span) > joins:
                overlap_unmerged += 1
                if len(unmerged_detail) < 12:
                    unmerged_detail.append({"cluster": ci, "seed_id": seed, "samples_fed": n, "samples_in_union": span,
                                            "windows": [[w["start"], w["end"], w["event_id"]] for w in ws],
                                            "chunk_starts": [[c["start_event_ms"], len(c["samples"])] for c in got][:3]})
            chunk_list += got
        # the stream in the producer's order: a heartbeat before a chunk that ends at the same time
        first_due = min(c["start_event_ms"] + len(c["samples"]) * 10 for c in chunk_list)
        last_end = max(c["start_event_ms"] + len(c["samples"]) * 10 for c in chunk_list)
        h0 = first_due - first_due % 1000
        stream = [(h, 0, "", 0, ("hb", h)) for h in range(h0, last_end + 3000, 1000)]
        for c in chunk_list:
            end = c["start_event_ms"] + len(c["samples"]) * 10
            stream.append((end, 1, c["seed_id"], c["start_event_ms"], ("chunk", c)))
        stream.sort(key=lambda x: x[:4])
        chunks_total += len(chunk_list)
        part = uc1.Uc1Partition(params1, sens, uc4.FeatureParams(params4.window_ms, params4.incomplete_after_ms))
        out1 = []
        for due, _, _, _, (kind, item) in stream:
            if kind == "hb":
                out1 += part.heartbeat(item)
            else:
                out1 += part.chunk(item["seed_id"], item["start_event_ms"], item["samples"], item["sampling_rate"], wall_ms=due)
        out1 += part.heartbeat(last_end + 70_000)  # past the incomplete limit of the last windows
        trig = sorted((r for r in out1 if r["record_type"] == uc1.TRIGGER), key=lambda r: (r["trigger_event_ms"], r["seed_id"], r["kind"]))
        feats = [r for r in out1 if r["record_type"] == uc4.FEATURES]
        triggers_on += sum(r["kind"] == "TRIGGER_ON" for r in trig)
        features_status.update(r["status"] for r in feats)
        log = [{"type": "trigger", "seed_id": r["seed_id"], "kind": r["kind"], "trigger_event_ms": r["trigger_event_ms"]} for r in trig]
        log += [{"type": "trigger_features", **{k: r[k] for k in ("seed_id", "trigger_event_ms", "status", "pd", "tauc",
                                                                  "third_chunk_arrival_wall_ms", "ready_wall_ms")}} for r in feats]
        log.append({"type": "end_of_input"})
        core2, core4 = uc4_groups.GroupTracingUc2(params2, stations, 1), uc4.Uc4(params4, stations, None)
        out = []
        for m in log:
            out += uc4.step(core2, core4, m, None)
        prelim = [r for r in out if r["record_type"] == uc2.CANDIDATE and r["state"] == uc2.PRELIMINARY]
        if ci in a.dump_cluster:
            os.makedirs(a.out, exist_ok=True)
            with open(os.path.join(a.out, f"cluster_{ci}.json"), "w", encoding="utf-8", newline="\n") as f:
                json.dump({"cluster": ci, "log": [m for m in log if m["type"] == "trigger"], "candidates": prelim}, f)
        candidates_n += len(prelim)
        cand_per_cluster.append(len(prelim))
        unscored += [{**r, "cluster": ci} for r in out if r["record_type"] == uc4.UNSCORED]
        segments = None
        for r in out:
            if r["record_type"] != uc4.TRAINING_ROW:
                continue
            f = r["features"]
            row = {"candidate_id": r["candidate_id"], "cluster": ci, "first_trigger_event_ms": r["first_trigger_event_ms"],
                   "state_event_ms": r["state_event_ms"], "stations": r["stations"], "trigger_event_ms": r["trigger_event_ms"],
                   "consistent": r["consistent"], **f}
            rows.append(row)
            if int(hashlib.sha1(r["candidate_id"].encode()).hexdigest()[:8], 16) % a.parity_modulus == 0:
                segments = segments or {s: trace_segments(b) for s, b in blobs.items()}
                pds, taus, ok = [], [], True
                for i, (s, t) in enumerate(zip(r["stations"], r["trigger_event_ms"]), 1):
                    counts = whole_trace_window(segments[s], t)
                    if counts is None:
                        parity["not_in_one_trace"] += 1
                        ok = False
                        continue
                    pd, tauc = dsp.pd_tauc(dsp.counts_to_velocity(counts, sens[s]))
                    parity["windows_checked"] += 1
                    same = pd == f[f"pd_{i}"] and tauc == f[f"tauc_{i}"]
                    parity["windows_equal"] += same
                    parity["max_abs_difference_pd"] = max(parity["max_abs_difference_pd"], abs(pd - f[f"pd_{i}"]))
                    parity["max_abs_difference_tauc"] = max(parity["max_abs_difference_tauc"], abs(tauc - f[f"tauc_{i}"]))
                    pds.append(pd)
                    taus.append(tauc)
                if ok:
                    want = uc4.window_features(stations, r["stations"], pds, taus)
                    parity["candidates_checked"] += 1
                    diff = max(abs(want[k] - f[k]) for k in uc4.FEATURE_NAMES)
                    parity["candidates_equal"] += diff == 0.0
                    parity["max_abs_difference_features"] = max(parity["max_abs_difference_features"], diff)
        if (ci + 1) % 50 == 0 or ci + 1 == len(clusters):
            print(f"cluster {ci + 1}/{len(clusters)}: {len(rows)} rows, {candidates_n} candidates, {time.perf_counter() - started:.0f} s", file=sys.stderr, flush=True)

    # -------------------------------------------------------------------------------- labels and exclusions
    def confirmed(seed, t):
        return {e for p, e in picks[seed] if abs(t - p) <= PICK_TOLERANCE_MS}

    kept, excluded = [], Counter()
    excl_by_bin, excl_by_station = defaultdict(Counter), defaultdict(Counter)
    for r in rows:
        sets = [confirmed(s, t) for s, t in zip(r["stations"], r["trigger_event_ms"])]
        reason, eid = None, None
        if not r["consistent"]:
            reason = "membership_rule_differs_from_uc2"
        elif any(len(s) == 0 for s in sets):
            reason = "member_trigger_not_on_a_pick"
        elif any(len(s) > 1 for s in sets):
            reason = "member_trigger_confirms_several_events"
        elif len({next(iter(s)) for s in sets}) != 1:
            reason = "members_confirm_different_events"
        else:
            eid = next(iter(sets[0]))
            if near_other(eid):
                reason = "event_within_90s_of_another_event"
        ev = events.get(eid)
        r["event_id"] = eid
        r["magnitude"] = ev["magnitude"] if ev else None
        r["origin_ms"] = ev["origin_ms"] if ev else None
        yr = year_of(ev["origin_ms"]) if ev else year_of(r["first_trigger_event_ms"])
        r["year"] = yr
        r["split"] = "train" if ty0 <= yr <= ty1 else ("valid" if vy0 <= yr <= vy1 else "other")
        r["exclusion"] = reason
        r["usable"] = reason is None
        if reason:
            excluded[reason] += 1
            b = mag_bin(ev["magnitude"]) if ev else "no event"
            excl_by_bin[reason][b] += 1
            excl_by_station[reason][r["stations"][0]] += 1
        else:
            kept.append(r)
    rows.sort(key=lambda r: (r["first_trigger_event_ms"], r["candidate_id"]))

    per_event = Counter(r["event_id"] for r in kept)
    ev_rows = []
    for eid, e in sorted(events.items()):
        why = None
        if per_event[eid] == 0:
            if e["usable_windows"] < 3:
                why = "fewer_than_3_usable_windows"
            elif near_other(eid):
                why = "event_within_90s_of_another_event"
            else:
                why = "no_candidate_with_three_confirmed_valid_windows"
        ev_rows.append({**e, "year": year_of(e["origin_ms"]), "bin": mag_bin(e["magnitude"]), "usable_rows": per_event[eid], "no_row_reason": why,
                        "near_other_event": near_other(eid)})

    def table(items, key_a, key_b):
        out = defaultdict(Counter)
        for it in items:
            out[key_a(it)][key_b(it)] += 1
        return {str(k): dict(sorted(v.items())) for k, v in sorted(out.items())}

    usable_train = [r for r in kept if r["split"] == "train"]
    usable_valid = [r for r in kept if r["split"] == "valid"]
    report = {
        "years": a.years, "train_years": a.train_years, "valid_years": a.valid_years,
        "index_events": len(events), "index_windows_ok": len(windows), "windows_ok_by_year": dict(sorted(Counter(year_of(events[w["event_id"]]["origin_ms"]) for w in windows).items())),
        "clusters": len(clusters), "cluster_gap_s": a.cluster_gap_s, "same_station_overlapping_window_pairs": overlap_pairs,
        "station_streams_with_a_one_sample_rounding_difference_at_a_join": rounding_only,
        "station_streams_where_samples_fed_differ_from_the_union_by_more_than_the_joins": overlap_unmerged, "union_difference_detail": unmerged_detail,
        "chunks": chunks_total, "samples_fed": samples_total, "samples_in_union_of_windows": union_samples,
        "trigger_on": triggers_on, "feature_records_by_status": dict(sorted(features_status.items())),
        "candidates_preliminary": candidates_n, "uc4_unscored": dict(Counter(r["reason"] for r in unscored)), "candidates_with_three_valid_windows": len(rows),
        "excluded_by_reason": dict(sorted(excluded.items())),
        "excluded_by_reason_and_magnitude_bin": {k: dict(sorted(v.items())) for k, v in sorted(excl_by_bin.items())},
        "excluded_by_reason_and_first_station": {k: dict(sorted(v.items())) for k, v in sorted(excl_by_station.items())},
        "rows_usable": len(kept), "rows_usable_train": len(usable_train), "rows_usable_valid": len(usable_valid),
        "rows_usable_by_year_and_bin": table(kept, lambda r: r["year"], lambda r: mag_bin(r["magnitude"])),
        "events_with_a_usable_row": len(per_event), "events_without_a_row_by_reason": dict(Counter(e["no_row_reason"] for e in ev_rows if e["no_row_reason"])),
        "events_without_a_row_by_bin": dict(sorted(Counter(e["bin"] for e in ev_rows if e["no_row_reason"]).items())),
        "rows_per_event": dict(sorted(Counter(per_event.values()).items())),
        "rows_with_inconsistent_members": sum(not r["consistent"] for r in rows),
        "train_magnitude_min_max": [min(r["magnitude"] for r in usable_train), max(r["magnitude"] for r in usable_train)] if usable_train else None,
        "valid_magnitude_min_max": [min(r["magnitude"] for r in usable_valid), max(r["magnitude"] for r in usable_valid)] if usable_valid else None,
        "feature_parity_with_unchunked_trace": parity,
        "seconds": round(time.perf_counter() - started, 1),
    }
    os.makedirs(a.out, exist_ok=True)

    def dump(name, items):
        with open(os.path.join(a.out, name), "w", encoding="utf-8", newline="\n") as f:
            f.writelines(json.dumps(r, sort_keys=True) + "\n" for r in items)

    dump("rows.jsonl", rows)
    dump("unscored.jsonl", unscored)
    dump("events.jsonl", ev_rows)
    with open(os.path.join(a.out, "report.json"), "w", encoding="utf-8", newline="\n") as f:
        json.dump(report, f, indent=1)
    print(json.dumps(report, indent=1))
    bad = overlap_unmerged or parity["windows_equal"] != parity["windows_checked"] or parity["not_in_one_trace"]
    if bad:
        print("CHECK FAILED: see report.json (overlap merge, parity or members)", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
