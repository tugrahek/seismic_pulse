"""UC4 training rows: the excluded candidates by magnitude bin and by station (report section 9). Host only, no cluster.

Source: the local 6c rows (out/p6c/rows-c1, tag c1 of docs/results/p6c-uc4-training-c1.json) with the exclusion reasons as corrected in 6d
(ROADMAP, Phase 6c results, "Correction (6d)": the 3 candidates "membership_rule_differs_from_uc2" fall under the pick tolerance, so the
reasons read 269 / 8 / 1 / 0). The correction is applied here and checked candidate by candidate against the rows that the builder wrote
again after the 6d fix (out/p6c/rows-d1). The 60 candidates with an incomplete window come from unscored.jsonl.

A candidate excluded for the pick tolerance or for mixed events has no confirmed event (the builder writes "no event"): its magnitude bin is
the bin of the training event of its cluster (the builder's own clusters of the course index, src/replay/uc4_training_rows.py
clusters_of, gap 120 s), or "several events in the cluster" when the cluster holds windows of more than one event. Stations: the first
station of the candidate and each of its three member stations (the incomplete candidates record no stations).

  python -B scripts/p9_uc4_exclusions.py            writes docs/results/p9-uc4-exclusions.json
"""
import hashlib
import json
import os
import sys
from collections import Counter, defaultdict

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src", "replay"))
import uc4_training_rows as builder  # noqa: E402  (only read_index, clusters_of, mag_bin: no obspy, no Spark)

C1 = os.path.join(ROOT, "out", "p6c", "rows-c1")
D1 = os.path.join(ROOT, "out", "p6c", "rows-d1")
INDEX = os.path.join(ROOT, "course-assets-v1", "data", "training_windows", "index.csv")
OUT = os.path.join(ROOT, "docs", "results", "p9-uc4-exclusions.json")
CORRECTION_6D = {"membership_rule_differs_from_uc2": "member_trigger_not_on_a_pick"}
REASONS = ("member_trigger_not_on_a_pick", "event_within_90s_of_another_event", "members_confirm_different_events",
           "membership_rule_differs_from_uc2")
FUNNEL = {"member_trigger_not_on_a_pick": 269, "event_within_90s_of_another_event": 8, "members_confirm_different_events": 1,
          "membership_rule_differs_from_uc2": 0, "incomplete": 60}                # ROADMAP 6c "Correction (6d)"; p6c-uc4-training-c1.json
SEVERAL = "several events in the cluster"


def jsonl(path):
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def cluster_events(years=(2010, 2018), gap_s=120):
    """cluster index -> {event_id: magnitude}, the builder's clusters of the course index."""
    events, windows = builder.read_index(INDEX, *years)
    out = {}
    for ci, cl in enumerate(builder.clusters_of(windows, gap_s * 1000)):
        out[ci] = {w["event_id"]: events[w["event_id"]]["magnitude"] for w in cl}
    return out


def bin_of(row, clusters):
    if row.get("event_id") and row.get("magnitude") is not None:
        return builder.mag_bin(float(row["magnitude"])), row["event_id"]
    evs = clusters[row["cluster"]]
    if len(evs) == 1:
        (eid, m), = evs.items()
        return builder.mag_bin(m), eid
    return SEVERAL, None


def build():
    c1, d1 = jsonl(os.path.join(C1, "rows.jsonl")), jsonl(os.path.join(D1, "rows.jsonl"))
    unscored = [r for r in jsonl(os.path.join(C1, "unscored.jsonl")) if r.get("reason") == "incomplete"]
    unscored_d1 = [r for r in jsonl(os.path.join(D1, "unscored.jsonl")) if r.get("reason") == "incomplete"]
    clusters = cluster_events()

    corrected = {r["candidate_id"]: CORRECTION_6D.get(r["exclusion"], r["exclusion"]) for r in c1}
    rebuilt = {r["candidate_id"]: r["exclusion"] for r in d1}
    differ = sorted(k for k in set(corrected) | set(rebuilt) if corrected.get(k, "missing") != rebuilt.get(k, "missing"))

    excluded = [dict(r, exclusion=corrected[r["candidate_id"]]) for r in c1 if corrected[r["candidate_id"]]]
    by_reason = Counter(r["exclusion"] for r in excluded)
    by_bin, by_first, by_member = defaultdict(Counter), defaultdict(Counter), defaultdict(Counter)
    events_by_bin = defaultdict(lambda: defaultdict(set))
    for r in excluded:
        b, eid = bin_of(r, clusters)
        by_bin[r["exclusion"]][b] += 1
        if eid:
            events_by_bin[r["exclusion"]][b].add(eid)
        by_first[r["exclusion"]][r["stations"][0]] += 1
        for s in r["stations"]:
            by_member[r["exclusion"]][s] += 1
    inc_bin = Counter(bin_of({"cluster": r["cluster"]}, clusters)[0] for r in unscored)

    def total(col):
        return Counter({k: sum(v.get(k, 0) for v in col.values()) for k in {k for v in col.values() for k in v}})

    all_bin = total(by_bin)
    all_first = total(by_first)
    totals = {k: by_reason.get(k, 0) for k in REASONS}
    totals["incomplete"] = len(unscored)
    checks = {
        "totals_equal_the_committed_funnel": totals == FUNNEL,
        "corrected_6c_reasons_equal_the_6d_rows_per_candidate": not differ,
        "candidates_that_differ": differ,
        "incomplete_equal_in_6c_and_6d_rows": sorted(r["candidate_id"] for r in unscored) == sorted(r["candidate_id"] for r in unscored_d1),
        "every_bin_total_equals_its_reason_total": all(sum(by_bin[k].values()) == by_reason[k] for k in by_reason),
        "every_first_station_total_equals_its_reason_total": all(sum(by_first[k].values()) == by_reason[k] for k in by_reason),
        "member_station_counts_are_three_per_candidate": all(sum(by_member[k].values()) == 3 * by_reason[k] for k in by_reason),
        "usable_rows": sum(1 for r in c1 if r["exclusion"] is None),
    }
    srt = lambda c: dict(sorted(c.items(), key=lambda kv: (-kv[1], kv[0])))           # noqa: E731
    bins = lambda c: {b: c[b] for b in sorted(c, key=lambda b: (b == SEVERAL, b))}    # noqa: E731
    return {
        "what": "UC4 training candidates excluded from the training rows, by magnitude bin and by station (tag c1, 2010-2018 windows)",
        "generated_by": "scripts/p9_uc4_exclusions.py",
        "source_rows": "out/p6c/rows-c1 (local, the rows of docs/results/p6c-uc4-training-c1.json) with the 6d correction; checked against out/p6c/rows-d1",
        "correction_6d": "the 3 candidates 'membership_rule_differs_from_uc2' of 6c are counted under 'member_trigger_not_on_a_pick' (ROADMAP, Phase 6c results, Correction (6d))",
        "magnitude_bin_rule": "the candidate's confirmed event when it has one (near-event exclusions); otherwise the training event of its cluster "
                              "(builder clusters, gap 120 s); '" + SEVERAL + "' when the cluster holds windows of more than one event",
        "totals": totals,
        "committed_funnel": FUNNEL,
        "excluded_by_reason_and_magnitude_bin": {k: bins(by_bin[k]) for k in REASONS if by_bin[k]},
        "excluded_events_by_reason_and_magnitude_bin": {k: {b: len(v) for b, v in sorted(events_by_bin[k].items())} for k in REASONS if events_by_bin[k]},
        "excluded_by_magnitude_bin_all_reasons": bins(all_bin),
        "incomplete_by_magnitude_bin": bins(inc_bin),
        "excluded_by_reason_and_first_station": {k: srt(by_first[k]) for k in REASONS if by_first[k]},
        "excluded_by_first_station_all_reasons": srt(all_first),
        "excluded_by_reason_and_member_station": {k: srt(by_member[k]) for k in REASONS if by_member[k]},
        "incomplete_by_station": "not recorded (the unscored records of the builder hold candidate id, cluster and first trigger time only)",
        "clusters_with_several_events": sum(1 for v in clusters.values() if len(v) > 1),
        "clusters": len(clusters),
        "checks": checks,
        "sources_sha256": {os.path.relpath(p, ROOT).replace(os.sep, "/"): sha256(p) for p in (
            os.path.join(C1, "rows.jsonl"), os.path.join(C1, "unscored.jsonl"), os.path.join(D1, "rows.jsonl"),
            os.path.join(D1, "unscored.jsonl"), INDEX)},
    }


def main():
    r = build()
    with open(OUT, "w", encoding="utf-8", newline="\n") as f:
        json.dump(r, f, indent=1)
        f.write("\n")
    print(json.dumps({"totals": r["totals"], "checks": r["checks"]}))
    ok = r["checks"]["totals_equal_the_committed_funnel"] and r["checks"]["corrected_6c_reasons_equal_the_6d_rows_per_candidate"]
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
