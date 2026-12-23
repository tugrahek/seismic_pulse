"""The pick denominators of every UC1 recall in the report, against the picks of the run's whole station set. Host only, no cluster.

The course scorer (course-assets-v1/scorer/scorer.py, uc1(), lines 107-108) keeps only the picks of stations that have at least one
TRIGGER_ON in the run: `picks = [p for p in picks if p["seed_id"] in seeds]` with `seeds` = the stations of the run's triggers. A station
that ran but never triggered drops out of the denominator. This script recounts, for each scored run of the report, the P picks of the
run's whole station set with the scorer's own other filters (phase P, HHZ, window, station-day not missing in the manifest) and compares.

  python -B scripts/p9_recall_denominators.py       writes docs/results/p9-recall-denominators.json

For the Experiment 2 cell with too-late chunks (p7i-b-j5l1r1) the stations with a TRIGGER_ON are read from the local export of the run
(out/export/p7i-b, the files the scorer read)."""
import csv
import glob
import hashlib
import json
import os
import sys
from collections import Counter
from datetime import datetime, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
A = os.path.join(ROOT, "course-assets-v1", "data")
RES = os.path.join(ROOT, "docs", "results")
OUT = os.path.join(RES, "p9-recall-denominators.json")
DEV = ("CLC", "TOW2", "SRT", "JRC2", "SLA")                    # the course's Dev tier (stations.csv dev_tier = yes)
HOUR = ("2019-07-06T02:45:00Z", "2019-07-06T03:45:00Z")         # Experiments 2 and 4
J5L1_EXPORT = os.path.join(ROOT, "out", "export", "p7i-b", "seismic", "live", "triggers_avro", "rule_version=v1", "dt=2019-07-06")


def ms(s):
    return int(datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() * 1000)


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def load(name):
    with open(os.path.join(RES, name), encoding="utf-8") as f:
        return json.load(f)


def build():
    stations = list(csv.DictReader(open(os.path.join(A, "stations.csv"), encoding="utf-8")))
    all40 = {r["seed_id"] for r in stations}
    dev = {r["seed_id"] for r in stations if r["dev_tier"] == "yes"}
    assert {s.split(".")[1] for s in dev} == set(DEV)
    have = {(r["seed_id"], r["date"]) for r in csv.DictReader(open(os.path.join(A, "manifest.csv"), encoding="utf-8")) if r["status"] != "missing"}
    picks = [(r["seed_id"], int(r["pick_ms"])) for r in csv.DictReader(open(os.path.join(A, "picks_2019-07-04_17.csv"), encoding="utf-8"))
             if r["phase"] == "P" and r["seed_id"].endswith("HHZ")]

    def count(st, t0, t1):
        c = Counter()
        for s, p in picks:
            if s in st and t0 <= p < t1 and (s, datetime.fromtimestamp(p / 1000, tz=timezone.utc).date().isoformat()) in have:
                c[s] += 1
        return c

    runs = []

    def add(section, run_id, st_name, st, window, scorer_uc1):
        c = count(st, ms(window[0]), ms(window[1]))
        runs.append({"section": section, "run_id": run_id, "stations_of_the_run": st_name, "window": list(window),
                     "scorer_picks": scorer_uc1["picks"], "scorer_matched": scorer_uc1["matched"], "scorer_recall": round(scorer_uc1["recall"], 4),
                     "picks_of_all_stations_of_the_run": sum(c.values()), "equal": scorer_uc1["picks"] == sum(c.values())})
        return c

    d = load("p2-uc1-live-dev-a.json")
    add("6 UC1, Dev day", d["run_id"], "5 Dev stations", dev, d["window"], d["uc1"])
    for day, r in load("p8e-14day.json")["days"].items():
        add("6 UC1 and Appendix A, 14 days", r["run_id"], "40 stations", all40, r["window"], r["uc1"])
    hour_counts = None
    for r in load("p7i-late-data.json")["runs"]:
        if "scorer" in r:
            s = r["scorer"]
            hour_counts = add("11 Experiment 2", r["run_id"], "40 stations", all40, HOUR,
                              {"picks": s["uc1_picks"], "matched": s["uc1_matched"], "recall": s["uc1_recall"]})
    x = load("p7k-reprocessing-v2.json")["scorer"]
    for rid in ("p7-exp1b-0706-live", "p7k-b-r2", "p7k-b-v2"):
        add("12 Experiment 3", rid, "40 stations", all40, ("2019-07-06T00:00:00Z", "2019-07-07T00:00:00Z"), x[rid]["uc1"])

    # the cell whose denominator differs: which stations triggered
    import fastavro
    t0, t1 = ms(HOUR[0]), ms(HOUR[1])
    trig = Counter()
    files = sorted(glob.glob(os.path.join(J5L1_EXPORT, "part-p7i-b-j5l1r1-*.avro")))
    for f in files:
        with open(f, "rb") as fh:
            for rec in fastavro.reader(fh):
                if rec["run_id"] == "p7i-b-j5l1r1" and rec["kind"] == "TRIGGER_ON" and t0 <= rec["trigger_event_ms"] < t1:
                    trig[rec["seed_id"]] += 1
    j = next(r for r in runs if r["run_id"] == "p7i-b-j5l1r1")
    detail = {"run_id": "p7i-b-j5l1r1", "stations_with_a_trigger_on": dict(sorted(trig.items())), "stations_with_a_trigger_on_n": len(trig),
              "picks_of_those_stations": sum(hour_counts[s] for s in trig), "stations_with_picks_in_the_hour": sum(1 for v in hour_counts.values() if v),
              "scorer_matched": j["scorer_matched"], "scorer_picks": j["scorer_picks"],
              "recall_on_all_picks_own_calculation": round(j["scorer_matched"] / j["picks_of_all_stations_of_the_run"], 3),
              "recall_on_all_picks_note": "our own calculation: the scorer's matched count over the picks of all 40 stations; not a scorer figure",
              "export_files": len(files)}
    differ = [r["run_id"] for r in runs if not r["equal"]]
    return {"what": "pick denominators of the UC1 recalls in the report against the picks of all stations of each run",
            "generated_by": "scripts/p9_recall_denominators.py",
            "scorer_rule": "course-assets-v1/scorer/scorer.py uc1(), lines 107-108: only picks of stations with at least one TRIGGER_ON in the run are counted",
            "runs": runs, "runs_checked": len(runs), "runs_where_the_denominator_differs": differ, "differing_run_detail": detail,
            "not_affected_by_the_rule": {
                "uc2_catalog_recall_m2_5_within_100km": "denominator = catalog events M >= 2.5 within 100 km of the array centre (scorer.py lines 180-183)",
                "uc4_hits_misses": "event set = catalog events M >= 4 within 100 km (scorer.py line 261)",
                "uc1_dev_day_hourly_recall_0_54_0_63": "own analysis (src/replay/diagnose_uc1.py line 97: picks of every station with a trigger record in the day); all 5 Dev stations triggered that day"},
            "sources_sha256": {os.path.relpath(p, ROOT).replace(os.sep, "/"): sha256(p) for p in (
                os.path.join(A, "picks_2019-07-04_17.csv"), os.path.join(A, "manifest.csv"), os.path.join(A, "stations.csv"),
                os.path.join(ROOT, "course-assets-v1", "scorer", "scorer.py"))}}


def main():
    r = build()
    with open(OUT, "w", encoding="utf-8", newline="\n") as f:
        json.dump(r, f, indent=1)
        f.write("\n")
    print(json.dumps({"runs_checked": r["runs_checked"], "differ": r["runs_where_the_denominator_differs"], "detail": r["differing_run_detail"]}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
