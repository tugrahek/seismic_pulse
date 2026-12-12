"""Offline acceptance check of the UC3 core on the real catalog feed (host, no cluster, nothing is written but the report).

  python -B scripts/check_uc3_core.py --out out/logs/p5a_uc3_core_check.json

Two passes of src/seismic/uc3.py over the whole feed of course-assets-v1/data/catalog_feed.csv (publications and slot ticks as the
reference producer sends them, no heartbeats): with the values of Phase 5a (max_mag_7d over events of M >= 1.5, pseudo count 0.5) and
with those of conf/uc3.v1.json (the course-literal ones: max_mag_7d over every event, no pseudo count). For each, then:
  1. features and base rate of ALL 140 cells at the first live slot (2019-07-04T00:00Z) and at 200 random slots between 2001 and
     2019 equal a recomputation that keeps no state: it rebuilds the latest version of every event known at the slot from the raw
     rows with numpy (cell ids from the course scorer) and counts. Three named cells are listed at the first live slot.
  2. the labels the core decides for every (cell, slot) of 2018 and 2019 (408,800 pairs) equal the course scorer's rule:
     scorer.labels() on the final catalog, y = any origin in (t, t + 7 days].
Exit code 0 only if every comparison agrees."""
import argparse
import csv
import dataclasses
import json
import os
import random
import sys
import time
from datetime import datetime, timezone

import numpy as np

sys.dont_write_bytecode = True  # the course package is read-only
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ASSETS = os.path.join(ROOT, "course-assets-v1")
for p in (os.path.join(ASSETS, "seismohelpers", "python"), os.path.join(ROOT, "src"), os.path.join(ROOT, "src", "replay"),
          os.path.join(ASSETS, "scorer")):
    sys.path.insert(0, p)
import catalog_history  # noqa: E402
import scorer  # noqa: E402
from seismic import uc3  # noqa: E402

DATA = os.path.join(ASSETS, "data")
MS = lambda s: int(datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() * 1000)
FIRST_LIVE = MS("2019-07-04T00:00:00Z")
NAMED = {"Ridgecrest": "35.5_-118.0", "Los Angeles basin": "33.5_-118.5", "San Bernardino": "34.0_-117.5"}
FEATURES = ("n_1d", "n_7d", "n_30d", "n_m3_30d", "max_mag_7d", "hours_since_m3", "rate_ratio_7d", "fault_km")


class Oracle:
    """The raw rows of the feed as arrays; features at a time t from scratch."""

    def __init__(self, cells):
        self.cells = cells
        rows = []
        with open(os.path.join(DATA, "catalog_feed.csv"), encoding="utf-8", newline="") as f:
            for r in csv.DictReader(f):
                if r["is_slot_tick"] != "true":
                    rows.append(r)
        self.start = MS("2000-01-01T00:00:00Z")           # the first tick of the feed
        ids = {}
        eid = np.array([ids.setdefault(r["event_id"], len(ids)) for r in rows], dtype=np.int64)
        version = np.array([int(r["version"]) for r in rows], dtype=np.int64)
        order = np.lexsort((version, eid))
        pick = lambda values, dtype: np.array([values[i] for i in order], dtype=dtype)
        self.eid, self.version = eid[order], version[order]
        self.avail = pick([MS(r["available_at"]) for r in rows], np.int64)
        self.origin = pick([MS(r["origin_time"]) for r in rows], np.int64)
        self.mag = pick([float(r["magnitude"]) for r in rows], np.float64)
        index = {c: i for i, (c, _) in enumerate(cells)}
        self.cell = pick([index.get(scorer.cell_id(float(r["lat"]), float(r["lon"])), -1) for r in rows], np.int64)
        self.fault = np.array([fault for _, fault in cells])

    def at(self, t: int, max_mag_min: float = 0.0, pseudo_count: float = 0.0) -> dict:
        idx = np.flatnonzero(self.avail <= t)
        ev = self.eid[idx]
        last = idx[np.r_[ev[1:] != ev[:-1], True]]          # the highest version known at t of every event
        origin, mag, cell = self.origin[last], self.mag[last], self.cell[last]
        keep = cell >= 0
        origin, mag, cell = origin[keep], mag[keep], cell[keep]
        big = mag >= max_mag_min                              # events that may set max_mag_7d
        counted = mag >= 1.5                                  # events that are counted
        in7_max = (origin > t - 7 * uc3.DAY) & big
        n = len(self.cells)
        count = lambda window: np.bincount(cell[counted & (origin > t - window)], minlength=n)
        day = uc3.DAY
        m3 = mag >= 3.0
        last_m3 = np.full(n, -1, dtype=np.int64)
        np.maximum.at(last_m3, cell[m3], origin[m3])
        max_mag = np.zeros(n)
        np.maximum.at(max_mag, cell[in7_max], mag[in7_max])
        weeks, days = max((t - self.start) / uc3.WEEK, 1.0), max((t - self.start) / day, 1.0)
        n7 = count(7 * day)
        hours = np.where(last_m3 < 0, 8760.0, np.minimum((t - last_m3) / 3_600_000, 8760.0))
        total15 = np.bincount(cell[counted], minlength=n)
        total3 = np.bincount(cell[m3], minlength=n)
        weekly = (total15 + pseudo_count) / weeks
        return {"n_1d": count(day), "n_7d": n7, "n_30d": count(30 * day),
                "n_m3_30d": np.bincount(cell[m3 & (origin > t - 30 * day)], minlength=n), "max_mag_7d": max_mag,
                "hours_since_m3": hours, "rate_ratio_7d": np.divide(n7, weekly, out=np.zeros(n), where=weekly > 0),
                "fault_km": self.fault, "baseline": 1.0 - np.exp(-7.0 * ((total3 + pseudo_count) / days))}


def run_config(name, p, wanted, cells, oracle, by_cell, mmin, pc):
    t0 = time.time()
    core, kept, decided = uc3.Uc3(p), {}, {}
    n_messages = n_labels = 0
    lo, hi = MS("2018-01-01T00:00:00Z"), MS("2020-01-01T00:00:00Z")
    for _, m, _ in catalog_history.messages(os.path.join(DATA, "catalog_feed.csv"), 0, uc3.END_OF_TIME):
        n_messages += 1
        for r in core.feed(m):
            if r["record_type"] == "profile" and r["event_ms"] in wanted:
                kept.setdefault(r["event_ms"], {})[r["entity_id"]] = r
            elif r["record_type"] == "label":
                n_labels += 1
                if lo <= r["event_ms"] < hi:
                    decided[(r["event_ms"], r["entity_id"])] = r["label"]
    core_seconds = time.time() - t0
    worst, compared = 0.0, 0
    for t in wanted:
        want = oracle.at(t, mmin, pc)
        for i, (c, _) in enumerate(cells):
            got = kept[t][c]
            for k in FEATURES:
                w, g = float(want[k][i]), got["features"][k]
                worst = max(worst, abs(w - g) / max(1.0, abs(w)))
                if abs(w - g) > 1e-9 * max(1.0, abs(w)):
                    sys.exit(f"DIFFERENT {k} at {t} in {c} ({name}): core {g} oracle {w}")
            if abs(float(want["baseline"][i]) - got["baseline"]) > 1e-12:
                sys.exit(f"DIFFERENT baseline at {t} in {c} ({name})")
            compared += 1
    first = {n: {k: kept[FIRST_LIVE][c]["features"][k] for k in ("n_1d", "n_7d", "n_30d", "n_m3_30d", "max_mag_7d")}
             for n, c in NAMED.items()}
    day7 = 7 * uc3.DAY
    mismatches = pairs = positives = 0
    for t in range(lo, hi, 6 * uc3.HOUR):
        for c, _ in cells:
            y = 1 if any(t < o <= t + day7 for o in by_cell.get(c, [])) else 0
            pairs += 1
            positives += y
            if decided.get((t, c)) != y:
                mismatches += 1
    ok = mismatches == 0 and pairs == len(decided) == 408_800 and compared == len(wanted) * 140
    return {"ok": ok, "params": {"count_min_magnitude": p.count_min_magnitude, "max_mag_min_magnitude": p.max_mag_min_magnitude,
                                 "pseudo_count": p.pseudo_count},
            "messages_fed": n_messages, "core_seconds": round(core_seconds, 1), "late_ignored": core.late_ignored,
            "events_left_in_state": len(core.recent), "state_bytes_at_the_end": len(core.dump()),
            "feature_checks": {"slots": len(wanted), "cells_each": 140, "cell_slot_pairs": compared, "max_relative_difference": worst,
                               "first_live_slot": "2019-07-04T00:00:00Z", "first_live_slot_features_of_three_cells": first},
            "label_checks": {"pairs_compared": pairs, "decided_by_the_core": len(decided), "mismatches": mismatches,
                             "positive_labels": positives, "labels_decided_in_the_pass": n_labels}}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", required=True)
    ap.add_argument("--samples", type=int, default=200)
    ap.add_argument("--seed", type=int, default=7)
    a = ap.parse_args()
    with open(os.path.join(ROOT, "conf", "uc3.v1.json"), encoding="utf-8") as f:
        raw = json.load(f)
    raw["uc3"]["regions_geojson"] = os.path.join(DATA, "regions.geojson")
    cells = uc3.load_cells(raw["uc3"]["regions_geojson"])
    slots = list(range(MS("2001-01-01T00:00:00Z"), MS("2019-12-31T18:00:00Z") + 1, 6 * uc3.HOUR))
    wanted = sorted(set(random.Random(a.seed).sample(slots, a.samples)) | {FIRST_LIVE})
    window = dict(emit_from_ms=MS("2001-01-01T00:00:00Z"), warmup_until_ms=FIRST_LIVE, emit_until_ms=uc3.END_OF_TIME)
    oracle = Oracle(cells)
    by_cell = scorer.labels(scorer.final_catalog(DATA), None)
    configs = {"phase_5a_values": ({"max_mag_min_magnitude": 1.5, "pseudo_count": 0.5}, 1.5, 0.5),
               "conf_uc3_v1_course_literal": (None, 0.0, 0.0)}
    result = {"ok": True, "run_id": None, "run": "offline check of the core on the course feed: no cluster, no run id", "passes": {}}
    for name, (overrides, mmin, pc) in configs.items():
        p = dataclasses.replace(uc3.Params.from_config(raw, "training", cells=cells, overrides=overrides), **window)
        result["passes"][name] = run_config(name, p, set(wanted), cells, oracle, by_cell, mmin, pc)
        result["ok"] &= result["passes"][name]["ok"]
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        f.write(json.dumps(result, indent=1) + "\n")
    print(json.dumps(result, indent=1))
    sys.exit(0 if result["ok"] else 1)


if __name__ == "__main__":
    main()
