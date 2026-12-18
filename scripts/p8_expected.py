"""Phase 8d prep: the number of waveform messages a day of the 40 stations has to produce, derived from the files of the day.

The reference producer (course-assets-v1/producers/waveform_producer.py) writes, per day window [t0, t1):
  * one message per chunk of every station-day file of the day (seismohelpers.miniseed_to_chunks: 2 s grid, never across a gap), and
  * one heartbeat per event-second to each of the 12 partitions (86,400 x 12 = 1,036,800 for a whole day).
A source-missing station-day (status 'missing' in the course manifest.csv) has no file and so no chunks: it is a gap, it lowers the day's count.
The four days of Experiment 1 give the check: 4,276,481 (07-04), 4,276,365 (07-05), 4,234,578 (07-06), 4,245,808 (07-07) messages.

Two parts:
  count   (Linux container with ObsPy)  chunks per file of a day, from the files on disk  ->  data/p8_expected.json (local, not committed)
  the pure functions below (host, tested): messages of a day from the per-file chunk counts, gaps listed.

  p8_expected.py count --cache DIR --manifest-csv CSV --dates 2019-07-08,... --seeds-from-date 2019-07-04 --out FILE
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import sys

PARTITIONS = 12
SECONDS_PER_DAY = 86_400
HEARTBEATS_PER_DAY = PARTITIONS * SECONDS_PER_DAY      # next_hb runs from t0+1 s to t1 inclusive: 86,400 per partition


def day_messages(chunk_counts: dict[str, int], gaps: list[str], stations: list[str]) -> dict:
    """Expected messages of one day: the chunks of the stations that have a file, plus the heartbeats of the 12 partitions.
    chunk_counts: seed_id -> chunks of its file of the day; gaps: seed_ids whose file is source-missing (no chunks)."""
    missing = sorted(s for s in stations if s not in chunk_counts and s not in gaps)
    if missing:
        raise ValueError(f"stations with neither a file nor a listed gap: {missing}")
    extra = sorted(s for s in chunk_counts if s not in stations)
    if extra:
        raise ValueError(f"files of stations outside the set: {extra}")
    both = sorted(s for s in gaps if s in chunk_counts)
    if both:
        raise ValueError(f"a station is both a gap and has a file: {both}")
    chunks = sum(chunk_counts.values())
    return {"chunks": chunks, "heartbeats": HEARTBEATS_PER_DAY, "messages": chunks + HEARTBEATS_PER_DAY,
            "files": len(chunk_counts), "gaps": sorted(gaps)}


def load_expected(path: str) -> dict:
    """data/p8_expected.json: {'days': {date: {'files': {seed_id: chunks}, 'gaps': [seed_id]}}, 'stations': [...]}"""
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def expected_for_day(exp: dict, day: str) -> dict:
    d = exp["days"].get(day)
    if d is None:
        raise KeyError(f"no expected count for {day}")
    return day_messages(d["files"], d["gaps"], exp["stations"])


def check_against_manifest(exp: dict, manifest: dict, day: str) -> list[str]:
    """Problems between the files counted for a day and the SHA-256 manifest of the download (data/p8_manifest.json): the same files, none unreadable."""
    from datetime import date

    doy = date.fromisoformat(day).timetuple().tm_yday
    files = {r["seed_id"]: r for r in manifest["files"] if r["file"].endswith(f"{date.fromisoformat(day).year}{doy:03d}.ms")}
    d = exp["days"][day]
    problems = []
    for seed in d["files"]:
        if seed not in files:
            problems.append(f"{seed} {day}: counted but not in the manifest")
        elif not files[seed].get("ok"):
            problems.append(f"{seed} {day}: not ok in the manifest")
    for seed in files:
        if seed not in d["files"]:
            problems.append(f"{seed} {day}: in the manifest but not counted")
    return problems


# ------------------------------------------------------------------------------------------------ the count (container)
def count_file(path: str, t0: int, t1: int) -> int:
    sys.path.insert(0, os.path.join(os.environ.get("ASSETS", "/assets"), "seismohelpers", "python"))
    import seismohelpers as sh  # noqa: E402

    n = 0
    for c in sh.miniseed_to_chunks(path):
        if t0 <= c["start_event_ms"] < t1:
            n += 1
    return n


def run_count(a) -> int:
    from datetime import datetime, timezone

    rows = list(csv.DictReader(open(a.manifest_csv, encoding="utf-8")))
    stations = sorted(r["seed_id"] for r in rows if r["date"] == a.seeds_from_date and r["status"] != "missing")
    out = {"stations": stations, "days": {}}
    for day in a.dates.split(","):
        t0 = int(datetime.fromisoformat(day + "T00:00:00+00:00").timestamp() * 1000)
        t1 = t0 + SECONDS_PER_DAY * 1000
        files, gaps = {}, []
        for r in rows:
            if r["date"] != day or r["seed_id"] not in stations:
                continue
            if r["status"] == "missing":
                gaps.append(r["seed_id"])
                continue
            path = os.path.join(a.cache, os.path.basename(r["s3_key"]))
            files[r["seed_id"]] = count_file(path, t0, t1)
        out["days"][day] = {"files": files, "gaps": sorted(gaps)}
        m = day_messages(files, gaps, stations)
        print(json.dumps({"day": day, **m}), flush=True)
    with open(a.out, "w", encoding="utf-8") as f:
        json.dump(out, f, indent=1)
    return 0


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("count")
    c.add_argument("--cache", required=True)
    c.add_argument("--manifest-csv", required=True)
    c.add_argument("--dates", required=True)
    c.add_argument("--seeds-from-date", default="2019-07-04")
    c.add_argument("--out", required=True)
    a = ap.parse_args(argv[1:])
    return run_count(a)


if __name__ == "__main__":
    sys.exit(main(sys.argv))
