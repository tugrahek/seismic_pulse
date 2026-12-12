"""Feeds for the revision fixtures of Phase 5b: four small catalog feeds (catalog_feed.csv files in the course format) that the
history producer sends into scratch topics, so that the fixtures go through Kafka and Spark and not only through the core.

  python -B scripts/p5b_fixtures.py --out out/p5/fixtures

Each feed starts with a slot tick at 2019-07-08T00:00Z (where the long-term averages begin) and holds two background events in
the cells of the fixtures, then the fixture's own rows (and its 12:00 and 18:00 ticks). 'base' has no fixture event, only the
ticks: the deltas of the fixtures are measured against it, as the course fixtures say ("relative to the same cell without the
fixture events"). Feeds: base, m29 (revision_m29_to_m31.csv), moves (revision_moves_cell.csv), dup (duplicate_publication.csv)."""
import argparse
import csv
import os

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FIXTURES = os.path.join(ROOT, "course-assets-v1", "fixtures")
HEADER = ["available_at", "event_id", "version", "origin_time", "lat", "lon", "depth_km", "magnitude", "mag_type", "is_slot_tick"]
TICKS = ["2019-07-08T00:00:00.000Z", "2019-07-08T12:00:00.000Z", "2019-07-08T18:00:00.000Z"]
BACKGROUND = [
    ["2019-07-07T16:00:00.000Z", "bg1", "1", "2019-07-07T15:00:00.000Z", "35.7", "-117.6", "8.0", "2.0", "l", "false"],
    ["2019-07-07T19:00:00.000Z", "bg2", "1", "2019-07-07T18:00:00.000Z", "35.2", "-118.2", "8.0", "3.3", "l", "false"]]
FEEDS = {"base": None, "m29": "revision_m29_to_m31.csv", "moves": "revision_moves_cell.csv", "dup": "duplicate_publication.csv"}


def tick(t):
    return [t, "", "", "", "", "", "", "", "", "true"]


def rows_of(name):
    rows = [list(r) for r in BACKGROUND]
    if FEEDS[name]:
        with open(os.path.join(FIXTURES, FEEDS[name]), encoding="utf-8", newline="") as f:
            rows += [[r[h] for h in HEADER] for r in csv.DictReader(f) if r["is_slot_tick"] != "true"]
    rows += [tick(t) for t in TICKS]
    # sorted by available_at; a tick before a publication of the same millisecond cannot occur here
    return sorted(rows, key=lambda r: r[0])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    for name in FEEDS:
        folder = os.path.join(a.out, name)
        os.makedirs(folder, exist_ok=True)
        with open(os.path.join(folder, "catalog_feed.csv"), "w", encoding="utf-8", newline="") as f:
            w = csv.writer(f, lineterminator="\n")
            w.writerow(HEADER)
            w.writerows(rows_of(name))
        print(name, len(rows_of(name)), "rows")


if __name__ == "__main__":
    main()
