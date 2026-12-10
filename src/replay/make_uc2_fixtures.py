"""Writes the inputs of the UC2 fixture runs through Kafka and Spark. Runs on the host.

  make_uc2_fixtures.py --out out/p3/fix-a

<out>/<name>/triggers.jsonl   the trigger topic of the case
<out>/<name>/catalog_feed.csv a course catalog fixture, to be sent by the course catalog producer (course cases)
<out>/<name>/catalog.jsonl    catalog messages (the lifecycle case; the course cases get theirs from a producer dry run)
<out>/<name>/expected.json    per first-trigger time the rows after PRELIMINARY/CONFIRMED: [state, event_id, version]

The course cases are the three catalog fixtures with one four-station candidate (their course expectations are UC3 cell
counts). 'lifecycle' goes through every state with real Dev stations: a replaced match, a revision, a repeated trigger and
publication, a three-station group, a late trigger, and UNMATCHED followed by a late catalog entry."""
import argparse
import json
import os
import shutil
from datetime import datetime, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
ASSETS = os.path.join(ROOT, "course-assets-v1")
CLC, TOW2, SRT, SLA, JRC2 = (f"CI.{s}..HHZ" for s in ("CLC", "TOW2", "SRT", "SLA", "JRC2"))
H = 3_600_000
COURSE = {"revision-m29": ("revision_m29_to_m31.csv", "fx1", [("MATCHED", 1), ("REVISED", 2)]),
          "revision-moves": ("revision_moves_cell.csv", "fx2", [("MATCHED", 1), ("REVISED", 2)]),
          "duplicate": ("duplicate_publication.csv", "fx3", [("MATCHED", 1)])}


def ms(iso: str) -> int:
    return int(datetime.fromisoformat(iso).replace(tzinfo=timezone.utc).timestamp() * 1000)


def trig(seed: str, t: int) -> dict:
    return {"type": "trigger", "seed_id": seed, "kind": "TRIGGER_ON", "trigger_event_ms": t}


def group(t0: int, seeds: tuple) -> list:
    return [trig(s, t0 + i * 500) for i, s in enumerate(seeds)]


def pub(eid: str, version: int, available: int, origin: int, lat: float, lon: float) -> dict:
    return {"type": "publication", "event_id": eid, "version": version, "available_at_ms": available,
            "origin_ms": origin, "lat": lat, "lon": lon}


def write(directory: str, name: str, rows: list):
    with open(os.path.join(directory, name), "w", encoding="utf-8", newline="\n") as f:
        if name.endswith(".jsonl"):
            f.writelines(json.dumps(r) + "\n" for r in rows)
        else:
            json.dump(rows, f, indent=1)


def lifecycle():
    t = ms("2019-07-09T10:00:00")
    a, b, c, d = t, t + 20_000, t + 60_000, t + H
    triggers = (group(a, (CLC, TOW2, SRT, SLA)) + [trig(CLC, a)] + group(b, (JRC2, CLC, TOW2, SRT))
                + group(c, (CLC, TOW2, SRT)) + group(d, (CLC, TOW2, SRT, SLA))
                + [{"type": "progress", "partition": 0, "clock_ms": d + 100_000, "lateness_ms": 1000},
                   trig(JRC2, t + 100), {"type": "end_of_input"}])
    e1 = pub("e1", 1, a + 600_000, a - 1000, 35.80, -117.60)
    e2 = pub("e2", 1, a + 2 * H, a - 100, 35.80, -117.60)
    catalog = [e1, e2, dict(e2, available_at_ms=a + 2 * H + 60_000),
               pub("e1", 2, a + 3 * H, a - 1000, 35.81, -117.61),
               pub("e3", 1, d + 29 * H, d - 2000, 35.80, -117.60),
               {"type": "heartbeat", "event_ms": d + 30 * H}]
    expected = {str(a): [["PENDING_VALIDATION", None, None], ["MATCHED", "e1", 1], ["REVISED", "e2", 1]],
                str(b): [["PENDING_VALIDATION", None, None], ["MATCHED", "e1", 1], ["REVISED", "e1", 2]],
                str(c): [["DISCARDED", None, None]],
                str(d): [["PENDING_VALIDATION", None, None], ["UNMATCHED", None, None], ["MATCHED", "e3", 1]]}
    return triggers, catalog, expected


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    origin = ms("2019-07-08T10:00:00")
    for name, (csv_name, eid, states) in COURSE.items():
        directory = os.path.join(a.out, name)
        os.makedirs(directory)
        shutil.copyfile(os.path.join(ASSETS, "fixtures", csv_name), os.path.join(directory, "catalog_feed.csv"))
        write(directory, "triggers.jsonl", group(origin + 3000, (CLC, TOW2, SRT, SLA)) + [{"type": "end_of_input"}])
        write(directory, "expected.json",
              {str(origin + 3000): [["PENDING_VALIDATION", None, None]] + [[s, eid, v] for s, v in states]})
    directory = os.path.join(a.out, "lifecycle")
    os.makedirs(directory)
    triggers, catalog, expected = lifecycle()
    write(directory, "triggers.jsonl", triggers)
    write(directory, "catalog.jsonl", catalog)
    write(directory, "expected.json", expected)
    print(f"{a.out}: {len(COURSE) + 1} cases")


if __name__ == "__main__":
    main()
