"""Offline reference of UC2: the core without Spark over a UC1 run's triggers and a catalog feed. Runs on the host.

  python -B src/replay/reference_uc2.py --export out/export/dev-a --uc1-run p2-uc1-live-dev-a \\
      --catalog out/replay/p3_catalog_dryrun.jsonl --out out/p3/ref-dev --start 2019-07-06T00:00:00Z --end 2019-07-07T00:00:00Z

--catalog is the reference catalog producer's dry run (catalog_producer.py --out). The whole catalog is fed first, so the
core has to hold it back by event time itself and the state size reported is the worst case. Written under --out (which
must be new): rows.jsonl (every output record), export/ (candidates_avro as the job would lay it out) and summary.json.

summary.json compares the latest row of every candidate with the course scorer's matching over the final catalog (they
must be equal), counts retractions, and holds the scorer's UC2 output with both time-to-match figures. The scorer keeps
the highest-ranked row of a candidate, not the latest, so a retracted match stays visible to it."""
import argparse
import json
import os
import subprocess
import sys
from collections import Counter
from datetime import datetime, timezone

sys.dont_write_bytecode = True  # the course package is read-only
from compare_uc1 import ASSETS, ROOT, load  # noqa: E402

sys.path.insert(0, os.path.join(ASSETS, "seismohelpers", "python"))
sys.path.insert(0, os.path.join(ASSETS, "scorer"))
sys.path.insert(0, os.path.join(ROOT, "src"))
import scorer  # noqa: E402
from seismic import config as cfgmod  # noqa: E402
from seismic import uc2  # noqa: E402

RUN_ID = "p3-ref"
STEP_MS = 10_000  # one progress record per step of event time
COLUMNS = ("candidate_id", "state", "first_trigger_event_ms", "stations", "catalog_event_id", "catalog_version")


def trigger_topic(triggers: list, lateness_ms: int = 1000):
    """The messages UC1 would publish, with one partition whose clock follows the triggers."""
    triggers = sorted(triggers, key=lambda r: (r["trigger_event_ms"], r["seed_id"], r["kind"]))
    i, x = 0, triggers[0]["trigger_event_ms"]
    while i < len(triggers):
        while i < len(triggers) and triggers[i]["trigger_event_ms"] <= x:
            r = triggers[i]
            yield {"type": "trigger", "seed_id": r["seed_id"], "kind": r["kind"],
                   "trigger_event_ms": r["trigger_event_ms"]}
            i += 1
        yield {"type": "progress", "partition": 0, "clock_ms": x + lateness_ms + 2000, "lateness_ms": lateness_ms}
        x += STEP_MS
    yield {"type": "end_of_input"}


def replay(core: uc2.Uc2, messages: list, sample_every: int = 500):
    out, largest = [], 0
    for i, m in enumerate(messages):
        out += core.feed(m)
        if i % sample_every == 0:
            largest = max(largest, len(core.dump()))
    return out, largest


def summarize(out: list, publications: list, stations: dict) -> tuple:
    rows = [r for r in out if r["record_type"] == uc2.CANDIDATE]
    history = {}
    for r in rows:
        history.setdefault(r["candidate_id"], []).append(r)
    available = {(m["event_id"], m["version"]): m["available_at_ms"] for m in reversed(publications)}
    latest_version = {m["event_id"]: m for m in publications}
    final = {c: h[-1] for c, h in history.items()}
    reached = Counter(s for h in history.values() for s in {r["state"] for r in h})
    retracted = [(c, a["catalog_event_id"], b["catalog_event_id"]) for c, h in history.items()
                 for a, b in zip(h, h[1:])
                 if a["catalog_event_id"] and a["catalog_event_id"] != b["catalog_event_id"]]
    current = {c: r["catalog_event_id"] for c, r in final.items() if r["catalog_event_id"]}
    official = scorer.official_matches({c: dict(r) for c, r in final.items()}, latest_version, stations)
    first_rows = [next((r for r in h if r["catalog_event_id"]), None) for h in history.values()]
    first_match = [(available[(r["catalog_event_id"], r["catalog_version"])] - r["first_trigger_event_ms"]) / 1000
                   for r in first_rows if r]
    held = Counter(current.values())
    return {
        "candidates": len(history),
        "reached": {k: reached[k] for k in sorted(reached)},
        "final_state": dict(sorted(Counter(r["state"] for r in final.values()).items())),
        "rows": len(rows),
        "late_triggers": sum(r["record_type"] == uc2.LATE_TRIGGER for r in out),
        "matched": len(current),
        "events_held_twice": sum(n > 1 for n in held.values()),
        "official_matches": len(official),
        "differences_from_official": sorted(
            [c, current.get(c), official.get(c)] for c in set(current) | set(official) if current.get(c) != official.get(c)),
        "retractions": {"total": len(retracted), "to_another_event": sum(bool(b) for _, _, b in retracted),
                        "to_none": sum(not b for _, _, b in retracted),
                        "candidates": len({c for c, _, _ in retracted})},
        "time_to_first_match_s": {"median": scorer.pct(first_match, 0.5), "p95": scorer.pct(first_match, 0.95),
                                  "n": len(first_match)},
    }, history


def write_export(directory: str, history: dict):
    """candidates_avro exactly as the contract has it, one file per day."""
    import fastavro
    with open(os.path.join(ASSETS, "contract", "avro", "candidates_avro.avsc"), encoding="utf-8") as f:
        schema = fastavro.parse_schema(json.load(f))
    days = {}
    for h in history.values():
        for r in h:
            dt = datetime.fromtimestamp(r["first_trigger_event_ms"] / 1000, tz=timezone.utc).date().isoformat()
            days.setdefault(dt, []).append({"run_id": RUN_ID, **{k: r[k] for k in COLUMNS}})
    for dt, records in days.items():
        folder = os.path.join(directory, "seismic", "live", "candidates_avro", "rule_version=v1", f"dt={dt}")
        os.makedirs(folder)
        with open(os.path.join(folder, f"part-{RUN_ID}.avro"), "wb") as f:
            fastavro.writer(f, schema, records, codec="deflate")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    for name in ("--export", "--uc1-run", "--catalog", "--out", "--start", "--end"):
        ap.add_argument(name, required=True)
    a = ap.parse_args()
    os.makedirs(a.out)

    params = uc2.Params.from_rules(cfgmod.load(os.path.join(ROOT, "conf", "rules.v1.json")).raw)
    stations = uc2.load_stations(os.path.join(ASSETS, "data", "stations.csv"))
    triggers = [r for r in load(a.export, "triggers_avro") if r["run_id"] == a.uc1_run]
    if not triggers:
        raise SystemExit(f"{a.uc1_run}: no triggers in {a.export}")
    with open(a.catalog, encoding="utf-8") as f:
        catalog = [json.loads(line) for line in f]
    publications = [m for m in catalog if m["type"] == "publication"]

    out, state_bytes = replay(uc2.Uc2(params, stations, 1), catalog + list(trigger_topic(triggers)))
    summary, history = summarize(out, publications, stations)
    with open(os.path.join(a.out, "rows.jsonl"), "w", encoding="utf-8", newline="\n") as f:
        f.writelines(json.dumps(r) + "\n" for r in out)
    export = os.path.join(a.out, "export")
    write_export(export, history)
    ranked = scorer.final_candidates(export, RUN_ID, scorer.ms(a.start), scorer.ms(a.end))
    latest = {c: h[-1] for c, h in history.items()}
    shown_differently = sum(r["catalog_event_id"] != latest[c]["catalog_event_id"] for c, r in ranked.items())

    p = subprocess.run([sys.executable, "-B", os.path.join(ASSETS, "scorer", "scorer.py"), "--export", export,
                        "--assets", os.path.join(ASSETS, "data"), "--run-id", RUN_ID, "--uc", "2",
                        "--start", a.start, "--end", a.end],
                       capture_output=True, text=True, env=dict(os.environ, PYTHONDONTWRITEBYTECODE="1"))
    if p.returncode:
        raise SystemExit(f"scorer failed: {p.stderr[-2000:]}")
    summary = {"uc1_run": a.uc1_run, "triggers_on": sum(r["kind"] == "TRIGGER_ON" for r in triggers),
               "publications": len(publications), "state_bytes_max": state_bytes, **summary,
               "scorer_shows_another_event_than_latest": shown_differently,
               "scorer_uc2": json.loads(p.stdout)["uc2"]}
    summary["ok"] = not (summary["differences_from_official"] or summary["late_triggers"] or summary["events_held_twice"])
    text = json.dumps(summary, indent=1)
    with open(os.path.join(a.out, "summary.json"), "w", encoding="utf-8", newline="\n") as f:
        f.write(text + "\n")
    print(text)
    sys.exit(0 if summary["ok"] else 1)


if __name__ == "__main__":
    main()
