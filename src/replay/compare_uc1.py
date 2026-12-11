"""Compares exported UC1 tables (runs on the host).

  compare_uc1.py fixtures --export out/export/fix-x --tag x     the ten fixture runs against the course expectations and
                                                                against the core run directly on the fixture files
  compare_uc1.py runs --export out/export/hour --a RUN --b RUN  two runs of the same topic must hold the same rows
  compare_uc1.py reference --export out/export/hour --run RUN --events out/logs/events.json
                    a run's triggers against the offline detectors of reference_uc1.py --events: exactly the helper times,
                    and the ObsPy times within --tolerance-ms, up to the end of the audio the replay releases

Rows are compared as sorted lists (order of files and rows is irrelevant), leaving out run_id, emitted_wall_ms and the
*_ts columns that bounded Parquet files carry beside their _ms columns (derived from them).
"""
import argparse
import glob
import json
import os
import sys
from collections import Counter

sys.dont_write_bytecode = True  # the course package is read-only
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
ASSETS = os.path.join(ROOT, "course-assets-v1")
TABLES = ("triggers_avro", "station_health_avro", "late_chunks")
NOT_COMPARED = ("run_id", "emitted_wall_ms")


def load(export: str, table: str) -> list:
    """All rows of a table below an export directory, with the partition values of their path."""
    rows = []
    for path in glob.glob(os.path.join(export, "**", table, "**", "*"), recursive=True):
        if path.endswith(".avro"):
            import fastavro
            with open(path, "rb") as f:
                found = list(fastavro.reader(f))
        elif path.endswith(".parquet"):
            import pyarrow.parquet as pq
            found = pq.ParquetFile(path).read().to_pylist()
        else:
            continue
        parts = dict(seg.split("=", 1) for seg in os.path.relpath(path, export).split(os.sep) if "=" in seg)
        rows += [{**parts, **r} for r in found]
    return rows


def canon(rows: list, drop=NOT_COMPARED) -> list:
    return sorted(json.dumps({k: v for k, v in r.items() if k not in drop and not k.endswith("_ts")}, sort_keys=True)
                  for r in rows)


def repeated(rows: list, *keys) -> int:
    return sum(n - 1 for n in Counter(tuple(r[k] for k in keys) for r in rows).values() if n > 1)


def core_rows(case: str, lateness_ms: int):
    """The core run directly over a fixture file (with the same final heartbeat as feed_topic.py)."""
    sys.path.insert(0, os.path.join(ASSETS, "seismohelpers", "python"))
    sys.path.insert(0, os.path.join(ROOT, "src"))
    from seismic import config as cfgmod
    from seismic import uc1
    params = uc1.Params.from_rules(cfgmod.load(os.path.join(ROOT, "conf", "rules.v1.json")).raw, lateness_ms)
    part = uc1.Uc1Partition(params, uc1.load_sensitivities(os.path.join(ASSETS, "data", "stations.csv")))
    out, end = [], 0
    with open(os.path.join(ASSETS, "fixtures", f"ordering_{case}.jsonl"), encoding="utf-8") as f:
        for line in f:
            r = json.loads(line)
            if r.get("type") == "heartbeat":
                out += part.heartbeat(r["event_ms"])
            else:
                end = max(end, r["start_event_ms"] + len(r["samples"]) * 10)
                out += part.chunk(r["seed_id"], r["start_event_ms"], r["samples"], r["sampling_rate"])
    out += part.heartbeat(end + 10_000)
    pick = lambda kind: [{k: v for k, v in r.items() if k != "record_type"} for r in out if r["record_type"] == kind]
    return pick(uc1.TRIGGER), pick(uc1.HEALTH), pick(uc1.LATE)


def only(rows: list, columns) -> list:
    return [{k: r[k] for k in columns} for r in rows]


def fixtures(a) -> dict:
    with open(os.path.join(ASSETS, "fixtures", "ordering_expected.json"), encoding="utf-8") as f:
        expected = json.load(f)["cases"]
    data = {t: load(a.export, t) for t in TABLES}
    result = {"cases": {}, "ok": True}
    for case in sorted(expected):
        for lateness_ms in (1000, 5000):
            run_id = f"p2-fix-{a.tag}-{case}-L{lateness_ms // 1000}"
            trig, health, late = ([r for r in data[t] if r["run_id"] == run_id] for t in TABLES)
            want = expected[case][f"L={lateness_ms // 1000}s"]
            got = [(r["kind"], r["trigger_event_ms"]) for r in sorted(trig, key=lambda r: r["trigger_event_ms"])]
            core_trig, core_health, core_late = core_rows(case, lateness_ms)
            checks = {
                "triggers_expected": got == [(t["kind"], t["time_ms"]) for t in want["triggers"]],
                "duplicates_expected": sum(r["duplicates"] for r in health) == want["duplicates"],
                "too_late_expected": sum(r["chunks_too_late"] for r in health) == want["too_late"] == len(late),
                "triggers_equal_core": canon(only(trig, ("seed_id", "kind", "trigger_event_ms", "peak_ratio"))) == canon(core_trig),
                "health_equal_core": bool(health) and canon(only(health, core_health[0])) == canon(core_health),
                "late_equal_core": canon(only(late, ("seed_id", "start_event_ms", "n_samples", "clock_ms"))) == canon(core_late),
                "no_repeated_trigger_id": repeated(trig, "trigger_id") == 0,
                "no_repeated_minute": repeated(health, "seed_id", "minute_event_ms") == 0,
            }
            ok = all(checks.values())
            result["cases"][f"{case} L={lateness_ms // 1000}s"] = {
                "ok": ok, "triggers": len(trig), "health_rows": len(health), "late_rows": len(late),
                "duplicates": sum(r["duplicates"] for r in health),
                "gap_seconds": round(sum(r["gap_seconds"] for r in health), 3),
                **({} if ok else {"failed": [k for k, v in checks.items() if not v]})}
            result["ok"] &= ok
    return result


def runs(a) -> dict:
    result = {"a": a.a, "b": a.b, "tables": {}, "ok": True}
    for table in TABLES:
        rows = load(a.export, table)
        left, right = ([r for r in rows if r["run_id"] == run] for run in (a.a, a.b))
        keys = {"triggers_avro": ("trigger_id",), "station_health_avro": ("seed_id", "minute_event_ms"),
                "late_chunks": ("seed_id", "start_event_ms", "kafka_offset")}[table]
        one, two = Counter(canon(left)), Counter(canon(right))
        entry = {"rows_a": len(left), "rows_b": len(right), "only_in_a": sum((one - two).values()),
                 "only_in_b": sum((two - one).values()), "repeated_keys_a": repeated(left, *keys),
                 "repeated_keys_b": repeated(right, *keys)}
        if table == "station_health_avro":
            entry["totals_a"] = {k: round(sum(r[k] for r in left), 3)
                                 for k in ("chunks", "duplicates", "chunks_too_late", "gap_seconds")}
        entry["ok"] = not (entry["only_in_a"] or entry["only_in_b"] or entry["repeated_keys_a"] or entry["repeated_keys_b"])
        result["tables"][table] = entry
        result["ok"] &= entry["ok"]
    result["ok"] &= result["tables"]["triggers_avro"]["rows_a"] > 0 or a.allow_no_triggers
    return result


def reference(a) -> dict:
    with open(a.events, encoding="utf-8") as f:
        stations = json.load(f)
    rows = [r for r in load(a.export, "triggers_avro") if r["run_id"] == a.run]
    result = {"run": a.run, "tolerance_ms": a.tolerance_ms, "stations": {},
              "ok": bool(rows) and {r["seed_id"] for r in rows} <= set(stations)}
    for seed_id, ref in sorted(stations.items()):
        until = ref["released_until_ms"]
        got = sorted((r["trigger_event_ms"], r["kind"]) for r in rows if r["seed_id"] == seed_id)
        helpers = sorted((t, k) for k, t in ref["helpers"] if t < until)
        entry = {"spark": len(got), "helpers": len(helpers), "exactly_helpers": got == helpers,
                 "helper_events_in_unreleased_tail": sum(1 for _, t in ref["helpers"] if t >= until)}
        for kind in ("TRIGGER_ON", "TRIGGER_OFF"):
            mine = [t for t, k in got if k == kind]
            other = sorted(t for k, t in ref["obspy"] if k == kind and t < until)
            same = len(mine) == len(other)
            worst = max((abs(x - y) for x, y in zip(mine, other)), default=0) if same else None
            entry[kind] = {"spark": len(mine), "obspy": len(other), "max_difference_ms": worst,
                           "within_tolerance": same and worst <= a.tolerance_ms}
        entry["ok"] = entry["exactly_helpers"] and entry["TRIGGER_ON"]["within_tolerance"] \
            and entry["TRIGGER_OFF"]["within_tolerance"]
        result["stations"][seed_id] = entry
        result["ok"] &= entry["ok"]
    return result


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="command", required=True)
    p = sub.add_parser("fixtures")
    p.add_argument("--export", required=True)
    p.add_argument("--tag", required=True)
    p = sub.add_parser("runs")
    p.add_argument("--export", required=True)
    p.add_argument("--a", required=True)
    p.add_argument("--b", required=True)
    p.add_argument("--allow-no-triggers", action="store_true")
    p = sub.add_parser("reference")
    p.add_argument("--export", required=True)
    p.add_argument("--run", required=True)
    p.add_argument("--events", required=True)
    p.add_argument("--tolerance-ms", type=int, default=20)
    for s in sub.choices.values():
        s.add_argument("--out")
    a = ap.parse_args()
    result = {"fixtures": fixtures, "runs": runs, "reference": reference}[a.command](a)
    text = json.dumps(result, indent=1)
    print(text)
    if a.out:
        with open(a.out, "w", encoding="utf-8") as f:
            f.write(text + "\n")
    sys.exit(0 if result["ok"] else 1)


if __name__ == "__main__":
    main()
