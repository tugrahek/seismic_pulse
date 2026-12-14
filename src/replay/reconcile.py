"""Reconciliation of a live and a bounded run (course section 5, experiment 1): their logical final state by
deterministic keys, whatever the order of files and rows. Runs on the host, reads an export, writes nothing into it.

  reconcile.py --export out/export/<name> --live-run-id RUN --bounded-run-id RUN [--out report.json]

Compared, and by which key:
  triggers        trigger_id
  station_health  seed_id, minute_event_ms
  candidates      candidate_id: the latest step of the candidate in the history side table (state_event_ms, then state
                  rank), with its first trigger time and stations from candidates_avro, and whether candidates_avro holds
                  the row of that step
  matches         catalog_event_id: the candidate that holds the event at the end, and with which version
With --uc3 the runs are UC3 runs (a different set of tables, nothing of UC1 and UC2 is read):
  slot_features   entity_id, event_ms: the eight features, the base rate and is_warmup of a cell at a slot (from predictions_avro,
                  where every row carries its features; the rows of several model versions must agree)
  forecasts       model_name, model_version, entity_id, event_ms: prediction, baseline, is_warmup
With --uc4 the runs are UC1+UC2+UC4 runs (Phase 6): the four tables above, and on top of them
  predictions     model_name, model_version, entity_id: event_ms, prediction, alerted and the features map (model eew_magnitude)
  uc4_features    candidate_id: the member stations and their trigger times, consistent, the features map (side table, one row per candidate)
  uc4_unscored    candidate_id: the reason (no row on either side is not an error)
Only rows of the two given run ids are read. Not compared: run_id, wall-clock columns (*_wall_ms) and derived timestamp
columns (*_ts). Of a candidate only the final state counts, not the way there.

Classes: only_live, only_bounded, value_differs (also counted per column), duplicate (a key with more than one row in one
run: for candidates a repeated history step or more candidates_avro rows than the history has steps; for matches one event
held by two candidates). A key whose rows disagree with each other is reported as duplicate and not compared further.

The JSON report goes to --out or stdout, a short summary to stderr. Exit code: 0 no difference, 1 differences, 2 nothing
could be compared (a run has no rows in a table, or both ids are the same)."""
import argparse
import json
import os
import sys
from collections import Counter

sys.dont_write_bytecode = True  # the course package is read-only
from compare_uc1 import ASSETS, load  # noqa: E402

sys.path.insert(0, os.path.join(ASSETS, "seismohelpers", "python"))
sys.path.insert(0, os.path.join(ASSETS, "scorer"))
from scorer import STATE_RANK  # noqa: E402

TABLES = ("triggers_avro", "station_health_avro", "candidates_avro", "candidate_transitions_avro")
KEYS = {"triggers": ("trigger_id",), "station_health": ("seed_id", "minute_event_ms"), "candidates": ("candidate_id",),
        "matches": ("catalog_event_id",)}
UC4_TABLES = ("predictions_avro", "uc4_features", "uc4_unscored")
UC4_KEYS = {"predictions": ("model_name", "model_version", "entity_id"), "uc4_features": ("candidate_id",), "uc4_unscored": ("candidate_id",)}
UC3_KEYS = {"slot_features": ("entity_id", "event_ms"), "forecasts": ("model_name", "model_version", "entity_id", "event_ms")}
EXAMPLES = 5


class NothingToCompare(Exception):
    pass


def compared(column: str) -> bool:
    return column != "run_id" and not column.endswith(("_wall_ms", "_ts"))


def content(row: dict) -> str:
    return json.dumps({k: v for k, v in row.items() if compared(k)}, sort_keys=True)


class Side:
    """One table of one run: every key, the record of each key whose rows agree, and the keys with repeated rows."""

    def __init__(self):
        self.keys, self.records, self.duplicated = set(), {}, set()

    def add(self, key: tuple, records: list, duplicated: bool = False):
        self.keys.add(key)
        if duplicated or len(records) > 1:
            self.duplicated.add(key)
        if len({content(r) for r in records}) == 1:
            self.records[key] = {k: v for k, v in records[0].items() if compared(k)}


def grouped(rows: list, key: tuple) -> dict:
    groups = {}
    for r in rows:
        groups.setdefault(tuple(r[k] for k in key), []).append(r)
    return groups


def keyed(rows: list, key: tuple) -> Side:
    side = Side()
    for k, group in grouped(rows, key).items():
        side.add(k, group)
    return side


def final_candidates(history: list, contract: list) -> Side:
    side = Side()
    steps, rows = grouped(history, ("candidate_id",)), grouped(contract, ("candidate_id",))
    step = lambda r: (r["state"], r["catalog_event_id"], r["catalog_version"])
    order = lambda r: (r["state_event_ms"], STATE_RANK[r["state"]])
    for key in set(steps) | set(rows):
        of_history, of_contract = steps.get(key, []), rows.get(key, [])
        top = max(map(order, of_history), default=None)
        latest = [r for r in of_history if order(r) == top]
        longest = max((len(r["stations"]) for r in of_contract), default=0)
        stations = {tuple(r["stations"]) for r in of_contract if len(r["stations"]) == longest}
        first = {r["first_trigger_event_ms"] for r in of_contract}
        records = [{"candidate_id": key[0], "state": state, "catalog_event_id": event, "catalog_version": version,
                    "first_trigger_event_ms": t, "stations": None if s is None else list(s),
                    "final_row_in_contract": any(step(r) == (state, event, version) for r in of_contract),
                    "rule_version": rule, "dt": dt}
                   for state, event, version, rule, dt in {(*step(r), r.get("rule_version"), r.get("dt")) for r in latest}
                   or {(None, None, None, None, None)} for t in first or {None} for s in stations or {None}]
        repeated = any(n > 1 for n in Counter(map(content, of_history)).values())
        excess = bool(of_history) and bool(Counter(map(step, of_contract)) - Counter(map(step, of_history)))
        side.add(key, records, repeated or excess)
    return side


def matches(candidates: Side) -> Side:
    held = [{"catalog_event_id": r["catalog_event_id"], "candidate_id": r["candidate_id"],
             "catalog_version": r["catalog_version"]} for r in candidates.records.values() if r["catalog_event_id"]]
    return keyed(held, KEYS["matches"])


def sides(tables: dict, run_id: str) -> dict:
    """tables: name -> all rows of the export. Only the rows of run_id are used."""
    rows = {t: [r for r in tables[t] if r.get("run_id") == run_id] for t in TABLES}
    empty = [t for t in TABLES if not rows[t]]
    if empty:
        raise NothingToCompare(f"run id {run_id} has no rows in {', '.join(empty)}")
    candidates = final_candidates(rows["candidate_transitions_avro"], rows["candidates_avro"])
    return {"triggers": keyed(rows["triggers_avro"], KEYS["triggers"]),
            "station_health": keyed(rows["station_health_avro"], KEYS["station_health"]),
            "candidates": candidates, "matches": matches(candidates)}


def feature_map(value) -> dict:
    """A features column as a dict: Avro gives a dict, Parquet a list of (key, value) pairs."""
    return dict(value) if not isinstance(value, dict) else value


def uc3_sides(rows: list, run_id: str) -> dict:
    mine = [r for r in rows if r.get("run_id") == run_id]
    if not mine:
        raise NothingToCompare(f"run id {run_id} has no rows in predictions_avro")
    slot = Side()
    for key, group in grouped([{**r, "record": {"features": feature_map(r["features"]), "baseline": r["baseline"],
                                                "is_warmup": r["is_warmup"]}} for r in mine], UC3_KEYS["slot_features"]).items():
        slot.add(key, list({content(g["record"]): g["record"] for g in group}.values()))   # model versions share the features
    forecasts = keyed([{k: r[k] for k in ("model_name", "model_version", "entity_id", "event_ms", "prediction", "baseline", "is_warmup")}
                       for r in mine], UC3_KEYS["forecasts"])
    return {"slot_features": slot, "forecasts": forecasts}


def uc4_sides(tables: dict, run_id: str) -> dict:
    """The UC4 tables of one run; a run without predictions is an error, one without unscored candidates is not."""
    mine = lambda t: [{**r, **({"features": feature_map(r["features"])} if "features" in r else {})} for r in tables[t] if r.get("run_id") == run_id]
    preds = [r for r in mine("predictions_avro") if r.get("model_name") == "eew_magnitude"]
    if not preds:
        raise NothingToCompare(f"run id {run_id} has no eew_magnitude rows in predictions_avro")
    return {"predictions": keyed(preds, UC4_KEYS["predictions"]), "uc4_features": keyed(mine("uc4_features"), UC4_KEYS["uc4_features"]),
            "uc4_unscored": keyed(mine("uc4_unscored"), UC4_KEYS["uc4_unscored"])}


def compare(live: Side, bounded: Side) -> dict:
    only_live, only_bounded = sorted(live.keys - bounded.keys), sorted(bounded.keys - live.keys)
    differs, by_column = [], Counter()
    for key in sorted(set(live.records) & set(bounded.records)):
        a, b = live.records[key], bounded.records[key]
        columns = {c: [a.get(c), b.get(c)] for c in sorted(set(a) | set(b)) if a.get(c) != b.get(c)}
        if columns:
            by_column.update(columns.keys())
            differs.append({"key": list(key), "live_bounded": columns})
    duplicate = {"live": sorted(live.duplicated), "bounded": sorted(bounded.duplicated)}
    shown = lambda keys: [list(k) for k in keys[:EXAMPLES]]
    return {"live": len(live.keys), "bounded": len(bounded.keys),
            "only_live": {"count": len(only_live), "examples": shown(only_live)},
            "only_bounded": {"count": len(only_bounded), "examples": shown(only_bounded)},
            "value_differs": {"count": len(differs), "by_column": dict(sorted(by_column.items())),
                              "examples": differs[:EXAMPLES]},
            "duplicate": {"live": len(duplicate["live"]), "bounded": len(duplicate["bounded"]),
                          "examples": {k: shown(v) for k, v in duplicate.items()}}}


def total(table: dict) -> int:
    return (table["only_live"]["count"] + table["only_bounded"]["count"] + table["value_differs"]["count"]
            + table["duplicate"]["live"] + table["duplicate"]["bounded"])


def reconcile(export: str, live_run: str, bounded_run: str, uc3: bool = False, uc4: bool = False) -> dict:
    if live_run == bounded_run:
        raise NothingToCompare(f"both run ids are {live_run}")
    if uc3:
        rows = load(export, "predictions_avro")
        live, bounded, keys = uc3_sides(rows, live_run), uc3_sides(rows, bounded_run), UC3_KEYS
    elif uc4:
        tables = {t: load(export, t) for t in TABLES + UC4_TABLES}
        live = {**sides(tables, live_run), **uc4_sides(tables, live_run)}
        bounded = {**sides(tables, bounded_run), **uc4_sides(tables, bounded_run)}
        keys = {**KEYS, **UC4_KEYS}
    else:
        tables = {t: load(export, t) for t in TABLES}
        live, bounded, keys = sides(tables, live_run), sides(tables, bounded_run), KEYS
    result = {name: {"key": list(keys[name]), **compare(live[name], bounded[name])} for name in keys}
    differences = sum(map(total, result.values()))
    return {"live_run_id": live_run, "bounded_run_id": bounded_run, "export": export.replace("\\", "/"),
            "not_compared": ["run_id", "*_wall_ms", "*_ts"], "tables": result, "differences": differences,
            "equal": differences == 0}


def summary(report: dict) -> str:
    row = "{:<16}{:>8}{:>9}{:>11}{:>14}{:>15}{:>11}"
    lines = [f"{report['live_run_id']} (live) against {report['bounded_run_id']} (bounded)",
             row.format("table", "live", "bounded", "only_live", "only_bounded", "value_differs", "duplicate")]
    for name, t in report["tables"].items():
        lines.append(row.format(name, t["live"], t["bounded"], t["only_live"]["count"], t["only_bounded"]["count"],
                                t["value_differs"]["count"], t["duplicate"]["live"] + t["duplicate"]["bounded"]))
        if t["value_differs"]["by_column"]:
            lines.append(f"    differing columns: {t['value_differs']['by_column']}")
    lines.append("equal: no difference" if report["equal"] else f"NOT equal: {report['differences']} differences")
    return "\n".join(lines)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--export", required=True)
    ap.add_argument("--live-run-id", required=True)
    ap.add_argument("--bounded-run-id", required=True)
    ap.add_argument("--uc3", action="store_true", help="the runs are UC3 runs: compare slot features and forecasts")
    ap.add_argument("--uc4", action="store_true", help="the runs are UC1+UC2+UC4 runs: also compare predictions and the UC4 side tables")
    ap.add_argument("--out", help="write the JSON report here (a new file outside the export) instead of stdout")
    a = ap.parse_args(argv)
    if a.out:
        if os.path.exists(a.out):
            ap.error(f"{a.out} exists: a report is not overwritten")
        if os.path.abspath(a.out).startswith(os.path.abspath(a.export) + os.sep):
            ap.error("--out lies inside the export")
    try:
        report = reconcile(a.export, a.live_run_id, a.bounded_run_id, a.uc3, a.uc4)
    except NothingToCompare as error:
        print(f"nothing compared: {error}", file=sys.stderr)
        return 2
    text = json.dumps(report, indent=1) + "\n"
    if a.out:
        with open(a.out, "w", encoding="utf-8", newline="\n") as f:
            f.write(text)
    else:
        sys.stdout.write(text)
    print(summary(report), file=sys.stderr)
    return 0 if report["equal"] else 1


if __name__ == "__main__":
    sys.exit(main())
