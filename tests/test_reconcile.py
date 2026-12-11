"""Live against bounded reconciliation: run id selection, ignored columns and the four classes of difference, on a small
export written here (Avro for the live run, Parquet for the bounded one, as the jobs do)."""
import copy
import json
import os
import sys

import fastavro
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src", "replay"))
import reconcile  # noqa: E402

PARTS = "rule_version=v1/dt=2019-07-06"
AVRO_TYPES = {str: "string", int: "long", float: "double", list: {"type": "array", "items": "string"}}


def trigger(t):
    return {"trigger_id": f"A|TRIGGER_ON|{t}", "seed_id": "A", "kind": "TRIGGER_ON", "trigger_event_ms": t,
            "peak_ratio": 5.0, "emitted_wall_ms": 1}


def health(minute):
    return {"seed_id": "A", "minute_event_ms": minute, "chunks": 30, "mean_delay_ms": 5}


def step(cid, state, at, event=None, version=None):
    return {"candidate_id": cid, "state": state, "state_event_ms": at, "catalog_event_id": event,
            "catalog_version": version}


def row(cid, state, stations, event=None, version=None):
    return {"candidate_id": cid, "state": state, "first_trigger_event_ms": 100, "stations": stations,
            "catalog_event_id": event, "catalog_version": version}


def base():
    """One matched candidate (its last two steps share a time) and one discarded one."""
    return {
        "triggers_avro": [trigger(100), trigger(200)],
        "station_health_avro": [health(0), health(60_000)],
        "candidate_transitions_avro": [
            step("c1", "PRELIMINARY", 100), step("c1", "CONFIRMED", 110), step("c1", "PENDING_VALIDATION", 500),
            step("c1", "MATCHED", 500, "e1", 1), step("c2", "PRELIMINARY", 100), step("c2", "DISCARDED", 200)],
        "candidates_avro": [
            row("c1", "PRELIMINARY", ["A", "B", "C"]), row("c1", "CONFIRMED", ["A", "B", "C", "D"]),
            row("c1", "PENDING_VALIDATION", ["A", "B", "C", "D"]), row("c1", "MATCHED", ["A", "B", "C", "D"], "e1", 1),
            row("c2", "PRELIMINARY", ["A", "B", "C"]), row("c2", "DISCARDED", ["A", "B", "C"])],
    }


def write(directory, table, rows, run_id, fmt):
    folder = os.path.join(directory, "seismic", "side" if "transitions" in table else fmt, table, *PARTS.split("/"))
    os.makedirs(folder, exist_ok=True)
    path = os.path.join(folder, f"part-{run_id}.{fmt}")
    rows = [{"run_id": run_id, **r} for r in rows]
    if fmt == "parquet":
        pq.write_table(pa.Table.from_pylist(rows), path)
        return
    fields = []
    for name in rows[0]:
        kind = next((AVRO_TYPES[type(r[name])] for r in rows if r[name] is not None), "string")
        fields.append({"name": name, "type": ["null", kind]})
    with open(path, "wb") as f:
        fastavro.writer(f, fastavro.parse_schema({"type": "record", "name": "r", "fields": fields}), rows)


def export(tmp_path, live, bounded):
    for table in reconcile.TABLES:
        write(tmp_path, table, live[table], "live-1", "avro")
        write(tmp_path, table, bounded[table], "bounded-1", "avro" if "transitions" in table else "parquet")
    return str(tmp_path)


def run(tmp_path, live=None, bounded=None):
    return reconcile.reconcile(export(tmp_path, live or base(), bounded or base()), "live-1", "bounded-1")


def counts(report):
    """The non-zero counts: (table, class) -> n."""
    found = {}
    for name, t in report["tables"].items():
        for kind in ("only_live", "only_bounded", "value_differs"):
            found[(name, kind)] = t[kind]["count"]
        found[(name, "duplicate")] = t["duplicate"]["live"] + t["duplicate"]["bounded"]
    return {k: v for k, v in found.items() if v}


def test_equal_runs_have_no_difference(tmp_path):
    bounded = base()
    for r in bounded["triggers_avro"]:
        r["emitted_wall_ms"] = 999                            # wall clock
        r["trigger_event_ts"] = "2019-07-06 00:00:00"         # derived column of newer bounded files
    bounded["candidates_avro"].reverse()                      # order of rows is irrelevant
    report = run(tmp_path, bounded=bounded)
    assert report["equal"] and report["differences"] == 0 and counts(report) == {}
    assert {n: (t["live"], t["bounded"]) for n, t in report["tables"].items()} == {
        "triggers": (2, 2), "station_health": (2, 2), "candidates": (2, 2), "matches": (1, 1)}


def test_each_class_is_counted_once(tmp_path):
    live, bounded = base(), base()
    del bounded["triggers_avro"][1]                                          # only live
    del live["station_health_avro"][1]                                       # only bounded
    bounded["candidates_avro"][5]["stations"] = ["A", "B", "C", "E"]         # another value (c2's longest list)
    live["candidates_avro"].append(dict(live["candidates_avro"][2]))         # a repeated contract row
    report = run(tmp_path, live, bounded)
    assert counts(report) == {("triggers", "only_live"): 1, ("station_health", "only_bounded"): 1,
                              ("candidates", "value_differs"): 1, ("candidates", "duplicate"): 1}
    assert report["differences"] == 4 and not report["equal"]
    assert report["tables"]["candidates"]["value_differs"]["by_column"] == {"stations": 1}


def test_another_match_shows_in_states_and_matches(tmp_path):
    bounded = base()
    for table in ("candidate_transitions_avro", "candidates_avro"):
        for r in bounded[table]:
            if r["state"] == "MATCHED":
                r["catalog_event_id"] = "e2"
    report = run(tmp_path, bounded=bounded)
    assert counts(report) == {("candidates", "value_differs"): 1, ("matches", "only_live"): 1,
                              ("matches", "only_bounded"): 1}


def test_a_missing_final_row_and_an_event_held_twice(tmp_path):
    live, bounded = base(), base()
    del bounded["candidates_avro"][3]                         # the history says MATCHED, candidates_avro does not
    live["candidate_transitions_avro"].append(step("c3", "MATCHED", 500, "e1", 1))
    live["candidates_avro"].append(row("c3", "MATCHED", ["A", "B", "C", "D"], "e1", 1))
    report = run(tmp_path, live, bounded)
    assert report["tables"]["candidates"]["value_differs"]["by_column"] == {"final_row_in_contract": 1}
    assert report["tables"]["matches"]["duplicate"]["live"] == 1
    assert counts(report)[("candidates", "only_live")] == 1


def test_rows_that_disagree_are_a_duplicate_only(tmp_path):
    bounded = base()
    bounded["triggers_avro"].append({**bounded["triggers_avro"][0], "peak_ratio": 9.0})
    assert counts(run(tmp_path, bounded=bounded)) == {("triggers", "duplicate"): 1}


def test_other_run_ids_are_never_read(tmp_path):
    directory = export(tmp_path, base(), base())
    other = copy.deepcopy(base())
    other["triggers_avro"] = [trigger(300)]
    other["candidate_transitions_avro"] = [step("c1", "DISCARDED", 900)]
    for table in reconcile.TABLES:
        write(directory, table, other[table], "live-2", "avro")
    assert reconcile.reconcile(directory, "live-1", "bounded-1")["equal"]


def test_exit_codes_and_report_file(tmp_path, capsys):
    bounded = base()
    bounded["station_health_avro"][0]["chunks"] = 29
    directory = export(tmp_path / "export", base(), bounded)
    out = tmp_path / "report.json"
    args = ["--export", directory, "--live-run-id", "live-1", "--bounded-run-id", "bounded-1"]
    assert reconcile.main(args + ["--out", str(out)]) == 1
    assert json.loads(out.read_text())["tables"]["station_health"]["value_differs"]["by_column"] == {"chunks": 1}
    assert "NOT equal: 1 differences" in capsys.readouterr().err
    assert reconcile.main(args[:-1] + ["no-such-run"]) == 2       # a mistyped id must not pass as "no difference"
    assert reconcile.main(args[:-1] + ["live-1"]) == 2
    for bad in (str(out), os.path.join(directory, "report.json")):   # existing file; inside the export
        with pytest.raises(SystemExit):
            reconcile.main(args + ["--out", bad])
