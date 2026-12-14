"""Phase 6d: the UC4 join uses the triggers UC2 used for a candidate (uc4_groups.GroupTracingUc2), not the first TRIGGER_ON of each
station in the window. In 3 of the 811 candidates of the training windows UC2 had used an earlier trigger of a station for another
candidate, and the 6a rule picked that earlier one (tests/data/uc4_membership_cases.json holds the trigger logs of those three
clusters). uc2.py is not changed; the candidates UC2 emits are the same with and without the tracing subclass."""
import json
import os
import sys

import pytest

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "src", "replay"))
import check_uc4_oracle as oracle  # noqa: E402
from seismic import uc2, uc4, uc4_groups  # noqa: E402

CASES = json.load(open(os.path.join(ROOT, "tests", "data", "uc4_membership_cases.json"), encoding="utf-8"))
EXPORT = os.path.join(ROOT, "out", "export", "p4g-a")
FEATURES = os.path.join(ROOT, "out", "p6a", "dev_day_features.jsonl")
needs_day = pytest.mark.skipif(not (os.path.isdir(EXPORT) and os.path.exists(FEATURES)),
                               reason="needs out/export/p4g-a and out/p6a/dev_day_features.jsonl (local, rebuildable)")
MODEL = {"model_name": "eew_magnitude", "model_version": "t", "type": "linear", "feature_version": "f1",
         "features": list(uc4.FEATURE_NAMES), "coefficients": [0.5, 0.2, 0.1], "intercept": 6.0}


def run(log, tracing, reload_every=0):
    """The messages of a cluster through step(); every trigger gets valid features (the values do not matter here)."""
    triggers = [m for m in log if m["kind"] == "TRIGGER_ON"]
    feats = [{"type": "trigger_features", "seed_id": m["seed_id"], "trigger_event_ms": m["trigger_event_ms"], "status": "ok", "pd": 1e-4,
              "tauc": 1.0, "third_chunk_arrival_wall_ms": None, "ready_wall_ms": None} for m in triggers]
    cls = uc4_groups.GroupTracingUc2 if tracing else uc2.Uc2
    core2, core4 = cls(uc2.Params.from_rules(oracle.RULES), oracle.STATIONS, 1), uc4.Uc4(oracle.uc4_params(), oracle.STATIONS, MODEL)
    out = []
    for i, m in enumerate(log + feats + [{"type": "end_of_input"}]):
        if reload_every and i % reload_every == reload_every - 1:
            core2 = cls.load(core2.dump(), core2.params, oracle.STATIONS, 1)
            core4 = uc4.Uc4.load(core4.dump(), oracle.uc4_params(), oracle.STATIONS, MODEL)
        out += uc4.step(core2, core4, m, None)
    return out, core2


def rows_of(out):
    return {r["candidate_id"]: r for r in out if r["record_type"] == uc4.TRAINING_ROW}


@pytest.mark.parametrize("cluster", sorted(CASES["clusters"]))
def test_the_known_cases_use_the_triggers_of_uc2(cluster):
    log = CASES["clusters"][cluster]["log"]
    plain, _ = run(log, tracing=False)
    traced, core2 = run(log, tracing=True)
    old, new = rows_of(plain), rows_of(traced)
    known = [c for c in CASES["known"] if c in new]
    assert len(known) == 1
    assert not old[known[0]]["consistent"]                          # the case reproduces: the 6a rule differs from UC2 here
    assert all(r["consistent"] for r in new.values())               # the members are UC2's: first and third trigger are the candidate's own
    # UC2's emitted candidates do not depend on the subclass
    as_candidates = lambda out: [r for r in out if r["record_type"] == uc2.CANDIDATE]
    assert as_candidates(plain) == as_candidates(traced)
    # an independent record of UC2's group (the oracle's own subclass) gives the same three (station, time) pairs
    prelim, truth = oracle.association([m for m in log if m["kind"] == "TRIGGER_ON"])
    for cid, r in new.items():
        assert [[s, t] for s, t in zip(r["stations"], r["trigger_event_ms"])] == [list(x) for x in truth[cid][:3]]
    # only the candidates of the known case differ between the two rules
    assert {c for c in new if new[c]["trigger_event_ms"] != old[c]["trigger_event_ms"]} == set(known)
    assert not core2.groups                                         # the notes are used up by step()


def test_state_reload_between_messages_changes_nothing():
    log = CASES["clusters"]["38"]["log"]
    plain_run, _ = run(log, tracing=True)
    reloaded, _ = run(log, tracing=True, reload_every=5)
    assert oracle.canonical(plain_run) == oracle.canonical(reloaded)


def test_members_that_do_not_match_the_stations_end_unscored():
    core4 = uc4.Uc4(oracle.uc4_params(), oracle.STATIONS, MODEL)
    c = {"record_type": "candidate", "state": "PRELIMINARY", "candidate_id": "x", "first_trigger_event_ms": 1000, "state_event_ms": 3000,
         "stations": ["CI.CLC..HHZ", "CI.TOW2..HHZ", "CI.SLA..HHZ"],
         "members": [["CI.CLC..HHZ", 1000], ["CI.SLA..HHZ", 2000], ["CI.TOW2..HHZ", 3000]]}
    out = core4.feed(c)
    assert [(r["record_type"], r["reason"]) for r in out] == [(uc4.UNSCORED, "member_trigger_missing")]


def test_without_members_the_join_falls_back_to_the_first_trigger_in_the_window():
    core4 = uc4.Uc4(oracle.uc4_params(), oracle.STATIONS, MODEL)
    for seed, t in (("CI.CLC..HHZ", 1000), ("CI.TOW2..HHZ", 2000), ("CI.SLA..HHZ", 3000)):
        core4.feed({"type": "trigger", "seed_id": seed, "kind": "TRIGGER_ON", "trigger_event_ms": t})
    core4.feed({"record_type": "candidate", "state": "PRELIMINARY", "candidate_id": "y", "first_trigger_event_ms": 1000, "state_event_ms": 3000,
                "stations": ["CI.CLC..HHZ", "CI.TOW2..HHZ", "CI.SLA..HHZ"]})
    assert core4.waiting["y"]["times"] == [1000, 2000, 3000]


@needs_day
def test_dev_day_986_of_986_with_the_group_of_uc2():
    triggers = [r for r in oracle.load(EXPORT, "triggers_avro") if r["run_id"] == "p4-live-dev-a" and r["kind"] == "TRIGGER_ON"]
    features = oracle.read_jsonl(FEATURES)
    log = [oracle.trigger_message(r) for r in sorted(triggers, key=lambda r: (r["trigger_event_ms"], r["seed_id"]))]
    core2 = uc4_groups.GroupTracingUc2(uc2.Params.from_rules(oracle.RULES), oracle.STATIONS, 1)
    core4 = uc4.Uc4(oracle.uc4_params(), oracle.STATIONS, MODEL)
    out = []
    for m in log + [oracle.feature_message(r) for r in features] + [{"type": "end_of_input"}]:
        out += uc4.step(core2, core4, m, None)
    prelim, truth = oracle.association(triggers)
    rows = rows_of(out)
    assert len(prelim) == len(rows) == 986
    assert all(r["consistent"] for r in rows.values())
    assert all([[s, t] for s, t in zip(r["stations"], r["trigger_event_ms"])] == [list(x) for x in truth[cid][:3]] for cid, r in rows.items())
    assert not [r for r in out if r["record_type"] == uc4.UNSCORED]
    # the same rows as the 6a rule gives on this day (it never differed here)
    plain = oracle.run_join([oracle.trigger_message(r) for r in triggers] + [oracle.feature_message(r) for r in features] + prelim, MODEL)
    assert {c: r["features"] for c, r in rows.items()} == {r["candidate_id"]: r["features"] for r in plain if r["record_type"] == uc4.TRAINING_ROW}


@needs_day
def test_all_811_training_candidates_are_consistent_in_the_local_rows():
    path = os.path.join(ROOT, "out", "p6c", "rows-d1", "rows.jsonl")
    if not os.path.exists(path):
        pytest.skip("the rows of the 6d rebuild are local (out/p6c/rows-d1)")
    rows = [json.loads(line) for line in open(path, encoding="utf-8")]
    assert len(rows) == 811 and all(r["consistent"] for r in rows)
    assert sum(r["usable"] for r in rows) == 533


def test_the_parquet_twins_of_predictions_include_the_two_uc4_wall_fields():
    from seismic import timecols
    assert timecols.twins("predictions_avro") == ("event_ts", "third_chunk_arrival_wall_ts", "ready_wall_ts", "emitted_wall_ts")


# ------------------------------------------------------------------------------------------------ the guard on Uc2._place
def test_uc4_groups_depends_on_uc2_place_and_this_breaks_when_it_changes():
    """uc4_groups wraps the private Uc2._place and rebuilds UC2's group from the anchors it holds before the call. A change of that
    method's signature, of the anchors, or of how a group is built must fail here, not go unnoticed in a run."""
    import inspect
    assert list(inspect.signature(uc2.Uc2._place).parameters) == ["self", "t", "seed_id", "out"]
    assert list(inspect.signature(uc4_groups.GroupTracingUc2._place).parameters) == ["self", "t", "seed_id", "out"]
    for cluster in CASES["clusters"].values():
        core = uc4_groups.GroupTracingUc2(uc2.Params.from_rules(oracle.RULES), oracle.STATIONS, 1)
        out = []
        for m in cluster["log"] + [{"type": "end_of_input"}]:
            out += core.feed(m)
        prelim = [r for r in out if r["record_type"] == uc2.CANDIDATE and r["state"] == uc2.PRELIMINARY]
        assert prelim and set(core.groups) == {r["candidate_id"] for r in prelim}      # a note for every candidate UC2 created, and no other
        for r in prelim:
            group = core.groups[r["candidate_id"]]
            # UC2's own record of the candidate: the stations in its order, the first trigger, and the trigger that completed the group
            assert [s for s, _ in group][:len(r["stations"])] == r["stations"][:len(group)]
            assert group[0][1] == r["first_trigger_event_ms"]
            assert group[2][1] == r["state_event_ms"]
            assert [t for _, t in group] == sorted(t for _, t in group)
            assert len({s for s, _ in group}) == len(group)


def test_a_wrong_note_is_seen_as_inconsistent_by_the_join():
    """If the notes ever disagreed with UC2's own candidate (first trigger, third trigger), the row says so (consistent = false)."""
    core4 = uc4.Uc4(oracle.uc4_params(), oracle.STATIONS, MODEL)
    stations = ["CI.CLC..HHZ", "CI.TOW2..HHZ", "CI.SLA..HHZ"]
    for s, t in zip(stations, (1000, 2000, 3500)):
        core4.feed({"type": "trigger_features", "seed_id": s, "trigger_event_ms": t, "status": "ok", "pd": 1e-4, "tauc": 1.0,
                    "third_chunk_arrival_wall_ms": None, "ready_wall_ms": None})
    out = core4.feed({"record_type": "candidate", "state": "PRELIMINARY", "candidate_id": "z", "first_trigger_event_ms": 1000, "state_event_ms": 3000,
                      "stations": stations, "members": [[s, t] for s, t in zip(stations, (1000, 2000, 3500))]})
    assert [r["consistent"] for r in out if r["record_type"] == uc4.TRAINING_ROW] == [False]
