"""UC4 join (seismic.uc4.Uc4): numbers against an independent formula, one row per candidate, the same rows from every causal
order of the messages (with state reloads, repeated messages and frontier messages), and the real Dev day when its inputs exist
(the export of the Phase 4 run and the offline feature table of src/replay/uc4_offline_features.py; both are local files in out/).

  python -B -m pytest -q -p no:cacheprovider tests/test_uc4_join.py
"""
import json
import math
import os
import random
import sys

import pytest

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "src", "replay"))
import check_uc4_oracle as oracle  # noqa: E402
from seismohelpers import distance_km  # noqa: E402
from seismic import mlplatform, uc4  # noqa: E402

PARAMS = oracle.uc4_params()
STATIONS = oracle.STATIONS
DEV = ["CI.CLC..HHZ", "CI.TOW2..HHZ", "CI.SRT..HHZ", "CI.JRC2..HHZ", "CI.SLA..HHZ"]
MODEL = {"model_name": "eew_magnitude", "model_version": "t1", "type": "linear", "feature_version": "f1",
         "features": list(uc4.FEATURE_NAMES), "coefficients": [-0.9, 0.5, -0.3], "intercept": -1.0}
WALL = 1_700_000_000_000
EXPORT = os.path.join(ROOT, "out", "export", "p4g-a")
FEATURES = os.path.join(ROOT, "out", "p6a", "dev_day_features.jsonl")


# ------------------------------------------------------------------------------------------------------ a synthetic day
def scenario(seed, n=40):
    """(trigger messages, feature messages, PRELIMINARY candidate records, expected rows by candidate id)."""
    rng = random.Random(seed)
    triggers, feats, cands, expected = [], {}, [], {}
    base = 1_562_371_200_000
    used = set()
    for k in range(n):
        t0 = base + k * 60_000 + rng.randrange(0, 2000)
        members = rng.sample(DEV, 3)
        t2 = t0 + rng.randrange(200, 7000)
        t3 = t2 + rng.randrange(100, 7000)
        times = [t0, t2, t3]
        recs = []
        for s, t in zip(members, times):
            triggers.append({"type": "trigger", "seed_id": s, "kind": "TRIGGER_ON", "trigger_event_ms": t})
            used.add((s, t))
            third = WALL + t + rng.randrange(0, 2000)
            status = rng.choices([uc4.OK, uc4.GAP, uc4.INCOMPLETE, uc4.FLAT, None], [80, 5, 5, 5, 5])[0]
            if status is None:
                recs.append(None)  # no feature message at all
                continue
            ok = status == uc4.OK
            r = {"type": "trigger_features", "seed_id": s, "trigger_event_ms": t, "status": status,
                 "pd": 10 ** rng.uniform(-7.5, -3.0) if ok else None, "tauc": rng.uniform(0.1, 3.0) if ok else None,
                 "third_chunk_arrival_wall_ms": third, "ready_wall_ms": third + rng.randrange(0, 3000) if ok else None}
            feats[(s, t)] = r
            recs.append(r)
        # noise: another station triggers alone, and a member triggers again after its own member trigger
        other = rng.choice([s for s in DEV if s not in members])
        extra = [(other, t0 + rng.randrange(0, 40_000))]
        again = rng.randrange(3)
        if times[again] + 1000 <= t3 + 30_000:
            extra.append((members[again], times[again] + rng.randrange(1000, 25_000)))
        for s, t in extra:
            if (s, t) in used or any(abs(t - x) < 5 for (s2, x) in used if s2 == s):
                continue
            used.add((s, t))
            triggers.append({"type": "trigger", "seed_id": s, "kind": "TRIGGER_ON", "trigger_event_ms": t})
            if rng.random() < 0.9:
                feats[(s, t)] = {"type": "trigger_features", "seed_id": s, "trigger_event_ms": t, "status": uc4.OK,
                                 "pd": 1e-5, "tauc": 1.0, "third_chunk_arrival_wall_ms": WALL, "ready_wall_ms": WALL}
        cid = f"c{k:03d}"
        cands.append({"record_type": "candidate", "candidate_id": cid, "state": "PRELIMINARY", "first_trigger_event_ms": t0,
                      "state_event_ms": t3, "stations": members, "catalog_event_id": None, "catalog_version": None})
        expected[cid] = (members, times, recs)
    return triggers, list(feats.values()), cands, expected


def expect_row(cid, members, times, recs):
    """The row that candidate must end in, computed here with plain math, not with the core."""
    if any(r is None for r in recs):
        return {"unscored": "no_features"}
    bad = [r["status"] for r in recs if r["status"] != uc4.OK]
    if bad:
        return {"unscored": bad[0]}
    pd, tauc = [r["pd"] for r in recs], [r["tauc"] for r in recs]
    x = {"mean_log_pd": sum(math.log10(p) for p in pd) / 3, "mean_tauc": sum(tauc) / 3,
         "mean_log_dist": (math.log10(1 + distance_km(*STATIONS[members[0]], *STATIONS[members[1]]))
                           + math.log10(1 + distance_km(*STATIONS[members[0]], *STATIONS[members[2]]))) / 2}
    m = MODEL["intercept"] + sum(c * x[k] for c, k in zip(MODEL["coefficients"], uc4.FEATURE_NAMES))
    return {"prediction": m, "features": x, "third": recs[2]["third_chunk_arrival_wall_ms"],
            "ready": max(r["ready_wall_ms"] for r in recs), "t0": times[0]}


def check_rows(out, expected):
    rows = {}
    for r in out:
        if r["record_type"] in (uc4.PREDICTION, uc4.UNSCORED):
            cid = r.get("entity_id", r.get("candidate_id"))
            assert cid not in rows, f"{cid}: two rows"
            rows[cid] = r
    assert sorted(rows) == sorted(expected)
    scored = 0
    for cid, (members, times, recs) in expected.items():
        want, got = expect_row(cid, members, times, recs), rows[cid]
        if "unscored" in want:
            assert got["record_type"] == uc4.UNSCORED and got["reason"] == want["unscored"], cid
            continue
        scored += 1
        assert got["record_type"] == uc4.PREDICTION and got["model_name"] == "eew_magnitude" and got["model_version"] == "t1"
        assert abs(got["prediction"] - want["prediction"]) < 1e-12
        assert got["alerted"] is (got["prediction"] >= 4.0) and isinstance(got["alerted"], bool)
        for k, v in want["features"].items():
            assert abs(got["features"][k] - v) < 1e-12
        assert [got["event_ms"], got["third_chunk_arrival_wall_ms"], got["ready_wall_ms"]] == [want["t0"], want["third"], want["ready"]]
        assert got["prediction"] == mlplatform.score(MODEL, got["features"])
    return scored


def test_every_candidate_ends_in_one_row_with_the_expected_numbers():
    triggers, feats, cands, expected = scenario(1)
    out = oracle.run_join(triggers + feats + cands, MODEL)
    assert check_rows(out, expected) >= 20
    reasons = {r["reason"] for r in out if r["record_type"] == uc4.UNSCORED}
    assert {"no_features", uc4.GAP} <= reasons or len(reasons) >= 2
    assert sum(r["alerted"] for r in out if r["record_type"] == uc4.PREDICTION) >= 1


@pytest.mark.parametrize("seed", range(200))
def test_the_same_rows_from_every_causal_order(seed):
    """Random causal orders (triggers, features and candidates interleaved; repeated messages; frontier messages; state reloads):
    the same records, exactly one row per candidate, the numbers of the formula."""
    triggers, feats, cands, expected = scenario(seed % 10 + 100, n=25)
    rng = random.Random(seed)
    messages = oracle.causal_order(triggers, feats, cands, rng, frontier_p=0.2)
    assert any(m["type"] == "frontier" for m in messages)
    out = oracle.run_join(messages, MODEL, rng, reload_p=0.1)
    check_rows(out, expected)
    reference = oracle.run_join(triggers + feats + cands, MODEL)
    assert oracle.canonical(out) == oracle.canonical(reference)


# ------------------------------------------------------------------------------------------------------ details
def one_candidate(first_offset=0, state="PRELIMINARY"):
    s = DEV[:3]
    triggers = [{"type": "trigger", "seed_id": x, "kind": "TRIGGER_ON", "trigger_event_ms": t} for x, t in zip(s, (1000, 2000, 3000))]
    feats = [{"type": "trigger_features", "seed_id": x, "trigger_event_ms": t, "status": "ok", "pd": 1e-5, "tauc": 1.0,
              "third_chunk_arrival_wall_ms": 5, "ready_wall_ms": 6} for x, t in zip(s, (1000, 2000, 3000))]
    cand = {"record_type": "candidate", "candidate_id": "x", "state": state, "first_trigger_event_ms": 1000 - first_offset,
            "state_event_ms": 3000, "stations": s}
    return triggers, feats, cand


def test_only_preliminary_candidates_are_used_and_a_repeat_is_ignored():
    triggers, feats, cand = one_candidate()
    core = uc4.Uc4(PARAMS, STATIONS, MODEL)
    for m in triggers + feats:
        core.feed(m)
    assert core.feed({**cand, "state": "CONFIRMED"}) == [] and core.feed({**cand, "state": "DISCARDED"}) == []
    first = core.feed(cand, wall_ms=77)
    assert [r["record_type"] for r in first] == [uc4.TRAINING_ROW, uc4.PREDICTION] and first[1]["emitted_wall_ms"] == 77
    assert core.feed(cand) == [] and core.feed(feats[0]) == []


def test_without_a_model_only_the_training_row_is_written():
    triggers, feats, cand = one_candidate()
    core = uc4.Uc4(PARAMS, STATIONS)
    out = [r for m in triggers + feats + [cand] for r in core.feed(m)]
    assert [r["record_type"] for r in out] == [uc4.TRAINING_ROW]
    assert out[0]["stations"] == DEV[:3] and out[0]["trigger_event_ms"] == [1000, 2000, 3000] and out[0]["consistent"]
    assert set(out[0]["features"]) >= {*uc4.FEATURE_NAMES, "pd_1", "pd_2", "pd_3", "tauc_1", "tauc_2", "tauc_3"}


def test_a_first_trigger_that_is_not_the_first_member_is_marked():
    triggers, feats, cand = one_candidate(first_offset=1)  # the candidate says 999: the station's first trigger in [999, 3000] is 1000
    core = uc4.Uc4(PARAMS, STATIONS, MODEL)
    out = [r for m in triggers + feats + [cand] for r in core.feed(m)]
    assert out[0]["record_type"] == uc4.TRAINING_ROW and out[0]["consistent"] is False


def test_a_candidate_whose_member_trigger_is_unknown_is_not_scored():
    triggers, feats, cand = one_candidate()
    core = uc4.Uc4(PARAMS, STATIONS, MODEL)
    out = [r for m in triggers[:2] + feats + [cand] for r in core.feed(m)]
    assert [(r["record_type"], r["reason"]) for r in out] == [(uc4.UNSCORED, "member_trigger_missing")]
    short = core.feed({**cand, "candidate_id": "y", "stations": DEV[:2]})
    assert [r["reason"] for r in short] == ["stations"]


def test_end_of_input_and_the_frontier_give_up_on_missing_features():
    triggers, feats, cand = one_candidate()
    for how in ("end", "frontier"):
        core = uc4.Uc4(PARAMS, STATIONS, MODEL)
        for m in triggers + feats[:2] + [cand]:
            assert core.feed(m) == [] or m is cand
        assert core.waiting
        late = 3000 + PARAMS.window_ms + PARAMS.incomplete_after_ms + PARAMS.margin_ms
        assert core.feed({"type": "frontier", "frontier_ms": late - 1}) == []
        out = core.feed({"type": "end_of_input"}) if how == "end" else core.feed({"type": "frontier", "frontier_ms": late})
        assert [(r["record_type"], r["reason"]) for r in out] == [(uc4.UNSCORED, "no_features")] and not core.waiting
        assert core.feed(feats[2]) == []  # a feature that comes too late finds no candidate


def test_the_state_stays_small_and_waiting_features_survive_pruning():
    triggers, feats, cands, _ = scenario(5, n=40)
    core = uc4.Uc4(PARAMS, STATIONS, MODEL)
    for m in triggers + feats:
        core.feed(m)
    full = len(core.dump())
    core.feed({"type": "frontier", "frontier_ms": max(t["trigger_event_ms"] for t in triggers) + 1_000_000})
    assert len(core.dump()) < full // 20 and not core.ons and not core.feats
    # a candidate that waits for one feature keeps the features it has
    triggers, feats, cand = one_candidate()
    core = uc4.Uc4(PARAMS, STATIONS, MODEL)
    for m in triggers + feats[:2] + [cand]:
        core.feed(m)
    core.feed({"type": "frontier", "frontier_ms": 3000 + 50_000})
    assert len(core.feats) == 2 and core.feed(feats[2])[-1]["record_type"] == uc4.PREDICTION


def test_event_time_option_and_state_version():
    triggers, feats, cand = one_candidate()
    p = uc4.Params.from_config({"uc4": {**json.load(open(os.path.join(ROOT, "conf", "uc4.v1.json")))["uc4"], "event_time": "ready"}})
    core = uc4.Uc4(p, STATIONS, MODEL)
    out = [r for m in triggers + feats + [cand] for r in core.feed(m)]
    assert out[-1]["event_ms"] == 3000 + 3000
    bad = json.loads(core.dump())
    bad["v"] = 99
    with pytest.raises(ValueError, match="state version"):
        uc4.Uc4.load(json.dumps(bad), PARAMS, STATIONS)


# ------------------------------------------------------------------------------------------------------ the real Dev day
needs_day = pytest.mark.skipif(not (os.path.isdir(EXPORT) and os.path.exists(FEATURES)),
                               reason="needs out/export/p4g-a and out/p6a/dev_day_features.jsonl (local, rebuildable)")


@needs_day
def test_membership_equals_uc2_for_every_dev_day_candidate():
    report, prelim = oracle.membership_report(EXPORT, "p4-live-dev-a")
    assert report["triggers_on"] == 5727 and report["candidates_offline"] == report["candidates_exported"] == 986
    assert report["same_candidates_as_export"] and report["same_first_trigger_and_state_event_as_export"]
    assert report["n_different"] == 0 and report["members_equal_uc2"] == 986
    assert report["first_and_third_trigger_equal_to_candidate"] == 986
    # the check can fail: the last trigger of a station in the window would not do
    assert report["candidates_with_a_retrigger_inside_the_window"] > 0
    assert report["control_last_trigger_rule_differs_from_uc2"] > 0


@needs_day
def test_the_dev_day_join_gives_one_row_per_candidate_in_every_order():
    triggers_on = [r for r in oracle.load(EXPORT, "triggers_avro") if r["run_id"] == "p4-live-dev-a" and r["kind"] == "TRIGGER_ON"]
    features = oracle.read_jsonl(FEATURES)
    assert oracle.features_report(triggers_on, features)["same_triggers"]
    _, prelim = oracle.membership_report(EXPORT, "p4-live-dev-a")
    report = oracle.join_report(prelim, triggers_on, features, MODEL, orders=3, seed=40)
    assert report["ok"] and report["one_row_per_candidate"] and report["rows"] == 986 and report["inconsistent_members"] == 0
