"""UC3 core: the cell grid, the latest-version map, causal features, expanding rates, labels and settle rules.

The course fixtures (M2.9 -> M3.1, an event that moves to another cell, a repeated publication) run through the core with the
messages the reference producer builds from them. A seeded random feed of 130 days with revisions and moves is checked against an
oracle that keeps no state (it rebuilds the event map from the rows at every tick) and against the course scorer's own label rule.

  python -B -m pytest -q -p no:cacheprovider tests
"""
import csv
import json
import math
import os
import random
import sys

import pytest

from conftest import ROOT
from seismic import mlplatform, uc3

ASSETS = os.path.join(ROOT, "course-assets-v1")
sys.path.insert(0, os.path.join(ASSETS, "scorer"))
sys.path.insert(0, os.path.join(ROOT, "src", "replay"))
import catalog_history  # noqa: E402
import scorer  # noqa: E402  (read-only course scorer: the oracle for cell ids and labels)

CELLS = uc3.load_cells(os.path.join(ASSETS, "data", "regions.geojson"))
FAULT = dict(CELLS)
T0 = 1_561_939_200_000                      # 2019-07-01T00:00:00Z, a slot time
SIX_H = 6 * uc3.HOUR
END = uc3.END_OF_TIME


FIVE_A = {"max_mag_min_magnitude": 1.5, "pseudo_count": 0.5}      # what Phase 5a used; the course-literal values are the config's


def params(emit_from=0, warmup_until=0, emit_until=END, models=(), literal=False):
    """The Phase 5a values by default (max_mag_7d over counted events, pseudo count 0.5); literal=True: the shipped config's."""
    return uc3.Params(CELLS, emit_from, warmup_until, emit_until, tuple(models), "f1", 1.5,
                      0.0 if literal else 1.5, 0.0 if literal else 0.5)


def pub(eid, version, available, origin, lat, lon, mag):
    return {"type": "publication", "event_id": eid, "version": version, "available_at_ms": available, "origin_ms": origin,
            "lat": lat, "lon": lon, "depth_km": 8.0, "magnitude": mag, "mag_type": "l"}


def tick(t):
    return {"type": "slot_tick", "slot_ms": t}


def run(messages, p=None, core=None):
    core = core or uc3.Uc3(p or params())
    out = []
    for m in messages:
        out += core.feed(m)
    return core, out


def profiles(out):
    return {(r["event_ms"], r["entity_id"]): r["features"] for r in out if r["record_type"] == "profile"}


# ------------------------------------------------------------------ the grid
def test_cell_ids_equal_the_scorers_on_a_grid_and_at_the_borders():
    rng = random.Random(3)
    points = [(rng.uniform(31, 38), rng.uniform(-122, -113)) for _ in range(3000)]
    points += [(32.0, -121.0), (36.999999, -114.000001), (37.0, -118.0), (35.0, -114.0), (35.5, -118.0), (31.999, -118.0),
               (34.4999, -117.5001), (34.5, -117.5)]
    for lat, lon in points:
        assert uc3.cell_id(lat, lon) == scorer.cell_id(lat, lon), (lat, lon)


def test_the_cells_are_the_140_of_the_course_in_south_west_order():
    assert len(CELLS) == 140 and len({c for c, _ in CELLS}) == 140
    assert CELLS[0][0] == "32.0_-121.0" and CELLS[-1][0] == "36.5_-114.5"
    assert all(uc3.cell_id(float(c.split("_")[0]) + 0.25, float(c.split("_")[1]) + 0.25) == c for c, _ in CELLS)
    assert FAULT["35.5_-118.0"] > 0


# ------------------------------------------------------------------ the course fixtures
def fixture_messages(name, drop_events=False):
    """The messages the reference producer builds from a fixture file (via the history producer, which equals it)."""
    path = os.path.join(ASSETS, "fixtures", name)
    out = [m for _, m, _ in catalog_history.messages(path, 0, END)]
    return [m for m in out if m["type"] == "slot_tick"] if drop_events else out


SLOT_12, SLOT_18 = 1_562_587_200_000, 1_562_608_800_000        # 2019-07-08T12:00Z and 18:00Z
WINDOW_START = SLOT_12 - 12 * uc3.HOUR                          # 2019-07-08T00:00Z: where the history begins


def background():
    """Some events before the fixtures so that deltas are measured against a non-trivial cell."""
    return [tick(WINDOW_START), pub("bg1", 1, SLOT_12 - 20 * uc3.HOUR, SLOT_12 - 21 * uc3.HOUR, 35.7, -117.6, 2.0),
            pub("bg2", 1, SLOT_12 - 9 * uc3.HOUR, SLOT_12 - 10 * uc3.HOUR, 35.2, -118.2, 3.3)]


def delta(name, feature, cell, slot):
    with_events = profiles(run(background() + fixture_messages(name))[1])
    without = profiles(run(background() + fixture_messages(name, drop_events=True))[1])
    return with_events[(slot, cell)][feature] - without[(slot, cell)][feature]


EXPECTED = json.load(open(os.path.join(ASSETS, "fixtures", "catalog_fixtures_expected.json")))


def test_fixture_m29_revised_to_m31():
    e = EXPECTED["revision_m29_to_m31.csv"]
    for slot, label in ((SLOT_12, "slot 2019-07-08T12:00Z"), (SLOT_18, "slot 2019-07-08T18:00Z")):
        want = e[label]["cell 35.5_-118.0"]
        assert delta("revision_m29_to_m31.csv", "n_m3_30d", "35.5_-118.0", slot) == want["n_m3_30d_delta"]
        assert delta("revision_m29_to_m31.csv", "n_1d", "35.5_-118.0", slot) == want["n_1d_delta"]
    # at 12:00 the event is M2.9 (no M >= 3, but counted, and hours_since_m3 unchanged); at 18:00 it is M3.1
    assert delta("revision_m29_to_m31.csv", "max_mag_7d", "35.5_-118.0", SLOT_12) == pytest.approx(2.9 - 2.0)
    assert delta("revision_m29_to_m31.csv", "max_mag_7d", "35.5_-118.0", SLOT_18) == pytest.approx(3.1 - 2.0)


def test_fixture_event_that_moves_between_cells_counts_once_and_in_the_right_cell():
    e = EXPECTED["revision_moves_cell.csv"]
    for slot, label in ((SLOT_12, "slot 2019-07-08T12:00Z"), (SLOT_18, "slot 2019-07-08T18:00Z")):
        for cell, want in e[label].items():
            assert delta("revision_moves_cell.csv", "n_m3_30d", cell, slot) == want, (label, cell)
            assert delta("revision_moves_cell.csv", "n_1d", cell, slot) == want, (label, cell)
    total_12 = sum(delta("revision_moves_cell.csv", "n_30d", c, SLOT_12) for c, _ in CELLS)
    total_18 = sum(delta("revision_moves_cell.csv", "n_30d", c, SLOT_18) for c, _ in CELLS)
    assert total_12 == total_18 == 1          # one earthquake, never two


def test_fixture_repeated_publication_counts_once():
    want = EXPECTED["duplicate_publication.csv"]["slot 2019-07-08T12:00Z"]["cell 35.5_-118.0"]["n_1d_delta"]
    assert delta("duplicate_publication.csv", "n_1d", "35.5_-118.0", SLOT_12) == want == 1
    assert delta("duplicate_publication.csv", "n_30d", "35.5_-118.0", SLOT_12) == 1


# ------------------------------------------------------------------ small hand-made cases
def test_windows_are_open_at_the_far_end_and_closed_at_the_tick_and_quiet_cells_are_included():
    t = T0 + 40 * uc3.DAY
    origins = [t - uc3.DAY, t - uc3.DAY + 1, t - 7 * uc3.DAY, t - 7 * uc3.DAY + 1, t - 30 * uc3.DAY, t - 30 * uc3.DAY + 1, t]
    msgs = [tick(T0)] + [pub(f"e{i}", 1, min(o + 1, t), o, 35.7, -117.6, 2.0) for i, o in enumerate(origins)] + [tick(t)]
    core, out = run(msgs, params(emit_from=t))
    rows = [r for r in out if r["record_type"] == "profile"]
    assert len(rows) == 140 and sorted(r["entity_id"] for r in rows) == sorted(c for c, _ in CELLS)
    f = {r["entity_id"]: r["features"] for r in rows}["35.5_-118.0"]
    assert (f["n_1d"], f["n_7d"], f["n_30d"]) == (2, 4, 6)          # an origin exactly a window ago is outside (t - w, t], one at t is inside
    quiet = {r["entity_id"]: r["features"] for r in rows}["32.0_-121.0"]
    assert (quiet["n_1d"], quiet["n_7d"], quiet["n_30d"], quiet["n_m3_30d"], quiet["max_mag_7d"]) == (0, 0, 0, 0, 0.0)
    assert quiet["hours_since_m3"] == uc3.CAP_HOURS and quiet["fault_km"] == FAULT["32.0_-121.0"]


def test_hours_since_m3_is_capped_and_survives_folding():
    m3 = T0 - 400 * uc3.DAY
    msgs = [tick(m3 - uc3.DAY), pub("big", 1, m3 + 1000, m3, 35.7, -117.6, 3.4)]
    t = m3 + 10 * uc3.HOUR
    msgs += [tick(t)]
    _, out = run(msgs)
    assert profiles(out)[(t, "35.5_-118.0")]["hours_since_m3"] == pytest.approx(10.0)
    core, out = run(msgs[:2] + [tick(m3 + k * SIX_H) for k in range(2, 1600)])
    p = profiles(out)
    assert p[(m3 + 40 * SIX_H, "35.5_-118.0")]["hours_since_m3"] == pytest.approx(240.0)         # 10 days, still in the map
    assert p[(m3 + 200 * SIX_H, "35.5_-118.0")]["hours_since_m3"] == pytest.approx(1200.0)       # 50 days: folded, still known
    assert p[(m3 + 1500 * SIX_H, "35.5_-118.0")]["hours_since_m3"] == uc3.CAP_HOURS             # over 365 days: the cap
    assert p[(m3 + 200 * SIX_H, "32.0_-121.0")]["hours_since_m3"] == uc3.CAP_HOURS


def test_expanding_rates_and_the_base_rate():
    start = T0
    t = start + 45 * uc3.DAY
    msgs = [tick(start)] + [pub(f"a{i}", 1, start + (i + 1) * uc3.DAY, start + (i + 1) * uc3.DAY - 1000, 35.7, -117.6, 2.0 + (i % 2))
                            for i in range(40)] + [tick(t)]
    _, out = run(msgs)
    f = {r["entity_id"]: r for r in out if r["record_type"] == "profile"}["35.5_-118.0"]
    weeks, days = 45 / 7, 45.0
    assert f["features"]["n_7d"] == 2                       # the events of days 39 and 40
    assert f["features"]["rate_ratio_7d"] == pytest.approx(2 / ((40 + 0.5) / weeks))
    assert f["baseline"] == pytest.approx(1 - math.exp(-7 * ((20 + 0.5) / days)), rel=1e-12)        # 20 events of M3.0
    quiet = {r["entity_id"]: r for r in out if r["record_type"] == "profile"}["32.0_-121.0"]
    assert quiet["baseline"] == pytest.approx(1 - math.exp(-7 * (0.5 / days)))
    assert quiet["features"]["rate_ratio_7d"] == 0.0


def test_ties_repeats_and_heartbeats():
    msgs = [tick(T0), pub("x", 1, T0 + 5, T0 + 1, 35.7, -117.6, 2.5), pub("x", 1, T0 + 5, T0 + 1, 35.7, -117.6, 2.5),
            pub("x", 2, T0 + 9, T0 + 1, 35.7, -117.6, 2.6), pub("x", 1, T0 + 10, T0 + 1, 35.7, -117.6, 9.9),   # a lower version later
            {"type": "heartbeat", "event_ms": T0 + 30}, tick(T0 + SIX_H), tick(T0 + SIX_H), tick(T0 + SIX_H - 1)]
    core, out = run(msgs)
    assert [r["event_ms"] for r in out if r["record_type"] == "profile"] == [T0] * 140 + [T0 + SIX_H] * 140
    f = profiles(out)[(T0 + SIX_H, "35.5_-118.0")]
    assert (f["n_1d"], f["max_mag_7d"]) == (1, 2.6)                      # one event, its latest version, the repeat and the old one ignored
    plain = [m for m in msgs if m["type"] != "heartbeat"]
    assert run(plain)[1] == out                                           # heartbeats change nothing


def test_events_below_the_minimum_magnitude_are_not_stored_but_a_stored_one_revised_down_stops_counting():
    msgs = [tick(T0), pub("small", 1, T0 + 100, T0 + 50, 35.7, -117.6, 1.2), pub("up", 1, T0 + 200, T0 + 60, 35.7, -117.6, 1.6),
            pub("up", 2, T0 + 300, T0 + 60, 35.7, -117.6, 1.4), pub("small", 2, T0 + 400, T0 + 50, 35.7, -117.6, 1.8), tick(T0 + SIX_H)]
    core, out = run(msgs)
    assert set(core.recent) == {"up", "small"}
    assert profiles(out)[(T0 + SIX_H, "35.5_-118.0")]["n_1d"] == 1        # "small" rose to 1.8, "up" fell to 1.4


def test_an_event_that_leaves_the_grid_stops_counting_and_one_outside_never_counts():
    msgs = [tick(T0), pub("o", 1, T0 + 5, T0 + 1, 40.0, -117.6, 3.0), pub("m", 1, T0 + 6, T0 + 2, 35.7, -117.6, 3.0),
            pub("m", 2, T0 + 7, T0 + 2, 38.0, -117.6, 3.0), tick(T0 + SIX_H)]
    _, out = run(msgs)
    assert sum(f["n_30d"] for (t, c), f in profiles(out).items() if t == T0 + SIX_H) == 0


def test_emission_window_warm_up_tags_and_models():
    model = {"model_name": "forecast_m3_7d", "model_version": "t1", "type": "logistic", "feature_version": "f1",
             "features": ["n_7d", "max_mag_7d"], "coefficients": [0.5, 0.25], "intercept": -2.0}
    p = params(emit_from=T0 + SIX_H, warmup_until=T0 + 3 * SIX_H, emit_until=T0 + 5 * SIX_H, models=[model])
    msgs = [tick(T0 + k * SIX_H) for k in range(7)]
    _, out = run(msgs, p)
    slots = sorted({r["event_ms"] for r in out if r["record_type"] == "forecast"})
    assert slots == [T0 + k * SIX_H for k in (1, 2, 3, 4)]
    warm = {r["event_ms"]: r["is_warmup"] for r in out if r["record_type"] == "forecast"}
    assert warm == {T0 + SIX_H: True, T0 + 2 * SIX_H: True, T0 + 3 * SIX_H: False, T0 + 4 * SIX_H: False}
    fc = [r for r in out if r["record_type"] == "forecast"][0]
    assert fc["prediction"] == pytest.approx(mlplatform.score(model, fc["features"])) and 0 < fc["baseline"] < 1
    assert len([r for r in out if r["record_type"] == "forecast"]) == 4 * 140 and len([r for r in out if r["record_type"] == "profile"]) == 4 * 140


def test_models_with_unknown_features_or_another_feature_version_are_refused():
    base = {"model_name": "m", "model_version": "v", "type": "linear", "feature_version": "f1", "features": ["n_7d"], "coefficients": [1.0]}
    with pytest.raises(ValueError):
        params(models=[dict(base, features=["n_8d"])])
    with pytest.raises(ValueError):
        params(models=[dict(base, feature_version="f2")])


# ------------------------------------------------------------------ labels
IN, LATE, DOWN = uc3.cell_id(35.7, -117.6), uc3.cell_id(35.2, -118.2), uc3.cell_id(34.7, -117.2)
MOVED = uc3.cell_id(35.7, -117.2)


def label_feed():
    """A cell with an M3.2 event 3 days after a slot, one just after the 7-day window, and one that is revised to M2.8."""
    s = T0 + SIX_H
    return s, [tick(T0), pub("in", 1, s + 3 * uc3.DAY + 1000, s + 3 * uc3.DAY, 35.7, -117.6, 3.2),
               pub("late", 1, s + 7 * uc3.DAY + 2000, s + 7 * uc3.DAY + 1000, 35.2, -118.2, 3.5),
               pub("down", 1, s + 2 * uc3.DAY + 1000, s + 2 * uc3.DAY, 34.7, -117.2, 3.1),
               pub("down", 2, s + 4 * uc3.DAY, s + 2 * uc3.DAY, 34.7, -117.2, 2.8)]


def test_labels_are_decided_at_t_plus_14_days_never_zero_before():
    s, msgs = label_feed()
    ticks = [tick(T0 + k * SIX_H) for k in range(1, 4 * 20)]
    model = {"model_name": "forecast_m3_7d", "model_version": "t1", "type": "logistic", "feature_version": "f1",
             "features": ["n_7d"], "coefficients": [0.1], "intercept": -3.0}
    core = uc3.Uc3(params(emit_from=s, emit_until=s + SIX_H, models=[model]))
    labels, evaluations = {}, []
    stream = sorted(msgs + ticks, key=lambda x: x.get("available_at_ms", x.get("slot_ms", 0)))
    for m in stream:
        for r in core.feed(m):
            if r["record_type"] == "label":
                labels[r["entity_id"]] = (r["label"], r["label_version"], r["decided_ms"])
            if r["record_type"] == "evaluation":
                evaluations.append(r)
    assert set(labels) == {c for c, _ in CELLS} and all(v[2] == s + 14 * uc3.DAY for v in labels.values())
    assert labels[IN][0] == 1 and labels[LATE][0] == 0                         # "late" is outside (s, s+7d]
    assert labels[DOWN][0] == 0                                                 # "down" was revised to 2.8 before the decision
    assert sum(v[0] for v in labels.values()) == 1
    assert len(evaluations) == 140
    e = {r["entity_id"]: r for r in evaluations}[IN]
    assert e["squared_error"] == pytest.approx((e["prediction"] - 1) ** 2) and e["baseline_squared_error"] == pytest.approx((e["baseline"] - 1) ** 2)
    assert core.slots[s]["labels"] is not None


def test_no_label_before_the_cutoff():
    s, msgs = label_feed()
    core = uc3.Uc3(params(emit_from=s, emit_until=s + SIX_H))
    seen = []
    for m in [tick(T0), tick(s)] + [tick(s + k * SIX_H) for k in range(1, 4 * 14)]:
        seen += [r for r in core.feed(m) if r["record_type"] == "label"]
    assert seen == []                                                          # t + 14 days is the first tick not yet reached
    assert [r["event_ms"] for r in core.feed(tick(s + 14 * uc3.DAY)) if r["record_type"] == "label"] == [s] * 140


def test_a_late_revision_changes_a_decided_label_and_evaluates_again():
    s, msgs = label_feed()
    model = {"model_name": "forecast_m3_7d", "model_version": "t1", "type": "logistic", "feature_version": "f1",
             "features": ["n_7d"], "coefficients": [0.1], "intercept": -3.0}
    core = uc3.Uc3(params(emit_from=s, emit_until=s + SIX_H, models=[model]))
    stream = sorted(msgs + [tick(T0 + k * SIX_H) for k in range(1, 4 * 16)], key=lambda x: x.get("available_at_ms", x.get("slot_ms", 0)))
    out = []
    for m in stream:
        out += core.feed(m)
    first = {r["entity_id"]: r for r in out if r["record_type"] == "label"}
    assert first[DOWN]["label"] == 0
    # a revision published 15 days after the slot raises "down" back to M3.4: that cell's label turns to 1 (version 2), all others stay
    again = core.feed(pub("down", 3, s + 15 * uc3.DAY + 10, s + 2 * uc3.DAY, 34.7, -117.2, 3.4))
    assert [(r["record_type"], r["entity_id"], r["label"], r["label_version"]) for r in again if r["record_type"] == "label"] == [
        ("label", DOWN, 1, 2)]
    ev = [r for r in again if r["record_type"] == "evaluation"]
    assert len(ev) == 1 and ev[0]["label"] == 1 and ev[0]["label_version"] == 2 and ev[0]["decided_ms"] == s + 15 * uc3.DAY + 10
    assert ev[0]["prediction"] == {r["entity_id"]: r for r in out if r["record_type"] == "forecast"}[DOWN]["prediction"]
    # a revision that does not change an outcome emits nothing
    assert core.feed(pub("down", 4, s + 15 * uc3.DAY + 20, s + 2 * uc3.DAY, 34.7, -117.2, 3.5)) == []
    # the same event moving to another cell changes both cells
    moved = core.feed(pub("down", 5, s + 15 * uc3.DAY + 30, s + 2 * uc3.DAY, 35.7, -117.2, 3.5))
    assert sorted((r["entity_id"], r["label"], r["label_version"]) for r in moved if r["record_type"] == "label") == sorted([
        (DOWN, 0, 3), (MOVED, 1, 2)])


# ------------------------------------------------------------------ against an oracle that keeps no state
def synthetic_feed(seed=11, days=130, events=500):
    rng = random.Random(seed)
    rows = []                                                                    # (available_ms, event, version, origin, lat, lon, mag)
    for i in range(events):
        origin = T0 + rng.randrange(0, days * uc3.DAY)
        lat, lon = rng.choice([(35.7, -117.6), (35.2, -118.2), (34.7, -117.2), (36.1, -116.6), (35.45, -117.55)])
        lat += rng.uniform(-0.2, 0.2)
        lon += rng.uniform(-0.2, 0.2)
        if rng.random() < 0.03:
            lat = 40.0                                                           # outside the grid
        mag = round(0.8 + rng.expovariate(1.1), 2)
        avail = origin + rng.randrange(60_000, 12 * uc3.HOUR)
        rows.append((avail, f"ev{i}", 1, origin, lat, lon, mag))
        if rng.random() < 0.6:
            avail2 = min(avail + rng.randrange(uc3.HOUR, 3 * uc3.DAY), origin + 7 * uc3.DAY)
            lat2 = lat + (0.6 if rng.random() < 0.2 else 0.0)                    # sometimes into another cell
            rows.append((avail2, f"ev{i}", 2, origin, lat2, lon, round(max(0.5, mag + rng.uniform(-0.4, 0.4)), 2)))
            if rng.random() < 0.2:
                rows.append((min(avail2 + rng.randrange(uc3.HOUR, 4 * uc3.DAY), origin + 7 * uc3.DAY), f"ev{i}", 3, origin, lat2, lon,
                             round(max(0.5, mag + rng.uniform(-0.4, 0.4)), 2)))
    ticks = [T0 + k * SIX_H for k in range(0, 4 * (days + 20))]
    # a publication never shares a millisecond with a tick (as on the real feed)
    rows = [r if r[0] % SIX_H else (r[0] + 1, *r[1:]) for r in rows]
    messages = [(r[0], 1, pub(r[1], r[2], r[0], r[3], r[4], r[5], r[6])) for r in rows] + [(t, 0, tick(t)) for t in ticks]
    messages.sort(key=lambda x: (x[0], x[1]))
    return rows, [m for _, _, m in messages], ticks


def oracle_features(rows, t, start, min_mag=1.5, pc=0.5, max_mag_min=1.5):
    """Everything from scratch at time t: latest version known at t of every event, then plain counting."""
    latest = {}
    for avail, eid, version, origin, lat, lon, mag in rows:
        if avail <= t and (eid not in latest or version >= latest[eid][0]):
            latest[eid] = (version, origin, lat, lon, mag)
    per = {c: {"o15": [], "o3": [], "all": []} for c, _ in CELLS}
    for version, origin, lat, lon, mag in latest.values():
        c = scorer.cell_id(lat, lon)
        if c is None:
            continue
        per[c]["all"].append((origin, mag))
        if mag < min_mag:
            continue
        per[c]["o15"].append((origin, mag))
        if mag >= 3.0:
            per[c]["o3"].append(origin)
    out = {}
    weeks, days = max((t - start) / uc3.WEEK, 1.0), max((t - start) / uc3.DAY, 1.0)
    for c, fault in CELLS:
        o15, o3 = per[c]["o15"], per[c]["o3"]
        n = lambda w: sum(1 for o, _ in o15 if t - w < o <= t)
        last = max(o3) if o3 else None
        out[c] = ({"n_1d": n(uc3.DAY), "n_7d": n(7 * uc3.DAY), "n_30d": n(30 * uc3.DAY),
                   "n_m3_30d": sum(1 for o in o3 if t - 30 * uc3.DAY < o <= t),
                   "max_mag_7d": max([m for o, m in per[c]["all"] if t - 7 * uc3.DAY < o <= t and m >= max_mag_min], default=0.0),
                   "hours_since_m3": 8760.0 if last is None else min((t - last) / 3_600_000, 8760.0),
                   "rate_ratio_7d": n(7 * uc3.DAY) / ((len(o15) + pc) / weeks) if len(o15) + pc else 0.0, "fault_km": fault},
                  1.0 - 2.718281828459045 ** (-7 * ((len(o3) + pc) / days)))
    return out


def test_features_and_baseline_equal_the_stateless_oracle_over_130_days_with_folding():
    rows, messages, ticks = synthetic_feed()
    assert sum(1 for r in rows if r[1] and r[2] > 1) > 100 and any(scorer.cell_id(r[4], r[5]) is None for r in rows)
    core, out = run(messages, params(emit_from=T0 + 5 * uc3.DAY))
    by = {}
    for r in out:
        if r["record_type"] == "profile":
            by.setdefault(r["event_ms"], {})[r["entity_id"]] = r
    assert len(by) == len(ticks) - 4 * 5
    for t in ticks[4 * 5::7] + [ticks[-1]]:
        want = oracle_features(rows, t, T0)
        for c, _ in CELLS:
            feats, base = want[c]
            got = by[t][c]
            for k, v in feats.items():
                assert got["features"][k] == pytest.approx(v, rel=1e-9, abs=1e-9), (t, c, k)
            assert got["baseline"] == pytest.approx(base, rel=1e-9)
    assert len(core.recent) < len(rows) * 0.6                  # folding kept the map small: only the last 30 days stay


def test_labels_equal_the_course_scorers_rule_on_the_final_catalog(tmp_path):
    rows, messages, ticks = synthetic_feed(seed=5, events=600)
    with open(tmp_path / "catalog_feed.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["available_at", "event_id", "version", "origin_time", "lat", "lon", "depth_km", "magnitude", "mag_type", "is_slot_tick"])
        iso = lambda ms: scorer.datetime.fromtimestamp(ms / 1000, tz=scorer.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
        for avail, eid, version, origin, lat, lon, mag in sorted(rows):
            w.writerow([iso(avail), eid, version, iso(origin), lat, lon, 8.0, mag, "l", "false"])
    catalog = scorer.final_catalog(str(tmp_path))
    by_cell = scorer.labels(catalog, None)
    core, out = run(messages, params(emit_from=T0 + 3 * uc3.DAY, emit_until=T0 + 100 * uc3.DAY))
    got = {(r["event_ms"], r["entity_id"]): r["label"] for r in out if r["record_type"] == "label"}
    assert len(got) == (4 * 97) * 140 and any(got.values())
    for (s, c), y in got.items():
        assert y == (1 if any(s < o <= s + 7 * uc3.DAY for o in by_cell.get(c, [])) else 0), (s, c)
    assert not core.late_ignored


def test_dump_and_load_in_the_middle_change_nothing():
    rows, messages, ticks = synthetic_feed(seed=2, days=90, events=300)
    p = params(emit_from=T0 + 2 * uc3.DAY, models=[{"model_name": "forecast_m3_7d", "model_version": "t1", "type": "logistic",
                                                      "feature_version": "f1", "features": ["n_7d", "n_30d"],
                                                      "coefficients": [0.2, 0.05], "intercept": -3.0, "transforms": ["log1p", "log1p"]}])
    _, whole = run(messages, p)
    half = len(messages) // 2
    core, first = run(messages[:half], p)
    restored = uc3.Uc3.load(core.dump(), p)
    _, second = run(messages[half:], core=restored)
    assert first + second == whole
    again = uc3.Uc3.load(restored.dump(), p)
    assert again.dump() == restored.dump()


def test_a_publication_older_than_the_horizon_is_ignored_and_counted():
    core = uc3.Uc3(params())
    core.feed(tick(T0))
    core.feed(tick(T0 + 60 * uc3.DAY))
    assert core.feed(pub("old", 1, T0 + 60 * uc3.DAY + 1, T0 + 10 * uc3.DAY, 35.7, -117.6, 4.0)) == []
    assert core.late_ignored == 1 and "old" not in core.recent


# ------------------------------------------------------------------ the config and the course-literal values
RAW = json.load(open(os.path.join(ROOT, "conf", "uc3.v1.json")))
RAW["uc3"]["regions_geojson"] = os.path.join(ASSETS, "data", "regions.geojson")


def test_config_windows_and_values():
    p = uc3.Params.from_config(RAW, "live14", cells=CELLS)
    assert (p.emit_from_ms, p.warmup_until_ms, p.emit_until_ms) == (1_559_606_400_000, 1_562_198_400_000, 1_563_408_000_000)
    assert (p.count_min_magnitude, p.max_mag_min_magnitude, p.pseudo_count, p.feature_version) == (1.5, 0.0, 0.0, "f1")
    assert p.store_min_magnitude == 0.0 and len(p.cells) == 140
    assert uc3.Params.from_config(RAW, "fixture", cells=CELLS).emit_until_ms == END
    assert uc3.Params.from_config(RAW, "backtest", cells=CELLS).emit_from_ms == 1_514_764_800_000      # 2018-01-01
    loaded = uc3.Params.from_config(RAW, "probe")                      # the cells come from the path in the file
    assert loaded.cells == CELLS


def test_config_with_the_5a_values_gives_the_5a_features_on_the_oracle_slots():
    rows, messages, ticks = synthetic_feed(seed=4, days=100, events=400)
    p = uc3.Params.from_config(RAW, "fixture", cells=CELLS, overrides=FIVE_A)
    p = uc3.Params(**{**p.__dict__, "emit_from_ms": T0 + 5 * uc3.DAY, "warmup_until_ms": 0, "emit_until_ms": END})
    assert (p.count_min_magnitude, p.max_mag_min_magnitude, p.pseudo_count) == (1.5, 1.5, 0.5)
    _, out = run(messages, p)
    by = {}
    for r in out:
        if r["record_type"] == "profile":
            by.setdefault(r["event_ms"], {})[r["entity_id"]] = r
    for t in ticks[20::11]:
        want = oracle_features(rows, t, T0)                              # the 5a oracle: M >= 1.5 everywhere, pseudo count 0.5
        for c, _ in CELLS:
            for k, v in want[c][0].items():
                assert by[t][c]["features"][k] == pytest.approx(v, rel=1e-9, abs=1e-9), (t, c, k)
            assert by[t][c]["baseline"] == pytest.approx(want[c][1], rel=1e-9)


def test_course_literal_values_equal_the_oracle_and_differ_from_5a_where_they_should():
    rows, messages, ticks = synthetic_feed(seed=9, days=100, events=500)
    _, literal = run(messages, params(emit_from=T0 + 5 * uc3.DAY, literal=True))
    _, five_a = run(messages, params(emit_from=T0 + 5 * uc3.DAY))
    lit = {(r["event_ms"], r["entity_id"]): r for r in literal if r["record_type"] == "profile"}
    old = {(r["event_ms"], r["entity_id"]): r for r in five_a if r["record_type"] == "profile"}
    differs_max = zeros = 0
    for t in ticks[20::9]:
        want = oracle_features(rows, t, T0, pc=0.0, max_mag_min=0.0)
        for c, _ in CELLS:
            for k, v in want[c][0].items():
                assert lit[(t, c)]["features"][k] == pytest.approx(v, rel=1e-9, abs=1e-9), (t, c, k)
            assert lit[(t, c)]["baseline"] == pytest.approx(want[c][1], rel=1e-12, abs=1e-15)
            differs_max += lit[(t, c)]["features"]["max_mag_7d"] != old[(t, c)]["features"]["max_mag_7d"]
            zeros += lit[(t, c)]["baseline"] == 0.0 and lit[(t, c)]["features"]["rate_ratio_7d"] == 0.0
            for k in ("n_1d", "n_7d", "n_30d", "n_m3_30d", "hours_since_m3"):
                assert lit[(t, c)]["features"][k] == old[(t, c)]["features"][k]      # counts do not depend on either parameter
    assert differs_max > 0 and zeros > 0


def test_sub_threshold_events_feed_only_max_mag_and_leave_the_map_after_8_days():
    t = T0 + 20 * uc3.DAY
    msgs = [tick(T0), pub("tiny", 1, t - 3 * uc3.DAY, t - 3 * uc3.DAY, 35.7, -117.6, 1.1), pub("old", 1, t - 9 * uc3.DAY, t - 9 * uc3.DAY,
            35.7, -117.6, 1.2), tick(t)]
    core, out = run(msgs, params(emit_from=t, literal=True))
    f = profiles(out)[(t, "35.5_-118.0")]
    assert f["max_mag_7d"] == 1.1 and f["n_30d"] == 0 and f["n_7d"] == 0 and f["rate_ratio_7d"] == 0.0     # 1.2 is older than 7 days
    assert set(core.recent) == {"tiny"}                                    # "old" (below 1.5, older than 8 days) was dropped
    assert profiles(run(msgs, params(emit_from=t))[1])[(t, "35.5_-118.0")]["max_mag_7d"] == 0.0     # the 5a reading
