"""Phase 6e: the lead-time formula of the latency windows reproduces the course scorer's (scorer.uc4), and the alert time, the blind zone and the
analytic L = 5 s shift behave as described. The scorer is read from the course package and never changed: its table loader is replaced inside
the test, so no export is needed."""
import os
import sys

import pytest

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "src", "replay"))
sys.path.insert(0, os.path.join(ROOT, "scripts"))
sys.path.insert(0, os.path.join(ROOT, "course-assets-v1", "scorer"))
import check_p6e  # noqa: E402
import scorer  # noqa: E402

DATA = os.path.join(ROOT, "course-assets-v1", "data")
CITIES = scorer.read_csv(os.path.join(DATA, "cities.csv"))
OFFSET = 1_797_000_000_000
ORIGIN = 1_562_381_000_000


def event(eid, mag, lat, lon, depth=8.0, origin=ORIGIN):
    return {"event_id": eid, "version": 1, "available_ms": origin + 120_000, "origin_ms": origin, "lat": lat, "lon": lon, "depth_km": depth, "magnitude": mag}


def row(cid, emitted_event_ms, alerted, mag_pred=6.5, first=ORIGIN + 5_000):
    emitted = emitted_event_ms + OFFSET
    return {"entity_id": cid, "model_name": "eew_magnitude", "model_version": "v1", "prediction": mag_pred, "alerted": alerted, "event_ms": first,
            "third_chunk_arrival_wall_ms": emitted - 6_000, "ready_wall_ms": emitted - 4_000, "emitted_wall_ms": emitted}


@pytest.fixture
def uc4(monkeypatch):
    def run(preds, runs, catalog, matches, cands=None):
        tables = {"predictions_avro": preds, "experiment_runs": runs}
        monkeypatch.setattr(scorer, "load", lambda export, table, run_id=None: tables[table])
        t0, t1 = ORIGIN - 3_600_000, ORIGIN + 3_600_000
        return scorer.uc4("unused", DATA, "r", t0, t1, catalog, cands or {}, matches)["v1"]
    return run


def test_lead_time_of_the_scorer_equals_the_function_of_the_check(uc4):
    big = event("E71", 7.1, 35.77, -117.6)
    catalog = {"E71": big}
    pred = row("c1", ORIGIN + 14_000, True)
    runs = [{"replay_offset_ms": OFFSET, "replay_speed": "1"}]
    got = uc4([pred], runs, catalog, {"c1": "E71"})["lead_time_s"]
    ours = check_p6e.lead_times(pred["emitted_wall_ms"], OFFSET, big, CITIES)
    assert got == {"M7.1 E71": ours}
    assert set(ours) == {c["city"] for c in CITIES}


def test_a_city_at_the_epicentre_gets_the_s_wave_after_depth_over_3_5_km_per_s():
    ev = event("E", 6.4, 35.6225, -117.6709, depth=7.0)      # exactly at the first city of the course list
    lead = check_p6e.lead_times(ORIGIN + 5_000 + OFFSET, OFFSET, ev, CITIES)
    assert lead["Ridgecrest"] == pytest.approx(-3.0)         # S at origin + 7 / 3.5 = 2 s, alert at origin + 5 s
    farther = [v for c, v in lead.items() if c != "Ridgecrest"]
    assert all(v > lead["Ridgecrest"] for v in farther)       # every other city is hit later, so its lead time is larger


def test_blind_zone_cities_are_the_ones_with_a_negative_or_zero_lead_time():
    ev = event("E", 6.4, 35.6225, -117.6709, depth=7.0)
    lead = check_p6e.lead_times(ORIGIN + 20_000 + OFFSET, OFFSET, ev, CITIES)
    blind = sorted(c for c, v in lead.items() if v <= 0)
    assert "Ridgecrest" in blind and blind                       # 20 s after the origin the S wave has reached the nearest city
    # a later alert can only add cities
    later = check_p6e.lead_times(ORIGIN + 40_000 + OFFSET, OFFSET, ev, CITIES)
    assert set(blind) <= {c for c, v in later.items() if v <= 0}


def test_the_alert_time_enters_one_to_one_and_a_five_second_lateness_costs_four_seconds():
    ev = event("E", 6.4, 35.6225, -117.6709)
    a = check_p6e.lead_times(ORIGIN + 10_000 + OFFSET, OFFSET, ev, CITIES)
    b = check_p6e.lead_times(ORIGIN + 14_000 + OFFSET, OFFSET, ev, CITIES)   # the L = 5 s alert, 4 s later than the L = 1 s alert
    assert all(round(a[c] - b[c], 2) == 4.0 for c in a)


def test_the_scorer_gives_no_lead_time_without_an_alert_below_m6_or_at_another_replay_speed(uc4):
    big, mid = event("E71", 7.1, 35.77, -117.6), event("E55", 5.5, 35.7, -117.5)
    catalog = {"E71": big, "E55": mid}
    runs = [{"replay_offset_ms": OFFSET, "replay_speed": "1"}]
    silent = uc4([row("c1", ORIGIN + 14_000, False, mag_pred=3.9)], runs, catalog, {"c1": "E71"})
    assert silent["lead_time_s"] == {} and silent["hits"] == 0 and silent["misses"] == 2      # no alert: no number; both catalog events are misses
    below = uc4([row("c2", ORIGIN + 14_000, True, mag_pred=5.0)], runs, catalog, {"c2": "E55"})
    assert below["lead_time_s"] == {} and below["hits"] == 1 and below["misses"] == 1                                    # alerted M5.5: a hit, no lead time (M >= 6 only)
    fast = uc4([row("c1", ORIGIN + 14_000, True)], [{"replay_offset_ms": OFFSET, "replay_speed": "max"}], catalog, {"c1": "E71"})
    assert "lead_time_s" not in fast


def test_summary_uses_the_scorer_percentiles():
    xs = [1.0, 2.0, 3.0, 4.0, 10.0]
    s = check_p6e.summary(xs)
    assert s == {"n": 5, "median": 3.0, "p95": scorer.pct(xs, 0.95), "min": 1.0, "max": 10.0}
    assert check_p6e.summary([]) == {"n": 0}
