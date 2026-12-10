"""UC2 core: association, catalog matching, candidate lifecycle, the course catalog fixtures and determinism.

  python -B -m pytest -q -p no:cacheprovider tests
"""
import itertools
import json
import os
import random
import shutil
import subprocess
import sys

import pytest

from conftest import ROOT
from seismic import config as cfgmod
from seismic import uc2

ASSETS = os.path.join(ROOT, "course-assets-v1")
sys.path.insert(0, os.path.join(ASSETS, "scorer"))
import scorer  # noqa: E402  (read-only course scorer, used as the matching oracle)

RULES = cfgmod.load(os.path.join(ROOT, "conf", "rules.v1.json")).raw
PARAMS = uc2.Params.from_rules(RULES)
DEV = uc2.load_stations(os.path.join(ASSETS, "data", "stations.csv"))

T0 = 1_562_400_000_000
H = 3_600_000
LAT, LON = 35.7, -117.5
KM = 111.19492664455873  # one degree of latitude on the 6371 km sphere of the helpers
STATIONS = {f"S{i}": (LAT, LON) for i in range(1, 6)}
STATIONS.update({f"B{i}": (LAT + 140 / KM, LON) for i in range(1, 5)})  # 140 km north of S
STATIONS.update({"NEAR": (LAT + 149 / KM, LON), "FAR": (LAT + 151 / KM, LON)})


# ------------------------------------------------------------------ messages
def trig(seed, t, kind="TRIGGER_ON"):
    return {"type": "trigger", "seed_id": seed, "kind": kind, "trigger_event_ms": t}


def progress(clock, partition=0):
    return {"type": "progress", "partition": partition, "clock_ms": clock, "lateness_ms": 1000}


def until(t, partition=0):
    """A progress record that puts the frontier at t (clock - lateness 1 s - one chunk of 2 s)."""
    return progress(t + 3000, partition)


def pub(eid, version, available, origin, lat=LAT, lon=LON):
    return {"type": "publication", "event_id": eid, "version": version, "available_at_ms": available,
            "origin_ms": origin, "lat": lat, "lon": lon}


def hb(t):
    return {"type": "heartbeat", "event_ms": t}


EOS = {"type": "end_of_input"}


def group(t0, seeds=("S1", "S2", "S3", "S4")):
    return [trig(s, t0 + i * 100) for i, s in enumerate(seeds)]


def run(messages, partitions=1, stations=STATIONS, reload_at=()):
    u = uc2.Uc2(PARAMS, stations, partitions)
    out = []
    for i, m in enumerate(messages):
        if i in reload_at:
            u = uc2.Uc2.load(u.dump(), PARAMS, stations, partitions)
        out += u.feed(m)
    return out


def rows(out, cid=None):
    return [r for r in out if r["record_type"] == uc2.CANDIDATE and cid in (None, r["candidate_id"])]


def states(out, cid=None):
    return [r["state"] for r in rows(out, cid)]


def by_candidate(out):
    result = {}
    for r in rows(out):
        result.setdefault(r["candidate_id"], []).append(r)
    return result


def matched(out):
    """candidate_id -> event of its latest row."""
    return {c: rs[-1]["catalog_event_id"] for c, rs in by_candidate(out).items() if rs[-1]["catalog_event_id"]}


# ------------------------------------------------------------------ association
def test_preliminary_confirmed_and_window_close():
    out = run([trig(f"S{i}", T0 + (i - 1) * 1000) for i in range(1, 6)] + [until(T0 + 15_000)])
    assert states(out) == ["PRELIMINARY", "CONFIRMED", "PENDING_VALIDATION"]
    assert [r["state_event_ms"] for r in out] == [T0 + 2000, T0 + 3000, T0 + 15_000]
    assert [len(r["stations"]) for r in out] == [3, 4, 5]
    assert out[-1]["stations"] == ["S1", "S2", "S3", "S4", "S5"]
    assert {r["candidate_id"] for r in out} == {uc2.candidate_id(T0, "S1")}
    assert {r["first_trigger_event_ms"] for r in out} == {T0}
    assert all(r["catalog_event_id"] is None and r["catalog_version"] is None for r in out)


def test_three_stations_are_discarded_and_two_write_nothing():
    assert states(run(group(T0, ("S1", "S2", "S3")) + [until(T0 + 15_000)])) == ["PRELIMINARY", "DISCARDED"]
    assert run(group(T0, ("S1", "S2")) + [until(T0 + H)]) == []


@pytest.mark.parametrize("late_by, last", [(15_000, "PENDING_VALIDATION"), (15_001, "DISCARDED")])
def test_window_edge(late_by, last):
    out = run(group(T0, ("S1", "S2", "S3")) + [trig("S4", T0 + late_by), until(T0 + H)])
    assert states(out)[-1] == last


def test_radius_is_measured_from_the_first_station():
    assert run([trig("S1", T0), trig("S2", T0 + 1), trig("FAR", T0 + 2), until(T0 + H)]) == []
    assert states(run([trig("S1", T0), trig("S2", T0 + 1), trig("NEAR", T0 + 2), until(T0 + H)]))[0] == "PRELIMINARY"


def test_a_lone_noise_trigger_does_not_swallow_the_group_after_it():
    out = run([trig("S1", T0), trig("S2", T0 + 14_000), trig("S3", T0 + 16_000), trig("S4", T0 + 17_000),
               until(T0 + H)])
    assert states(out) == ["PRELIMINARY", "DISCARDED"]
    assert out[0]["first_trigger_event_ms"] == T0 + 14_000 and out[0]["stations"] == ["S2", "S3", "S4"]


def test_member_retrigger_is_absorbed_and_the_next_window_starts_fresh():
    out = run(group(T0, ("S1", "S2", "S3")) + [trig("S1", T0 + 5000), trig("S4", T0 + 6000)]
              + group(T0 + 20_000) + [until(T0 + H)])
    first, second = by_candidate(out).values()
    assert first[-1]["stations"] == ["S1", "S2", "S3", "S4"]
    assert second[-1]["first_trigger_event_ms"] == T0 + 20_000


def test_two_far_apart_clusters_are_open_at_the_same_time():
    stations = {f"A{i}": (LAT, -118.5) for i in range(1, 5)} | {f"C{i}": (LAT, -116.5) for i in range(1, 5)}
    msgs = [trig(f"{side}{i}", T0 + i) for i in range(1, 5) for side in "AC"]
    out = run(msgs + [until(T0 + H)], stations=stations)
    assert sorted(r["stations"] for r in rows(out) if r["state"] == "PENDING_VALIDATION") == [
        ["A1", "A2", "A3", "A4"], ["C1", "C2", "C3", "C4"]]


def test_off_repeated_and_late_triggers():
    base = group(T0)
    out = run(base + base + [trig("S1", T0 + 1, "TRIGGER_OFF"), until(T0 + H)])
    assert out == run(base + [until(T0 + H)])
    late = run(base + [until(T0 + H), trig("S5", T0 + 200), trig("S5", T0 + 200), trig("S1", T0)])
    assert [r for r in late if r["record_type"] == uc2.LATE_TRIGGER] == [
        {"record_type": "late_trigger", "seed_id": "S5", "trigger_event_ms": T0 + 200, "frontier_ms": T0 + H}]
    assert states(late) == states(run(base + [until(T0 + H)]))


def test_frontier_needs_every_partition_and_takes_the_slowest():
    msgs = group(T0)
    assert run(msgs + [until(T0 + H, 0)], partitions=2) == []
    assert run(msgs + [until(T0 + H, 0), until(T0 - 1, 1)], partitions=2) == []
    out = run(msgs + [until(T0 + H, 0), until(T0 + 300, 1)], partitions=2)
    assert states(out) == ["PRELIMINARY", "CONFIRMED"]


def test_a_trigger_waits_until_the_clock_is_lateness_and_a_chunk_past_it():
    assert run(group(T0) + [progress(T0 + 2999)]) == []
    assert states(run(group(T0) + [progress(T0 + 3300)])) == ["PRELIMINARY", "CONFIRMED"]


def test_end_of_input_closes_open_windows():
    assert states(run(group(T0) + [EOS])) == ["PRELIMINARY", "CONFIRMED", "PENDING_VALIDATION"]


# ------------------------------------------------------------------ matching
def decided(catalog, triggers=None, stations=STATIONS):
    """The catalog first (read ahead), then the triggers, then the end of both."""
    end = max([hb(T0 + H)] + [hb(m["available_at_ms"] + 60_000) for m in catalog], key=lambda m: m["event_ms"])
    return run(catalog + [end] + (group(T0) if triggers is None else triggers) + [EOS], stations=stations)


@pytest.mark.parametrize("offset, pairs", [(0, True), (-30_000, True), (-30_001, False), (1, False)])
def test_match_window(offset, pairs):
    out = decided([pub("e", 1, T0 + 600_000, T0 + offset)])
    assert bool(matched(out)) is pairs


@pytest.mark.parametrize("km, pairs", [(149, True), (151, False)])
def test_match_radius_from_the_first_station(km, pairs):
    out = decided([pub("e", 1, T0 + 600_000, T0 - 1000, lat=LAT - km / KM)], stations={**STATIONS})
    assert bool(matched(out)) is pairs


def test_equal_scores_take_the_lower_event_id_then_the_lower_candidate_id():
    out = decided([pub("101", 1, T0 + 600_000, T0 - 1000), pub("100", 1, T0 + 600_000, T0 - 1000)])
    assert list(matched(out).values()) == ["100"]
    stations = {f"A{i}": (LAT, -118.5) for i in range(1, 5)} | {f"C{i}": (LAT, -116.5) for i in range(1, 5)}
    both = [trig(f"{side}{i}", T0 + i) for i in range(1, 5) for side in "AC"]
    out = decided([pub("e", 1, T0 + 600_000, T0 - 1000)], both, stations)
    assert matched(out) == {min(uc2.candidate_id(T0 + 1, "A1"), uc2.candidate_id(T0 + 1, "C1")): "e"}


def test_a_new_version_revises_and_old_or_repeated_versions_do_nothing():
    v1, v2 = pub("e", 1, T0 + 600_000, T0 - 1000), pub("e", 2, T0 + 2 * H, T0 - 1000, lat=LAT + 0.1)
    out = decided([v1, v2, dict(v2, available_at_ms=T0 + 3 * H), dict(v1, available_at_ms=T0 + 4 * H)])
    got = [(r["state"], r["catalog_version"], r["state_event_ms"]) for r in rows(out)][2:]
    assert got == [("PENDING_VALIDATION", None, T0 + 15_000), ("MATCHED", 1, T0 + 600_000), ("REVISED", 2, T0 + 2 * H)]


def test_a_revision_moves_the_match_and_retracts_the_replaced_one():
    first, second = group(T0), group(T0 + 20_000, ("B1", "B2", "B3", "B4"))
    origin = T0 - 1000
    out = decided([pub("e", 1, T0 + 600_000, origin), pub("e", 2, T0 + 2 * H, origin, lat=LAT + 140 / KM)],
                  first + second)
    a, b = uc2.candidate_id(T0, "S1"), uc2.candidate_id(T0 + 20_000, "B1")
    assert [(r["state"], r["catalog_event_id"]) for r in rows(out, a)][2:] == [
        ("PENDING_VALIDATION", None), ("MATCHED", "e"), ("PENDING_VALIDATION", None)]
    assert [(r["state"], r["catalog_version"]) for r in rows(out, b)][2:] == [
        ("PENDING_VALIDATION", None), ("MATCHED", 2)]


def test_a_better_event_replaces_the_match_as_revised():
    out = decided([pub("far", 1, T0 + 600_000, T0 - 20_000), pub("close", 1, T0 + 2 * H, T0 - 1000)])
    assert [(r["state"], r["catalog_event_id"]) for r in rows(out)][3:] == [("MATCHED", "far"), ("REVISED", "close")]


def test_unmatched_after_24_hours_and_a_late_entry_matches():
    msgs = group(T0) + [EOS, hb(T0 + 24 * H)]
    assert states(run(msgs))[-1] == "PENDING_VALIDATION"  # not before the clock has passed the deadline
    out = run(msgs + [hb(T0 + 24 * H + 60_000), pub("e", 1, T0 + 30 * H, T0 - 1000), hb(T0 + 31 * H)])
    assert [(r["state"], r["state_event_ms"]) for r in rows(out)][2:] == [
        ("PENDING_VALIDATION", T0 + 15_000), ("UNMATCHED", T0 + 24 * H), ("MATCHED", T0 + 30 * H)]


def test_a_publication_at_the_deadline_still_counts():
    out = run(group(T0) + [EOS, pub("e", 1, T0 + 24 * H, T0 - 1000), hb(T0 + 25 * H)])
    assert states(out)[-2:] == ["PENDING_VALIDATION", "MATCHED"]
    assert "UNMATCHED" not in states(out)


def test_a_version_is_not_used_before_it_is_available_even_when_read_ahead():
    ahead = [pub("e", 1, T0 + 600_000, T0 - 1000), hb(T0 + H)] + group(T0)
    assert states(run(ahead + [until(T0 + 600_000)]))[-1] == "PENDING_VALIDATION"
    out = run(ahead + [until(T0 + 600_001)])
    assert (out[-1]["state"], out[-1]["state_event_ms"]) == ("MATCHED", T0 + 600_000)


def test_a_version_published_before_the_window_closed_matches_at_the_close():
    out = decided([pub("e", 1, T0 + 2000, T0 - 1000)])
    assert [(r["state"], r["state_event_ms"]) for r in rows(out)][2:] == [
        ("PENDING_VALIDATION", T0 + 15_000), ("MATCHED", T0 + 15_000)]


def random_catalog(rng, times, spread_km=220):
    """Publications (ordered by available_at) around the given candidate times, with revisions that move events."""
    pubs = []
    for n, t in enumerate(times):
        for k in range(rng.choice((0, 1, 1, 2, 3))):
            eid, origin = f"{n:03d}{k}", t - rng.randrange(0, 45_000)
            available = origin + rng.choice((rng.randrange(60_000, 1_200_000), rng.randrange(25 * H, 30 * H)))
            for version in range(1, rng.choice((2, 2, 3, 4))):
                lat = LAT + rng.uniform(-spread_km, spread_km) / KM
                pubs.append(pub(eid, version, available, origin, lat=lat))
                available += rng.randrange(60_000, 2 * H)
    return sorted(pubs, key=lambda m: (m["available_at_ms"], m["event_id"], m["version"]))


@pytest.mark.parametrize("seed", range(100))
def test_matches_equal_the_scorer_matching_over_the_final_catalog(seed):
    rng = random.Random(seed)
    times = list(itertools.accumulate((rng.randrange(15_500, 40_000) for _ in range(12)), initial=T0))[1:]
    catalog = random_catalog(rng, times, spread_km=170)
    out = decided(catalog, [m for t in times for m in group(t)])
    final = {m["event_id"]: m for m in catalog}  # ordered by available_at, so the last version wins
    cands = {c: {"candidate_id": c, "state": rs[-1]["state"], "stations": rs[-1]["stations"],
                 "first_trigger_event_ms": rs[-1]["first_trigger_event_ms"]} for c, rs in by_candidate(out).items()}
    assert len(cands) == len(times)
    assert matched(out) == scorer.official_matches(cands, final, STATIONS)


# ------------------------------------------------------------------ course catalog fixtures, through the course producer
def produced(tmp_path, name):
    shutil.copyfile(os.path.join(ASSETS, "fixtures", name), tmp_path / "catalog_feed.csv")
    subprocess.run([sys.executable, "-B", os.path.join(ASSETS, "producers", "catalog_producer.py"),
                    "--assets", str(tmp_path), "--start", "2019-07-08T00:00:00Z", "--end", "2019-07-10T00:00:00Z",
                    "--out", str(tmp_path / "feed.jsonl"), "--log", str(tmp_path / "log.jsonl")],
                   check=True, capture_output=True, env=dict(os.environ, PYTHONDONTWRITEBYTECODE="1"))
    with open(tmp_path / "feed.jsonl", encoding="utf-8") as f:
        return [json.loads(line) for line in f]


@pytest.mark.parametrize("name, expected", [
    ("revision_m29_to_m31.csv", [("MATCHED", 1, "10:05"), ("REVISED", 2, "16:00")]),
    ("revision_moves_cell.csv", [("MATCHED", 1, "10:05"), ("REVISED", 2, "16:00")]),
    ("duplicate_publication.csv", [("MATCHED", 1, "10:05")]),
])
def test_course_catalog_fixtures(tmp_path, name, expected):
    """The course's expected values for these files are UC3 cell counts (Phase 5); here they are UC2 input."""
    origin = scorer.ms("2019-07-08T10:00:00Z")
    seeds = ["CI.CLC..HHZ", "CI.TOW2..HHZ", "CI.SRT..HHZ", "CI.SLA..HHZ"]
    # the fixture whose event moves across a UC3 cell border is near 35.5 N, still within 150 km of these stations
    out = run(produced(tmp_path, name) + group(origin + 3000, seeds) + [EOS], stations=DEV)
    got = [(r["state"], r["catalog_version"], scorer.datetime.fromtimestamp(
        r["state_event_ms"] / 1000, tz=scorer.timezone.utc).strftime("%H:%M")) for r in rows(out)][3:]
    assert got == expected


# ------------------------------------------------------------------ determinism
def scenario(seed, partitions=3):
    """A trigger topic and a catalog topic as UC1 and the catalog producer would fill them."""
    rng = random.Random(seed)
    seeds = ["S1", "S2", "S3", "S4", "S5"]
    triggers, times, t = [], [], T0
    for _ in range(14):
        t += rng.randrange(5_000, 60_000)
        times.append(t)
        for s in rng.sample(seeds, rng.randrange(1, 6)):
            triggers.append((t + rng.randrange(0, 18_000), s))
    triggers.sort()
    topic, sent, clock = [], set(), T0
    while clock < t + 60_000:
        clock += 10_000
        for p in rng.sample(range(partitions), partitions):
            for key in triggers:
                if key not in sent and seeds.index(key[1]) % partitions == p and key[0] <= clock - 3000:
                    sent.add(key)
                    topic.append(trig(key[1], key[0]))
            topic.append(progress(clock, p))
    topic.append(EOS)
    catalog = random_catalog(rng, times)
    beats = [hb(T0 + i * H) for i in range(40)]
    catalog = sorted(catalog + beats, key=lambda m: m.get("available_at_ms", m.get("event_ms")))
    return topic, catalog, partitions


def interleaved(rng, a, b):
    i = j = 0
    while i < len(a) or j < len(b):
        if j >= len(b) or (i < len(a) and rng.random() < 0.5):
            step = rng.randrange(1, 20)
            yield from a[i:i + step]
            i += step
        else:
            step = rng.randrange(1, 20)
            yield from b[j:j + step]
            j += step


def test_200_interleavings_with_state_reloads_give_the_same_rows():
    scenarios = []
    for seed in range(4):
        topic, catalog, partitions = scenario(seed)
        base = by_candidate(run(topic + catalog, partitions))
        assert base and any(r["catalog_event_id"] for rs in base.values() for r in rs)
        scenarios.append((topic, catalog, partitions, base))
    for trial in range(200):
        rng = random.Random(1000 + trial)
        topic, catalog, partitions, base = scenarios[trial % len(scenarios)]
        msgs = list(interleaved(rng, topic, catalog))
        out = run(msgs, partitions, reload_at=set(rng.sample(range(len(msgs)), 8)))
        assert by_candidate(out) == base, f"trial {trial}"
        assert not [r for r in out if r["record_type"] == uc2.LATE_TRIGGER]
