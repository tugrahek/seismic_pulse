"""UC4 P-wave features at the trigger (seismic.uc4.FeatureTracker inside the UC1 core): against the course vector, against
dsp.pd_tauc on the unchunked trace for random chunk cuts, the 199+1 chunking and the course ordering fixtures, gaps, wall clock
fields, state round trips and the switch on and off.

  python -B -m pytest -q -p no:cacheprovider tests/test_uc4_features.py
"""
import json
import math
import os
import random

import pytest

from conftest import ROOT
from seismohelpers import dsp
from seismic import config as cfgmod
from seismic import uc1, uc4

ASSETS = os.path.join(ROOT, "course-assets-v1")
RULES = cfgmod.load(os.path.join(ROOT, "conf", "rules.v1.json")).raw
SENS = uc1.load_sensitivities(os.path.join(ASSETS, "data", "stations.csv"))
CLC = "CI.CLC..HHZ"
FP = uc4.FeatureParams()
CASES = ("in_order", "reversed", "duplicated", "jittered_5s", "gapped_6s")


def params(lateness_ms=1000):
    return uc1.Params.from_rules(RULES, lateness_ms)


def fixture(case):
    with open(os.path.join(ASSETS, "fixtures", f"ordering_{case}.jsonl"), encoding="utf-8") as f:
        records = [json.loads(line) for line in f]
    end = max(r["start_event_ms"] + len(r["samples"]) * 10 for r in records if "samples" in r)
    return records + [{"type": "heartbeat", "event_ms": end + 10_000}]


def feed(part, records, wall=None, reload_at=()):
    """Records one by one; before the records whose index is in reload_at the state goes through dump/load."""
    out = []
    for i, r in enumerate(records):
        if i in reload_at:
            part = uc1.Uc1Partition.load(part.dump(), part.params, SENS, FP if part.features is not None else None)
        if r.get("type") == "heartbeat":
            out += part.heartbeat(r["event_ms"])
        else:
            out += part.chunk(r["seed_id"], r["start_event_ms"], r["samples"], r["sampling_rate"],
                              wall_ms=None if wall is None else wall(i, r))
    return out, part


def of(out, kind):
    return [r for r in out if r["record_type"] == kind]


def window(samples, first_ms, t, seed_id=CLC):
    """pd_tauc of the 300 samples that start at time t of a contiguous signal, or None when it does not fit."""
    i, rest = divmod(t - first_ms, 10)
    assert rest == 0
    if i + 300 > len(samples):
        return None
    return dsp.pd_tauc(dsp.counts_to_velocity(samples[i:i + 300], SENS[seed_id]))


def chunks_of(samples, first_ms, sizes, seed_id=CLC):
    out, i, t = [], 0, first_ms
    for n in sizes:
        out.append({"seed_id": seed_id, "start_event_ms": t, "sampling_rate": 100.0, "samples": samples[i:i + n]})
        i, t = i + n, t + n * 10
    return out


def random_sizes(n, rng, top=450):
    sizes, left = [], n
    while left:
        k = min(left, rng.choice((1, 2, 5, 37, 99, 100, 199, 200, rng.randint(1, top))))
        sizes.append(k)
        left -= k
    return sizes


def with_flush(chunks):
    end = max(c["start_event_ms"] + len(c["samples"]) * 10 for c in chunks)
    return chunks + [{"type": "heartbeat", "event_ms": end + 10_000}]


def synthetic(seed=7, n=18_000, bursts=(6000, 9500, 13000, 17_850)):
    """Noise with sharp, decaying 5 Hz bursts; the last burst starts 1.5 s before the end, so its window cannot complete."""
    rng = random.Random(seed)
    x = [rng.gauss(0, 150.0) for _ in range(n)]
    for b in bursts:
        for k in range(min(500, n - b)):
            x[b + k] += 30_000.0 * math.exp(-k / 150.0) * math.sin(2 * math.pi * 5.0 * k / 100.0)
    return [int(round(v)) for v in x], 1_562_371_200_008


SIGNAL, FIRST = synthetic()


def fixture_signal():
    """The in-order fixture as one contiguous signal (first sample time, samples)."""
    chunks = sorted((r for r in fixture("in_order") if "samples" in r), key=lambda r: r["start_event_ms"])
    first, samples = chunks[0]["start_event_ms"], []
    for c in chunks:
        assert c["start_event_ms"] == first + len(samples) * 10
        samples += c["samples"]
    return first, samples


def check_against_trace(out, samples, first_ms):
    """Every TRIGGER_ON has one feature record; a valid one equals dsp.pd_tauc on the unchunked trace, none is a number
    when its window does not fit in the data. Returns the number of valid records."""
    ons = [r["trigger_event_ms"] for r in of(out, uc1.TRIGGER) if r["kind"] == "TRIGGER_ON"]
    feats = {r["trigger_event_ms"]: r for r in of(out, uc4.FEATURES)}
    assert len(feats) == len(of(out, uc4.FEATURES)), "a trigger got two records"
    valid = 0
    for t in ons:
        truth = window(samples, first_ms, t)
        if truth is None:
            assert t not in feats, "a window that runs past the data was given a number"
            continue
        r = feats[t]
        assert r["status"] == uc4.OK and (r["pd"], r["tauc"]) == truth
        valid += 1
    assert set(feats) <= set(ons)
    return valid


# ------------------------------------------------------------------------------------------------------ course vector
def vector_cases():
    with open(os.path.join(ASSETS, "test_vectors", "pd_tauc.json"), encoding="utf-8") as f:
        data = json.load(f)
    return data["tolerance_rel"], data["cases"]


@pytest.mark.parametrize("split", [(300,), (199, 101), (1, 100, 199), (150, 150)])
def test_course_pd_tauc_vector_through_the_tracker(split):
    """The vector's 300 samples as the first window of a trigger at sample 0, in one piece or released in several chunks."""
    tol, cases = vector_cases()
    assert len(cases) == 3
    for case in cases:
        tracker, out, i = uc4.FeatureTracker(FP), [], 0
        for n, size in enumerate(split):
            piece = case["velocity"][i:i + size]
            tracker.release("CI.CLC..HHZ", 1_000 + i * 10, piece, [0] if n == 0 else [], False, out)
            i += size
        assert len(out) == 1 and out[0]["status"] == uc4.OK and out[0]["trigger_event_ms"] == 1_000
        assert abs(out[0]["pd"] / case["expected_pd_m"] - 1) < tol
        assert abs(out[0]["tauc"] / case["expected_tauc_s"] - 1) < tol
        assert (out[0]["pd"], out[0]["tauc"]) == dsp.pd_tauc(case["velocity"])


def test_a_flat_window_is_not_a_number():
    tracker, out = uc4.FeatureTracker(FP), []
    tracker.release("CI.CLC..HHZ", 0, [1e-7] * 300, [0], False, out)
    assert [r["status"] for r in out] == [uc4.FLAT] and out[0]["pd"] is None and out[0]["tauc"] is None


# ------------------------------------------------------------------------------------------------------ chunk cuts
def test_the_synthetic_signal_has_several_triggers_and_one_unfinished_window():
    out, part = feed(uc1.Uc1Partition(params(), SENS, FP), with_flush(chunks_of(SIGNAL, FIRST, [200] * 90)))
    ons = [r for r in of(out, uc1.TRIGGER) if r["kind"] == "TRIGGER_ON"]
    assert len(ons) >= 4
    assert check_against_trace(out, SIGNAL, FIRST) == len(ons) - 1
    assert part.features.pending() == 1


@pytest.mark.parametrize("seed", range(220))
def test_random_chunk_cuts_equal_the_unchunked_trace(seed):
    rng = random.Random(1000 + seed)
    chunks = chunks_of(SIGNAL, FIRST, random_sizes(len(SIGNAL), rng))
    out, _ = feed(uc1.Uc1Partition(params(), SENS, FP), with_flush(chunks))
    assert check_against_trace(out, SIGNAL, FIRST) >= 3


def test_the_199_plus_1_chunking():
    sizes = [199, 1] * (len(SIGNAL) // 200)
    out, _ = feed(uc1.Uc1Partition(params(), SENS, FP), with_flush(chunks_of(SIGNAL, FIRST, sizes)))
    assert check_against_trace(out, SIGNAL, FIRST) >= 3
    first, samples = fixture_signal()
    out, _ = feed(uc1.Uc1Partition(params(), SENS, FP), fixture("in_order"))
    assert [len(r["samples"]) for r in fixture("in_order") if "samples" in r][:4] == [199, 1, 199, 1]
    assert check_against_trace(out, samples, first) == 1


@pytest.mark.parametrize("lateness", (1000, 5000))
@pytest.mark.parametrize("case", CASES)
def test_course_ordering_fixtures(case, lateness):
    """A valid window always equals dsp.pd_tauc on the samples of the fixture at those times; an invalid one is never a number.
    Only the reversed fixture (every chunk too late) has no trigger."""
    records = fixture(case)
    by_time = {}
    for r in records:
        if "samples" in r:
            for i, v in enumerate(r["samples"]):
                by_time.setdefault(r["start_event_ms"] + i * 10, v)
    out, part = feed(uc1.Uc1Partition(params(lateness), SENS, FP), records)
    ons = [r["trigger_event_ms"] for r in of(out, uc1.TRIGGER) if r["kind"] == "TRIGGER_ON"]
    feats = {r["trigger_event_ms"]: r for r in of(out, uc4.FEATURES)}
    assert sorted(feats) == sorted(ons) and part.features.pending() == 0
    assert bool(ons) == (case != "reversed")
    for t, r in feats.items():
        if r["status"] == uc4.OK:
            times = [t + 10 * k for k in range(300)]
            assert all(x in by_time for x in times)
            assert (r["pd"], r["tauc"]) == dsp.pd_tauc(dsp.counts_to_velocity([by_time[x] for x in times], SENS[CLC]))
        else:
            assert r["pd"] is None and r["tauc"] is None and r["ready_wall_ms"] is None
    if case in ("in_order", "duplicated", "gapped_6s") or (case == "jittered_5s" and lateness == 5000):
        assert [r["status"] for r in feats.values()] == [uc4.OK]  # the gap of the gapped fixture ends 38 s before its trigger


# ------------------------------------------------------------------------------------------------------ gaps
def with_gap(samples, first_ms, t_trigger, gap_from_ms, gap_ms):
    """Chunks (random sizes) of the signal without the samples in [t_trigger + gap_from_ms, + gap_ms)."""
    lo = (t_trigger - first_ms) // 10 + gap_from_ms // 10
    hi = lo + gap_ms // 10
    rng = random.Random(5)
    chunks = chunks_of(samples[:lo], first_ms, random_sizes(lo, rng, 300))
    chunks += chunks_of(samples[hi:], first_ms + hi * 10, random_sizes(len(samples) - hi, rng, 300))
    return with_flush(chunks)


@pytest.mark.parametrize("gap_from_ms,gap_ms,status", [
    (1000, 10, uc4.GAP),      # one sample missing, UC1 itself does not reset
    (1000, 400, uc4.GAP),     # below the UC1 reset gap
    (1000, 1000, uc4.GAP),    # exactly the reset gap: UC1 keeps filtering
    (1000, 2500, uc4.GAP),    # above it: UC1 resets, the window still ends in a gap
    (2990, 10, uc4.GAP),      # the last sample of the window is the missing one
    (10, 20, uc4.GAP),        # the sample after the trigger sample is the first missing one
    (3000, 500, uc4.OK),      # the gap starts where the window ends: the window is whole
])
def test_a_gap_in_the_window_is_never_a_number(gap_from_ms, gap_ms, status):
    first, samples = fixture_signal()
    base, _ = feed(uc1.Uc1Partition(params(), SENS, FP), fixture("in_order"))
    t = next(r["trigger_event_ms"] for r in of(base, uc1.TRIGGER) if r["kind"] == "TRIGGER_ON")
    out, part = feed(uc1.Uc1Partition(params(), SENS, FP), with_gap(samples, first, t, gap_from_ms, gap_ms))
    feats = [r for r in of(out, uc4.FEATURES) if r["trigger_event_ms"] == t]
    assert len(feats) == 1 and feats[0]["status"] == status and part.features.pending() == 0
    if status == uc4.GAP:
        assert feats[0]["pd"] is None and feats[0]["tauc"] is None
    else:
        assert (feats[0]["pd"], feats[0]["tauc"]) == window(samples, first, t)


def test_a_channel_that_goes_silent_ends_incomplete():
    chunks = chunks_of(SIGNAL, FIRST, [200] * 90)
    t = None
    base, _ = feed(uc1.Uc1Partition(params(), SENS, FP), with_flush(chunks))
    t = [r["trigger_event_ms"] for r in of(base, uc1.TRIGGER) if r["kind"] == "TRIGGER_ON"][0]
    cut = (t - FIRST) // 10 + 100  # data stops 1 s after the trigger
    part = uc1.Uc1Partition(params(), SENS, FP)
    out, part = feed(part, chunks_of(SIGNAL[:cut], FIRST, [100] * (cut // 100) + ([cut % 100] if cut % 100 else [])))
    end = FIRST + cut * 10
    out += part.heartbeat(end + 20_000)
    assert [r for r in of(out, uc4.FEATURES) if r["trigger_event_ms"] == t] == []  # still waiting
    out += part.heartbeat(t + 3000 + 60_000 - 1)
    assert [r for r in of(out, uc4.FEATURES) if r["trigger_event_ms"] == t] == []
    out += part.heartbeat(t + 3000 + 60_000)
    r = [r for r in of(out, uc4.FEATURES) if r["trigger_event_ms"] == t]
    assert len(r) == 1 and r[0]["status"] == uc4.INCOMPLETE and r[0]["pd"] is None and part.features.pending() == 0


# ------------------------------------------------------------------------------------------------------ wall clock fields
def test_wall_clock_fields_are_the_arrival_of_the_trigger_chunk_and_of_the_chunk_that_completes_the_window():
    rng = random.Random(3)
    chunks = chunks_of(SIGNAL, FIRST, random_sizes(len(SIGNAL), rng, 300))
    records = with_flush(chunks)
    wall = lambda i, r: 1_700_000_000_000 + 37 * i
    out, _ = feed(uc1.Uc1Partition(params(), SENS, FP), records, wall=wall)
    arrival = {c["start_event_ms"]: wall(i, c) for i, c in enumerate(records) if "samples" in c}

    def chunk_of(t):
        return max(s for s in arrival if s <= t)

    seen = 0
    for r in of(out, uc4.FEATURES):
        t = r["trigger_event_ms"]
        assert r["third_chunk_arrival_wall_ms"] == arrival[chunk_of(t)]
        assert r["ready_wall_ms"] == arrival[chunk_of(t + 2990)]
        assert r["third_chunk_arrival_wall_ms"] <= r["ready_wall_ms"]
        seen += 1
    assert seen >= 3


def test_wall_clock_fields_are_none_without_a_wall_clock():
    out, _ = feed(uc1.Uc1Partition(params(), SENS, FP), with_flush(chunks_of(SIGNAL, FIRST, [200] * 90)))
    feats = of(out, uc4.FEATURES)
    assert feats and all(r["third_chunk_arrival_wall_ms"] is None and r["ready_wall_ms"] is None for r in feats)


# ------------------------------------------------------------------------------------------------------ state, switch
def test_state_round_trip_at_every_kind_of_point():
    rng = random.Random(11)
    records = with_flush(chunks_of(SIGNAL, FIRST, random_sizes(len(SIGNAL), rng, 300)))
    wall = lambda i, r: 5_000 + i
    straight, _ = feed(uc1.Uc1Partition(params(), SENS, FP), records, wall=wall)
    for trial in range(8):
        at = set(rng.sample(range(1, len(records)), 40))
        reloaded, _ = feed(uc1.Uc1Partition(params(), SENS, FP), records, wall=wall, reload_at=at)
        assert reloaded == straight


def test_pending_windows_survive_the_state():
    """Dump while a window is half full (the dump holds it), then finish it in the loaded copy."""
    first, samples = fixture_signal()
    base, _ = feed(uc1.Uc1Partition(params(), SENS, FP), fixture("in_order"))
    t = next(r["trigger_event_ms"] for r in of(base, uc1.TRIGGER) if r["kind"] == "TRIGGER_ON")
    cut = (t - first) // 10 + 150
    part = uc1.Uc1Partition(params(), SENS, FP)
    out, part = feed(part, chunks_of(samples[:cut], first, [50] * (cut // 50) + [cut % 50]))
    out += part.heartbeat(first + cut * 10 + 5_000)
    assert part.features.pending() == 1 and not of(out, uc4.FEATURES)
    state = json.loads(part.dump())
    assert state["p4"]["windows"][CLC][0]["t"] == t and len(state["p4"]["windows"][CLC][0]["v"]) < 300
    part = uc1.Uc1Partition.load(part.dump(), params(), SENS, FP)
    rest = len(samples) - cut
    more, part = feed(part, with_flush(chunks_of(samples[cut:], first + cut * 10, [50] * (rest // 50) + [rest % 50] * (rest % 50 > 0))))
    got = [r for r in of(more, uc4.FEATURES) if r["trigger_event_ms"] == t]
    assert len(got) == 1 and (got[0]["pd"], got[0]["tauc"]) == window(samples, first, t)


def test_a_state_with_feature_windows_is_refused_without_the_hook():
    part = uc1.Uc1Partition(params(), SENS, FP)
    feed(part, fixture("in_order")[:50])
    with pytest.raises(ValueError, match="UC4 feature windows"):
        uc1.Uc1Partition.load(part.dump(), params(), SENS)
    uc1.Uc1Partition.load(part.dump(), params(), SENS, FP)
    plain = uc1.Uc1Partition(params(), SENS)
    feed(plain, fixture("in_order")[:50])
    assert "p4" not in json.loads(plain.dump())
    assert uc1.Uc1Partition.load(plain.dump(), params(), SENS, FP).features.pending() == 0  # an old state switches the hook on


@pytest.mark.parametrize("lateness", (1000, 5000))
@pytest.mark.parametrize("case", CASES)
def test_hook_on_changes_nothing_but_the_feature_records(case, lateness):
    records = fixture(case)
    off, p_off = feed(uc1.Uc1Partition(params(lateness), SENS), records)
    on, p_on = feed(uc1.Uc1Partition(params(lateness), SENS, FP), records)
    assert [r for r in on if r["record_type"] != uc4.FEATURES] == off
    state = json.loads(p_on.dump())
    state.pop("p4")
    assert json.dumps(state, separators=(",", ":")) == p_off.dump()


def test_hook_on_changes_nothing_on_random_cuts():
    for seed in range(5):
        rng = random.Random(seed)
        records = with_flush(chunks_of(SIGNAL, FIRST, random_sizes(len(SIGNAL), rng)))
        off, _ = feed(uc1.Uc1Partition(params(), SENS), records)
        on, _ = feed(uc1.Uc1Partition(params(), SENS, FP), records)
        assert [r for r in on if r["record_type"] != uc4.FEATURES] == off


# ------------------------------------------------------------------------------------------------------ parameters
def test_config_file_and_parameters():
    raw = cfgmod.load(os.path.join(ROOT, "conf", "uc4.v1.json")).raw
    p = uc4.Params.from_config(raw, RULES["uc2"]["window_ms"])
    assert (p.window_ms, p.stations, p.alert_magnitude, p.association_window_ms) == (3000, 3, 4.0, 15_000)
    assert p.feature_params == FP and FP.samples == 300 and p.model_name == "eew_magnitude"
    for key, value in (("window_ms", 3005), ("stations", 4), ("event_time", "later")):
        with pytest.raises(ValueError):
            uc4.Params.from_config({"uc4": {**raw["uc4"], key: value}})
