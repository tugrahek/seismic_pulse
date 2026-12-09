"""UC1 core against the course ordering fixtures, the course helpers and itself (state round trips, re-chunking).

  python -B -m pytest -q -p no:cacheprovider tests
"""
import json
import os
import random

import pytest

from conftest import ROOT
from seismohelpers import dsp
from seismic import config as cfgmod
from seismic import uc1

ASSETS = os.path.join(ROOT, "course-assets-v1")
RULES = cfgmod.load(os.path.join(ROOT, "conf", "rules.v1.json")).raw
SENS = uc1.load_sensitivities(os.path.join(ASSETS, "data", "stations.csv"))
with open(os.path.join(ASSETS, "fixtures", "ordering_expected.json"), encoding="utf-8") as f:
    EXPECTED = json.load(f)
CASES = sorted(EXPECTED["cases"])
LATENESS = (1000, 5000)
CLC = "CI.CLC..HHZ"


def params(lateness_ms=1000):
    return uc1.Params.from_rules(RULES, lateness_ms)


def fixture(case):
    with open(os.path.join(ASSETS, "fixtures", f"ordering_{case}.jsonl"), encoding="utf-8") as f:
        return [json.loads(line) for line in f]


def flushed(records):
    """The fixtures end with the reference's release(inf): here a last heartbeat far enough past the data."""
    end = max(r["start_event_ms"] + len(r["samples"]) * 10 for r in records if "samples" in r)
    return records + [{"type": "heartbeat", "event_ms": end + 10_000}]


def run(records, lateness_ms=1000, reload_at=()):
    """Feed records one by one; before the records whose index is in reload_at, the state goes through dump/load."""
    p = uc1.Uc1Partition(params(lateness_ms), SENS)
    out = []
    for i, r in enumerate(records):
        if i in reload_at:
            p = uc1.Uc1Partition.load(p.dump(), p.params, SENS)
        if r.get("type") == "heartbeat":
            out += p.heartbeat(r["event_ms"])
        else:
            out += p.chunk(r["seed_id"], r["start_event_ms"], r["samples"], r["sampling_rate"])
    return out, p


def of(out, kind):
    return [r for r in out if r["record_type"] == kind]


def triggers(out):
    return [(r["kind"], r["trigger_event_ms"]) for r in of(out, uc1.TRIGGER)]


def helper_triggers(samples, first_ms, seed_id=CLC):
    """The course helpers on the whole signal at once, without chunks."""
    state = dsp.stalta_init()
    v = dsp.counts_to_velocity(samples, SENS[seed_id])
    ratios = dsp.recursive_stalta(dsp.bandpass(v, dsp.bandpass_init()), state)
    return [(k, t) for k, t, _ in dsp.triggers(ratios, state, first_ms)], ratios


def signal():
    """The fixtures' continuous CLC signal: (first sample time, samples)."""
    chunks = sorted((r for r in fixture("in_order") if "samples" in r), key=lambda r: r["start_event_ms"])
    first, samples = chunks[0]["start_event_ms"], []
    for c in chunks:
        assert c["start_event_ms"] == first + len(samples) * 10, "the in-order fixture has no gap"
        samples += c["samples"]
    return first, samples


def chunk_record(seed_id, start_ms, samples):
    return {"seed_id": seed_id, "start_event_ms": start_ms, "sampling_rate": 100.0, "samples": samples}


# ------------------------------------------------------------------ the course fixtures
@pytest.mark.parametrize("lateness_ms", LATENESS)
@pytest.mark.parametrize("case", CASES)
def test_fixture(case, lateness_ms):
    want = EXPECTED["cases"][case][f"L={lateness_ms // 1000}s"]
    out, p = run(flushed(fixture(case)), lateness_ms)
    c = p.channels[CLC]
    assert triggers(out) == [(t["kind"], t["time_ms"]) for t in want["triggers"]]
    assert (c.duplicates, c.too_late, c.resets) == (want["duplicates"], want["too_late"], want["resets"])
    assert len(of(out, uc1.LATE)) == want["too_late"]
    assert not c.buf, "the final heartbeat releases everything"


# ------------------------------------------------------------------ independence of micro-batch boundaries
@pytest.mark.parametrize("lateness_ms", LATENESS)
@pytest.mark.parametrize("case", CASES)
def test_state_round_trip_after_every_record(case, lateness_ms):
    records = flushed(fixture(case))
    plain, _ = run(records, lateness_ms)
    reloaded, _ = run(records, lateness_ms, reload_at=set(range(len(records))))
    assert reloaded == plain


@pytest.mark.parametrize("lateness_ms", LATENESS)
@pytest.mark.parametrize("case", CASES)
def test_random_batch_splits(case, lateness_ms):
    records = flushed(fixture(case))
    plain, _ = run(records, lateness_ms)
    for seed in range(20):
        g = random.Random(seed)
        cuts = set(g.sample(range(1, len(records)), g.randint(1, 60)))
        split, _ = run(records, lateness_ms, reload_at=cuts)
        assert split == plain, f"seed {seed}"


# ------------------------------------------------------------------ chunk boundaries
def test_rechunking_gives_the_helper_result_exactly():
    first, samples = signal()
    want, ratios = helper_triggers(samples, first)
    assert want, "the fixture signal triggers"
    onset = ratios[(want[0][1] - first) // 10]
    episode = ratios[(want[0][1] - first) // 10:(want[1][1] - first) // 10 + 1]
    reference = None
    for seed in range(20):
        g = random.Random(seed)
        records, i = [], 0
        while i < len(samples):
            n = g.choice((1, 1, 199, 200, g.randint(1, 200)))
            records.append(chunk_record(CLC, first + i * 10, samples[i:i + n]))
            i += n
        out, _ = run(flushed(records))
        got = of(out, uc1.TRIGGER)
        assert triggers(out) == want, f"seed {seed}"
        assert (got[0]["peak_ratio"], got[1]["peak_ratio"]) == (onset, max(episode))
        reference = reference or got
        assert got == reference, f"seed {seed}: peak ratios depend on the chunking"


def test_threshold_equals_the_helper_at_v1_values():
    g = random.Random(7)
    for _ in range(300):
        ratios = [g.choice((0.0, 1.4, 1.5, 1.6, 3.9, 4.0, 4.1, 9.0)) for _ in range(g.randint(1, 60))]
        state = dsp.stalta_init()
        want = [(k, t) for k, t, _ in dsp.triggers(ratios, state, 1000)]
        events, on, _ = uc1.threshold(ratios, False, 0.0, 1000, params())
        assert ([(k, t) for k, t, _ in events], on) == (want, state.on)


def test_two_channels_in_one_partition_do_not_mix():
    first, samples = signal()
    other = "CI.TOW2..HHZ"
    shifted = samples[3000:] + samples[:3000]  # a different signal
    cut = lambda seed, data: [chunk_record(seed, first + i * 10, data[i:i + 200]) for i in range(0, len(data), 200)]
    a, b = cut(CLC, samples), cut(other, shifted)
    both, _ = run(flushed([r for pair in zip(a, b) for r in pair]))
    for records, seed_id in ((a, CLC), (b, other)):
        alone, _ = run(flushed(records))
        assert [r for r in both if r["seed_id"] == seed_id] == alone


# ------------------------------------------------------------------ health
def health(case, lateness_ms=1000):
    out, _ = run(flushed(fixture(case)), lateness_ms)
    rows = of(out, uc1.HEALTH)
    t0 = 1563308040000
    assert [r["minute_event_ms"] for r in rows] == [t0 + i * 60_000 for i in range(6)]
    total = {k: sum(r[k] for r in rows) for k in ("chunks", "duplicates", "chunks_too_late", "gap_seconds")}
    return rows, total


def test_health_in_order():
    rows, total = health("in_order")
    assert total == {"chunks": 360, "duplicates": 0, "chunks_too_late": 0, "gap_seconds": 0.0}
    assert [r["chunks"] for r in rows] == [60] * 6  # 199 + 1 sample chunk per 2 s window
    assert {r["mean_delay_ms"] for r in rows} == {0}


def test_health_duplicated():
    _, total = health("duplicated")
    assert total == {"chunks": 360, "duplicates": 36, "chunks_too_late": 0, "gap_seconds": 0.0}


def test_health_gapped():
    rows, total = health("gapped_6s")
    assert total == {"chunks": 357, "duplicates": 0, "chunks_too_late": 0, "gap_seconds": 3.99}
    assert [r["gap_seconds"] for r in rows] == [0.0, 3.99, 0.0, 0.0, 0.0, 0.0]


def test_health_jittered_counts_late_chunks_as_gaps():
    out, _ = run(flushed(fixture("jittered_5s")), 1000)
    rows = of(out, uc1.HEALTH)
    late = of(out, uc1.LATE)
    assert sum(r["chunks_too_late"] for r in rows) == 52
    assert sum(r["chunks"] for r in rows) == 360 - 52
    # every late sample is missing from the signal; the minutes also hold nothing else as gap
    assert round(sum(r["gap_seconds"] for r in rows), 3) == sum(r["n_samples"] for r in late) / 100


def test_silent_channel_keeps_reporting():
    first, samples = signal()
    p = uc1.Uc1Partition(params(), SENS)
    out = p.chunk(CLC, first, samples[:199])
    out += p.heartbeat(first + 200_000)
    rows = of(out, uc1.HEALTH)
    assert [(r["chunks"], r["gap_seconds"]) for r in rows] == [(1, 58.002), (0, 60.0), (0, 60.0)]


def test_duplicate_older_than_the_horizon_counts_as_too_late():
    first, samples = signal()
    p = uc1.Uc1Partition(params(), SENS)
    for i in range(0, 20_000, 200):  # 200 s of data, horizon 120 s
        p.chunk(CLC, first + i * 10, samples[i:i + 200])
    p.chunk(CLC, first + 19_000 * 10, samples[19_000:19_200])
    assert (p.channels[CLC].duplicates, p.channels[CLC].too_late) == (1, 0)
    p.chunk(CLC, first, samples[:200])
    assert (p.channels[CLC].duplicates, p.channels[CLC].too_late) == (1, 1)
    assert len(p.channels[CLC].seen) <= 62


# ------------------------------------------------------------------ configuration and input checks
def test_rules_cannot_ask_for_other_filter_settings():
    raw = json.loads(json.dumps(RULES))
    raw["uc1"]["sta_seconds"] = 2.0
    with pytest.raises(ValueError):
        uc1.Params.from_rules(raw)
    assert uc1.Params.from_rules(RULES).lateness_ms == 1000


def test_unknown_station_and_wrong_rate_are_refused():
    p = uc1.Uc1Partition(params(), SENS)
    with pytest.raises(KeyError):
        p.chunk("XX.NONE..HHZ", 0, [1, 2])
    with pytest.raises(ValueError):
        p.chunk(CLC, 0, [1, 2], sampling_rate=40.0)
