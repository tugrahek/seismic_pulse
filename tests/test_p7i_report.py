"""Phase 7i: the pure parts of scripts/p7i_report.py (the lag at the replay speed, its thirds, the map normalisation of the row comparison)."""
import os
import sys

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "scripts"))
import p7i_report as r  # noqa: E402


def trigger(event_ms, ready_wall_ms, status="ok"):
    return {"type": "trigger_features", "status": status, "trigger_event_ms": event_ms, "ready_wall_ms": ready_wall_ms}


def test_the_lag_counts_from_the_nominal_chunk_end_at_the_replay_speed():
    align, zero, speed = 1_000_000_000_000, 5_000_000_000_000, 20.0
    # the window ends at event 3,000 ms after the start: the chunk ends at 4,000 (chunks are 2 s), which a speed-20 replay sends 200 ms after the wall zero
    m = trigger(align + 1_000, zero + 200 + 1_500)
    assert r.lag_values([m], zero, align, speed) == [1.5]
    assert r.lag_values([trigger(align, None), trigger(align, 1, status="short"), {"type": "trigger"}], zero, align, speed) == []


def test_the_lag_figures_give_median_p95_max_and_the_median_of_each_third_of_the_run():
    values = [1.0] * 30 + [2.0] * 30 + [4.0] * 30
    ready = list(range(0, 90))
    f = r.lag_figures(values, ready)
    assert f["n"] == 90 and f["median"] == 2.0 and f["max"] == 4.0 and f["median_by_third_of_the_run"] == [1.0, 2.0, 4.0]
    assert r.lag_figures([], []) == {"n": 0}


def test_a_features_map_is_a_dict_in_avro_and_pairs_in_parquet_and_both_are_compared_as_dicts():
    avro = {"features": {"a": 1.0, "b": 2.0}, "x": 1}
    parquet = {"features": [("a", 1.0), ("b", 2.0)], "x": 1}
    assert r.normalized([parquet]) == [avro] and r.normalized([avro]) == [avro]


def test_the_align_time_is_read_with_or_without_milliseconds():
    assert r.align_ms("2019-07-06T02:45:00.000Z") == r.align_ms("2019-07-06T02:45:00Z") == 1562381100000
