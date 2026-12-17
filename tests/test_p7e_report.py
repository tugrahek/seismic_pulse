"""Phase 7e: the rates, the stack total and the gate of the 40-station measurements are computed as stated."""
import json
import os
import sys

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "scripts"))
import p7e_report as report  # noqa: E402


def test_rates_are_messages_over_the_batch_time_and_over_the_span():
    batches = [{"batch": 0, "rows": 50_000, "ts": "2026-01-01T00:00:00.000Z", "ms": 14_000},
               {"batch": 1, "rows": 100_000, "ts": "2026-01-01T00:00:14.000Z", "ms": 4_000},
               {"batch": 2, "rows": 28_200, "ts": "2026-01-01T00:00:18.000Z", "ms": 6_000}]
    out = report.rates(batches)
    assert out["all_batches"] == {"messages": 178_200, "batches": 3, "busy_seconds": 24.0, "msg_per_s": 7425.0}
    assert out["steady_batches_without_batch_0"]["msg_per_s"] == round(128_200 / 10, 1)
    assert out["span_seconds"] == 24.0 and out["msg_per_s_over_span"] == 7425.0
    assert report.rates([{"batch": 0, "rows": 0, "ts": "2026-01-01T00:00:00.000Z", "ms": 9000}]) == {"messages": 0}


def test_the_stack_total_sums_the_projects_containers_per_sample(tmp_path):
    samples = [{"t": "2026-01-01T00:00:00Z", "stats": {"seismic-kafka-1": 600.0, "seismic-uc1-x": 1000.0, "agitated_brown": 50.0}},
               {"t": "2026-01-01T00:00:04Z", "stats": {"seismic-kafka-1": 610.0, "seismic-uc1-x": 1500.0}}]
    path = tmp_path / "s.jsonl"
    path.write_text("\n".join(json.dumps(s) for s in samples) + "\n", encoding="utf-8")
    out = report.stack_total(str(path))
    assert out["stack_peak_mib"] == 2110.0
    assert out["container_peaks_mib"] == {"agitated_brown": 50.0, "seismic-kafka-1": 610.0, "seismic-uc1-x": 1500.0}


def test_the_gate_is_judged_on_the_minima_slope_not_the_literal_slope():
    live = {"peak_mib": 1650.0, "lag_s": {"median": 1.5, "p95": 2.9},
            "slope_mib_per_10_min_over_last_minutes": {"minutes": 20, "value": 46.0},
            "floor_of_3_minute_buckets_over_last_minutes": {"slope_mib_per_10_min": -8.0}}
    ok = report.gate_of(live, 1500.0, 4500.0)
    assert ok["pass"] and ok["minima_slope_flat_abs_at_most_20_mib_per_10_min"]
    live["floor_of_3_minute_buckets_over_last_minutes"]["slope_mib_per_10_min"] = 60.0
    assert not report.gate_of(live, 1500.0, 4500.0)["pass"]
    live["floor_of_3_minute_buckets_over_last_minutes"]["slope_mib_per_10_min"] = 0.0
    assert not report.gate_of(live, 1950.0, 4500.0)["pass"] and not report.gate_of(live, 1500.0, 6000.0)["pass"]
    live["floor_of_3_minute_buckets_over_last_minutes"]["slope_mib_per_10_min"] = -93.0
    falling = report.gate_of(live, 1500.0, 4500.0)
    assert not falling["pass"] and falling["minima_slope_no_growth_at_most_plus_20"] and falling["pass_with_the_one_sided_slope"]
    live["floor_of_3_minute_buckets_over_last_minutes"]["slope_mib_per_10_min"] = 0.0
    live["lag_s"]["p95"] = 5.5
    assert not report.gate_of(live, 1500.0, 4500.0)["lag_p95_at_most_5_s"]


def test_the_producer_line_is_parsed():
    line = "producers exit (waveform 0, catalog 0) after 300 s; p6.p7e-tp-a.waveform.chunks holds 178200 messages, p6.p7e-tp-a.catalog.feed 1500"
    assert report.producer_line(line)["wave_msg_per_s"] == 594.0
    assert report.producer_line("nothing") is None


def test_a_pause_between_batches_is_found_with_its_position_after_the_wall_zero():
    batches = [{"batch": 1, "rows": 90, "ts": "2026-01-01T00:05:00.000Z", "ms": 1_000},
               {"batch": 2, "rows": 90, "ts": "2026-01-01T00:05:02.000Z", "ms": 1_000},
               {"batch": 3, "rows": 1_900, "ts": "2026-01-01T00:05:40.000Z", "ms": 3_000},
               {"batch": 4, "rows": 90, "ts": "2026-01-01T00:05:44.000Z", "ms": 1_000}]
    zero = report.r.epoch("2026-01-01T00:00:00.000Z")
    assert report.idle_gaps(batches, zero) == [{"batch": 3, "pause_s": 37.0, "rows_read_after": 1_900, "pause_began_s_after_wall_zero": 303}]
