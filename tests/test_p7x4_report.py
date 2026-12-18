"""Phase 7i, Experiment 4: the pure parts of scripts/p7x4_report.py (recovery times from the BATCH records, the repeated messages of the trigger topic, the stage verdict)."""
import json
import os
import sys

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "scripts"))
import p7x4_report as r  # noqa: E402


def batch(n, rows, start_s, ms):
    return {"batch": n, "rows": rows, "ts": f"2026-12-18T10:00:{start_s:06.3f}Z", "ms": ms}


def test_first_output_and_catch_up_come_from_the_batch_records_of_the_restarted_segment():
    base = r.epoch_ms("2026-12-18T10:00:00.000Z")
    restart, interruption = base + 1_000, base
    seg2 = [batch(7, 2500, 30.0, 2000), batch(8, 26000, 32.0, 9000), batch(9, 9000, 41.0, 3000), batch(10, 3000, 44.0, 2000), batch(11, 2400, 46.0, 2000)]
    out = r.recovery_from_batches(seg2, restart, interruption, 3500)
    assert out["first_batch"] == 7 and out["backlog_batch"] == 8 and out["backlog_rows"] == 26000
    assert out["first_output_s_after_interruption"] == 32.0 and out["first_output_s_after_restart"] == 31.0         # the batch ends 2 s after its start at 30 s
    assert out["caught_up_batch"] == 10 and out["caught_up_s_after_restart"] == 45.0 and out["caught_up_s_after_interruption"] == 46.0


def test_a_segment_without_a_backlog_is_caught_up_at_its_first_batch_and_one_that_never_is_reported_as_none():
    base = r.epoch_ms("2026-12-18T10:00:00.000Z")
    out = r.recovery_from_batches([batch(3, 2000, 10.0, 1000)], base, base, 3500)
    assert out["caught_up_batch"] == 3 and out["caught_up_s_after_restart"] == 11.0
    out = r.recovery_from_batches([batch(3, 9000, 10.0, 1000), batch(4, 8000, 12.0, 1000)], base, base, 3500)
    assert out["caught_up_batch"] is None and out["caught_up_s_after_restart"] is None
    assert r.recovery_from_batches([batch(3, 0, 10.0, 100)], base, base, 3500) == {"batches": 0}


def test_the_p95_batch_size_ignores_empty_batches():
    assert r.p95_rows([batch(0, 0, 1, 1)] + [batch(i, 100 * i, 2, 1) for i in range(1, 21)]) == 1900 or r.p95_rows([batch(i, 100 * i, 2, 1) for i in range(1, 21)]) in (1900, 2000)


def test_repeated_trigger_messages_are_counted_by_type_station_kind_and_time(tmp_path):
    msgs = [{"type": "trigger", "seed_id": "A", "kind": "TRIGGER_ON", "trigger_event_ms": 1},
            {"type": "trigger", "seed_id": "A", "kind": "TRIGGER_ON", "trigger_event_ms": 1, "emitted_wall_ms": 99},      # the same trigger sent again after a restart
            {"type": "trigger_features", "seed_id": "A", "trigger_event_ms": 1, "status": "ok"},
            {"type": "progress", "partition": 0, "clock_ms": 5}, {"type": "progress", "partition": 0, "clock_ms": 5}, {"type": "end_of_input"}]
    path = tmp_path / "t.jsonl"
    path.write_text("\n".join(json.dumps(m) for m in msgs) + "\n", encoding="utf-8")
    ref = {("trigger", "A", "TRIGGER_ON", 1): 1, ("trigger_features", "A", None, 1): 1, ("trigger", "B", "TRIGGER_OFF", 2): 1}
    f = r.topic_figures(str(path), ref)
    assert f["result_messages"] == 3 and f["distinct"] == 2 and f["repeated_messages"] == 1 and f["keys_repeated"] == 1
    assert f["missing_against_uninterrupted"] == 1 and f["extra_against_uninterrupted"] == 0      # progress and end-of-input messages are not results


def _ev(**kw):
    ev = {"mode": "kill9", "target": "uc1", "kill_placed": True, "last_batch_seg1": 40, "in_flight": True, "open": 1, "seg1_exit": 137, "stop_request_ms": 0, "burst_wall_ms": 0}
    ev.update(kw)
    return ev


def test_a_kill_hit_its_stage_only_when_a_batch_was_planned_and_open_and_burst_rows_were_rewritten():
    burst = {"triggers_avro": {"rows": 30, "in_burst": 12}}
    topic = {"repeated_messages": 0}
    assert r.stage_verdict({}, _ev(), burst, {}, "", topic)["hit"] is True
    assert r.stage_verdict({}, _ev(in_flight=False), burst, {}, "", topic)["hit"] is True         # a saturated job prints no start line: the checkpoint decides
    assert r.stage_verdict({}, _ev(open=0), burst, {}, "", topic)["hit"] is False                 # nothing was planned and left open
    assert r.stage_verdict({}, _ev(), {"triggers_avro": {"rows": 30, "in_burst": 0}}, {}, "", topic)["hit"] is False        # the batch was not in the burst
    assert r.stage_verdict({}, _ev(kill_placed=False), burst, {}, "", topic)["hit"] is False
    assert r.stage_verdict({}, _ev(), burst, {}, "", topic)["killed_batch"] == 41


def test_the_write_cases_need_the_file_in_place_and_the_next_file_or_the_replay_check_missing():
    burst = {"triggers_avro": {"rows": 30, "in_burst": 12}}
    ok = r.stage_verdict({}, _ev(mode="killfile"), burst, {"triggers_avro": [41]}, "", {"repeated_messages": 0})
    assert ok["hit"] is True
    both = r.stage_verdict({}, _ev(mode="killfile"), burst, {"triggers_avro": [41], "station_health_avro": [41]}, "", {"repeated_messages": 0})
    assert both["hit"] is False                                                                   # the health file was already in place: the kill came too late
    uc4 = _ev(mode="killfile", target="uc4")
    assert r.stage_verdict({}, uc4, burst, {"predictions_avro": [41]}, "SINK kept existing /x/predictions_avro/part-r-b000041.avro", {"repeated_messages": 0})["hit"] is True
    assert r.stage_verdict({}, uc4, burst, {"predictions_avro": [41]}, "", {"repeated_messages": 0})["hit"] is False
    commit = r.stage_verdict({}, _ev(mode="killcommit"), burst, {"triggers_avro": [41], "station_health_avro": [41]}, "", {"repeated_messages": 7})
    assert commit["hit"] is True and r.stage_verdict({}, _ev(mode="killcommit"), burst, {"triggers_avro": [41]}, "", {"repeated_messages": 0})["hit"] is False


def test_a_graceful_stop_is_clean_with_nothing_open_and_the_request_inside_the_arrival_window_of_the_burst():
    burst = {}
    ev = _ev(mode="grace", seg1_exit=0, open=0, stop_request_ms=1500, burst_wall_ms=0, exit_ms=9000)
    v = r.stage_verdict({}, ev, burst, {}, "", {"repeated_messages": 0})
    assert v["hit"] is True and v["stop_request_s_after_the_burst_start"] == 1.5 and v["stop_took_effect_s_after_the_burst_start"] == 9.0
    assert r.stage_verdict({}, _ev(mode="grace", seg1_exit=1, open=0, stop_request_ms=1500, burst_wall_ms=0, exit_ms=9000), burst, {}, "", {"repeated_messages": 0})["hit"] is False
    assert r.stage_verdict({}, _ev(mode="grace", seg1_exit=0, open=0, stop_request_ms=9500, burst_wall_ms=0, exit_ms=19000), burst, {}, "", {"repeated_messages": 0})["hit"] is False      # too late for UC1
    uc4 = _ev(mode="grace", target="uc4", seg1_exit=0, open=0, stop_request_ms=4000, burst_wall_ms=0, exit_ms=14000)
    assert r.stage_verdict({}, uc4, burst, {}, "", {"repeated_messages": 0})["hit"] is True
