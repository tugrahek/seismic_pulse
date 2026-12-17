"""Phase 7d: the fix switches are off unless a run sets them, and the lag, the flatness slope and the gate are computed as stated."""
import json
import os
import sys

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "scripts"))
import p7d_report as report  # noqa: E402


def text_of(*parts: str) -> str:
    with open(os.path.join(ROOT, *parts), encoding="utf-8") as f:
        return f.read()


def test_the_kept_fixes_are_the_uc1_defaults_and_each_has_a_switch_back():
    job = text_of("src", "jobs", "uc1_triggers.py")
    assert "STATE_PARTITIONS = 4" in job and "args.shuffle_partitions or STATE_PARTITIONS" in job and 'ap.add_argument("--shuffle-partitions", type=int,' in job
    assert '"--changelog-checkpointing", action=argparse.BooleanOptionalAction, default=True' in job and "if args.changelog_checkpointing:" in job
    ps = text_of("scripts", "spark-submit.ps1")
    assert "elseif ($job -eq 'uc1_triggers') { '2' }" in ps and "$arena -ne 'default'" in ps


def test_the_fetch_wait_is_a_diagnostic_option_that_is_off_by_default():
    job = text_of("src", "jobs", "uc1_triggers.py")
    assert 'ap.add_argument("--kafka-fetch-max-wait-ms", type=int,' in job and ".options(**(kafka_options or {}))" in job
    assert "if args.kafka_fetch_max_wait_ms is not None else None" in job


def test_the_rule_file_partitions_stay_twelve():
    with open(os.path.join(ROOT, "conf", "rules.v1.json"), encoding="utf-8") as f:
        assert json.load(f)["uc1"]["shuffle_partitions"] == 12


def test_the_lag_runs_from_the_sending_of_the_completing_chunk(tmp_path):
    (tmp_path / "wave.jsonl").write_text(json.dumps({"replay_offset_ms": 1_000_000}) + "\n", encoding="utf-8")
    feature = {"type": "trigger_features", "status": "ok", "trigger_event_ms": 10_500, "ready_wall_ms": 1_016_000}
    other = [{"type": "trigger_features", "status": "gap", "trigger_event_ms": 10_500, "ready_wall_ms": 1_016_000}, {"type": "trigger"}]
    (tmp_path / "t.jsonl").write_text("\n".join(json.dumps(m) for m in [feature] + other), encoding="utf-8")
    out = report.lag_of(str(tmp_path / "t.jsonl"), str(tmp_path / "wave.jsonl"))
    # window end 13,500 ms -> the chunk ending at 14,000 ms is sent at 1,014,000; ready at 1,016,000
    assert out == {"n": 1, "median": 2.0, "p95": 2.0, "max": 2.0}


def test_the_slope_is_per_ten_minutes_over_the_given_period():
    samples = [(float(t), 1000 + t / 600 * 12) for t in range(0, 3000, 4)]
    assert report.slope(samples, 1200, 3000) == 12.0
    assert report.slope([(t, 1500.0) for t, _ in samples], 0, 3000) == 0.0


def test_every_part_of_the_gate_must_hold():
    live = {"peak_mib": 1700, "slope_mib_per_10_min_over_last_minutes": {"value": 4}, "lag_s": {"median": 2.9, "p95": 5.0}}
    assert report.gate_of(live)["pass"]
    assert not report.gate_of(dict(live, lag_s={"median": 3.1, "p95": 4.0}))["pass"]
    assert not report.gate_of(dict(live, peak_mib=1801))["pass"]
    assert not report.gate_of(dict(live, slope_mib_per_10_min_over_last_minutes={"value": 6}))["pass"]


def test_a_session_line_gives_its_configuration(tmp_path, monkeypatch):
    monkeypatch.setattr(report, "OUT", str(tmp_path))
    line = "01:00:00 session x tag a kind screen (arena='2' changelog=True partitions=4 driver=896m stations=dev fetchwait=10); keep-awake: True"
    (tmp_path / "x-a_events.txt").write_text(line + "\n01:00:30 STOPPED, session x tag a is aborted: test\n", encoding="ascii")
    out = report.session(str(tmp_path / "x-a_events.txt"))
    assert out["config"] == {"malloc_arena_max": "2", "changelog_checkpointing": True, "shuffle_partitions": 4, "driver_memory": "896m",
                             "stations": "dev", "kafka_fetch_max_wait_ms": 10}
    assert out["aborted"].startswith("STOPPED") and not out["done"]
