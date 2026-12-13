"""Host helpers of the Phase 5d acceptance run: the overlap comparison of the two catalog producers and the run-time extrapolation."""
import json
import os
import subprocess
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "scripts"))
import p5d_extrapolate  # noqa: E402

SCRIPTS = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "scripts")
PUB = {"type": "publication", "event_id": "1", "version": 1, "available_at_ms": 5, "_key": "1", "_ts": 5, "_partition": None}
TICK = {"type": "slot_tick", "slot_ms": 0, "_key": "__slot__", "_ts": 0, "_partition": None}
BEAT = {"type": "heartbeat", "event_ms": 60000, "_key": None, "_ts": 60000, "_partition": 0}


def write(path, objects):
    path.write_text("".join(json.dumps(o) + "\n" for o in objects), encoding="utf-8")


def compare(tmp_path, history, reference):
    h, r = tmp_path / "h.jsonl", tmp_path / "r.jsonl"
    write(h, history)
    write(r, reference)
    done = subprocess.run([sys.executable, "-B", os.path.join(SCRIPTS, "p5d_overlap.py"), "--history", str(h), "--reference", str(r)],
                          capture_output=True, text=True)
    return done.returncode, json.loads(done.stdout)


def test_overlap_equal_once_heartbeats_are_dropped(tmp_path):
    code, out = compare(tmp_path, [TICK, PUB], [TICK, BEAT, BEAT, PUB, BEAT])
    assert code == 0 and out["equal"] and out["compared"] == 2 and out["reference_heartbeats"] == 3


def test_overlap_reports_a_changed_field_and_a_missing_message(tmp_path):
    code, out = compare(tmp_path, [TICK, {**PUB, "version": 2}], [TICK, BEAT, PUB])
    assert code == 1 and out["objects_differ"] == 1 and out["first_difference"]["index"] == 2
    code, out = compare(tmp_path, [TICK], [TICK, PUB])
    assert code == 1 and out["reference_non_heartbeat_left_over"] == 1


def test_extrapolation_counts_a_day_as_140_cells_by_4_slots(tmp_path):
    assert p5d_extrapolate.ROWS_PER_DAY == 560 and p5d_extrapolate.FULL_DAYS == 730
    log = "\n".join(["SINK " + json.dumps({"batch": 0, "predictions_avro": 0}), 'BATCH {"batch": 0, "rows": 20000, "ms": 6000}',
                     "SINK " + json.dumps({"batch": 1, "predictions_avro": 560 * 10}), 'BATCH {"batch": 1, "rows": 10000, "ms": 9000}'])
    rows = p5d_extrapolate.batches(log)
    assert [r["days"] for r in rows] == [0.0, 10.0] and rows[1]["seconds"] == 9.0 and rows[0]["messages"] == 20000
