"""The history producer sends exactly the messages of the course reference producer, minus its heartbeats.

The reference producer (course-assets-v1/producers/catalog_producer.py, read-only) is run as a subprocess in dry-run mode (--out) on
windows of the real feed and on the course fixtures, and its lines are compared with those of src/replay/catalog_history.py:
same fields, same values, same keys and Kafka timestamps (the _key and _ts fields of the dry run), same order."""
import json
import os
import shutil
import subprocess
import sys

import pytest

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "src", "replay"))
import catalog_history  # noqa: E402

ASSETS = os.path.join(ROOT, "course-assets-v1")
REFERENCE = os.path.join(ASSETS, "producers", "catalog_producer.py")
FEED = os.path.join(ASSETS, "data")


def reference(assets: str, start: str, end: str, out: str, log: str):
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    subprocess.run([sys.executable, "-B", REFERENCE, "--assets", assets, "--start", start, "--end", end, "--speed", "max",
                    "--out", out, "--log", log], check=True, capture_output=True, env=env)


def ours(assets: str, start: str, end: str, out: str, log: str):
    catalog_history.main(["--assets", assets, "--start", start, "--end", end, "--out", out, "--log", log])


def lines(path: str) -> list:
    with open(path, encoding="utf-8") as f:
        return f.read().splitlines()


def compare(assets, start, end, tmp_path):
    ref_out, our_out = str(tmp_path / "reference.jsonl"), str(tmp_path / "history.jsonl")
    reference(assets, start, end, ref_out, str(tmp_path / "ref_log.jsonl"))
    ours(assets, start, end, our_out, str(tmp_path / "our_log.jsonl"))
    ref = lines(ref_out)
    kept = [l for l in ref if json.loads(l)["type"] != "heartbeat"]
    mine = lines(our_out)
    return ref, kept, mine


@pytest.mark.parametrize("start, end", [
    ("2000-01-01T00:00:00Z", "2000-01-08T00:00:00Z"),      # the start of the history
    ("2010-04-04T22:00:00Z", "2010-04-05T04:00:00Z"),      # the El Mayor-Cucapah aftershocks
    ("2019-06-03T12:00:00Z", "2019-06-05T12:00:00Z"),      # across the point where the reference producer takes over
    ("2019-07-04T00:00:00Z", "2019-07-04T12:00:00Z"),      # first live slots
    ("2019-07-06T03:00:00Z", "2019-07-06T06:30:00Z"),      # the M7.1 hour and the 06:00 tick: many publications and revisions
])
def test_same_messages_as_the_reference_producer_on_the_real_feed(start, end, tmp_path):
    ref, kept, mine = compare(FEED, start, end, tmp_path)
    assert len(ref) > len(kept) > 0, "the reference window holds heartbeats and real messages"
    assert any(json.loads(l)["type"] == "publication" for l in kept) and any(json.loads(l)["type"] == "slot_tick" for l in kept)
    assert mine == kept                      # byte for byte: fields, values, keys, timestamps, order


@pytest.mark.parametrize("fixture", ["revision_m29_to_m31.csv", "revision_moves_cell.csv", "duplicate_publication.csv"])
def test_same_messages_as_the_reference_producer_on_the_course_fixtures(fixture, tmp_path):
    assets = tmp_path / "assets"
    assets.mkdir()
    shutil.copy(os.path.join(ASSETS, "fixtures", fixture), assets / "catalog_feed.csv")
    ref, kept, mine = compare(str(assets), "2019-07-08T00:00:00Z", "2019-07-09T00:00:00Z", tmp_path)
    assert len(ref) > len(kept) >= 3 and mine == kept


def test_window_is_half_open_and_empty_window_sends_nothing(tmp_path):
    out = str(tmp_path / "o.jsonl")
    ours(FEED, "2000-01-01T00:00:00Z", "2000-01-01T00:00:00Z", out, str(tmp_path / "l.jsonl"))
    assert lines(out) == []
    ours(FEED, "2000-01-01T00:00:00Z", "2000-01-01T06:00:00Z", out, str(tmp_path / "l.jsonl"))
    first = [json.loads(l) for l in lines(out)]
    assert first[0] == {"type": "slot_tick", "slot_ms": 946684800000, "_key": "__slot__", "_ts": 946684800000, "_partition": None}
    assert all(m["_ts"] < 946684800000 + 6 * 3600 * 1000 for m in first)    # the 06:00 tick is excluded


def test_only_p5_topics_are_written(tmp_path):
    for topic in ("seis.catalog.feed", "p3.catalog.feed", "catalog", None):
        with pytest.raises(SystemExit):
            catalog_history.main(["--topic", topic, "--start", "2000-01-01T00:00:00Z", "--end", "2000-01-02T00:00:00Z"]
                                 if topic else ["--start", "2000-01-01T00:00:00Z", "--end", "2000-01-02T00:00:00Z"])
