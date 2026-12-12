"""History producer: the catalog feed without heartbeats, into a scratch topic p5.* (or a JSON-lines file).

UC3 needs the whole feed from 2000-01-01 (training and long-term averages). The reference catalog producer writes a heartbeat per
event-minute, about 10.2 million of them before 2019-06-04, and UC3 does not use them (the 6-hourly slot ticks keep its time
moving). This producer sends the same publications and slot ticks, with the same JSON, keys, Kafka timestamps and order as
course-assets-v1/producers/catalog_producer.py, and no heartbeats. The reference producer is not changed and is used for the
rest (from 2019-06-04, with its heartbeats). tests/test_catalog_history.py compares the two on overlapping windows.

  python catalog_history.py --topic p5.catalog.feed --bootstrap kafka:19092 --start 2000-01-01T00:00:00Z --end 2019-06-04T00:00:00Z
  python catalog_history.py --out dry.jsonl --start 2019-07-04T00:00:00Z --end 2019-07-05T00:00:00Z     (dry run, no Kafka)
The window is [start, end) like the reference. Everything is sent as fast as possible. A topic that already holds messages is
refused (nothing is appended): use a new topic name for a repetition."""
import argparse
import csv
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
for candidate in (os.environ.get("ASSETS_PRODUCERS"), "/assets/producers", os.path.join(ROOT, "course-assets-v1", "producers")):
    if candidate and os.path.isdir(candidate):
        sys.path.insert(0, candidate)   # the reference module replay: iso_ms, ms_iso, Sink, log_once
        ASSETS = os.path.dirname(candidate)
        break
sys.dont_write_bytecode = True
from replay import Sink, iso_ms, log_once  # noqa: E402

PARTITIONS = 1
REAL_TOPICS = {"seis.waveform.chunks", "seis.catalog.feed"}


def messages(csv_path: str, t0: int, t1: int):
    """(key, value, kafka timestamp) for every row of the feed with t0 <= available_at < t1, in file order. The values are built
    exactly as the reference producer builds them (same fields in the same order)."""
    with open(csv_path, encoding="utf-8", newline="") as f:
        for r in csv.DictReader(f):
            t = iso_ms(r["available_at"])
            if not (t0 <= t < t1):
                continue
            if r["is_slot_tick"] == "true":
                yield "__slot__", {"type": "slot_tick", "slot_ms": t}, t
            else:
                yield r["event_id"], {"type": "publication", "event_id": r["event_id"], "version": int(r["version"]),
                                      "available_at_ms": t, "origin_ms": iso_ms(r["origin_time"]),
                                      "lat": float(r["lat"]), "lon": float(r["lon"]), "depth_km": float(r["depth_km"]),
                                      "magnitude": float(r["magnitude"]), "mag_type": r["mag_type"]}, t


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--topic", help="scratch topic p5.* (not needed with --out)")
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--start", required=True, help="first available_at sent (ISO, UTC)")
    ap.add_argument("--end", required=True, help="available_at where the replay stops (exclusive)")
    ap.add_argument("--assets", default=os.path.join(ASSETS, "data"))
    ap.add_argument("--out", help="write JSON lines to this file instead of Kafka (dry run / comparison)")
    ap.add_argument("--log", default="catalog_history_log.jsonl")
    a = ap.parse_args(argv)
    if not a.out and (not a.topic or a.topic in REAL_TOPICS or not a.topic.startswith("p5.")):
        raise SystemExit(f"refusing topic '{a.topic}': only scratch topics named p5.* are written")
    t0, t1 = iso_ms(a.start), iso_ms(a.end)
    if not a.out:
        from confluent_kafka import Consumer, TopicPartition
        probe = Consumer({"bootstrap.servers": a.bootstrap, "group.id": "p5-catalog-history-probe"})
        try:
            found = probe.list_topics(a.topic, timeout=10).topics.get(a.topic)
            if found is not None and found.error is None and found.partitions:      # a missing topic is listed with an error
                low, high = probe.get_watermark_offsets(TopicPartition(a.topic, 0), timeout=10)
                if high > low:
                    raise SystemExit(f"topic {a.topic} already holds {high - low} messages: use a new topic name")
        finally:
            probe.close()
    sink = Sink(a, a.topic, PARTITIONS)
    log_once(a, {"producer": "catalog_history", "start": a.start, "end": a.end, "topic": a.topic, "out": a.out})
    n = 0
    for key, value, ts in messages(os.path.join(a.assets, "catalog_feed.csv"), t0, t1):
        sink.send(key, value, ts)
        n += 1
    sink.close()
    log_once(a, {"producer": "catalog_history", "done": True, "records": n, "messages": sink.n})


if __name__ == "__main__":
    main()
