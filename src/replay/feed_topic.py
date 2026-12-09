"""Writes a JSON-lines file (an ordering fixture or probe input) into a scratch topic p2.*, in the file's order.

  feed_topic.py --topic p2.fix.in_order.chunks --file /assets/fixtures/ordering_in_order.jsonl --flush-after-ms 10000

Chunks are keyed by seed_id with their start as Kafka timestamp, heartbeats have no key (as the reference producer).
--flush-after-ms appends one heartbeat that far past the end of the data, which releases what is still buffered (the
fixtures' reference does the same at the end of its input). A topic that already holds messages is left alone.
"""
import argparse
import json

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic


def records(path: str, flush_after_ms: int):
    end = None
    with open(path, encoding="utf-8") as f:
        for line in f:
            r = json.loads(line)
            r.pop("arrival_seq", None)
            if "samples" in r:
                chunk_end = r["start_event_ms"] + len(r["samples"]) * 10
                end = chunk_end if end is None else max(end, chunk_end)
            yield r
    if flush_after_ms:
        yield {"type": "heartbeat", "event_ms": end + flush_after_ms}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bootstrap", default="kafka:19092")
    ap.add_argument("--topic", required=True)
    ap.add_argument("--file", required=True)
    ap.add_argument("--flush-after-ms", type=int, default=0)
    a = ap.parse_args()
    if not a.topic.startswith("p2."):
        raise SystemExit(f"refusing topic '{a.topic}': only scratch topics named p2.* are fed")
    admin = AdminClient({"bootstrap.servers": a.bootstrap})
    if a.topic in admin.list_topics(timeout=10).topics:
        c = Consumer({"bootstrap.servers": a.bootstrap, "group.id": "feed-check", "enable.auto.commit": False})
        _, high = c.get_watermark_offsets(TopicPartition(a.topic, 0), timeout=20)
        c.close()
        if high:
            print(f"{a.topic} already holds {high} messages: nothing written")
            return
    else:
        for f in admin.create_topics([NewTopic(a.topic, num_partitions=1, replication_factor=1,
                                               config={"retention.ms": "-1"})]).values():
            f.result()
    p = Producer({"bootstrap.servers": a.bootstrap, "enable.idempotence": True, "message.max.bytes": 2000000})
    n = 0
    for r in records(a.file, a.flush_after_ms):
        chunk = "samples" in r
        ts = r["start_event_ms"] if chunk else r["event_ms"]
        p.produce(a.topic, key=r["seed_id"].encode() if chunk else None, value=json.dumps(r).encode(),
                  timestamp=ts, partition=0)
        n += 1
        p.poll(0)
    if p.flush(60):
        raise SystemExit("not every message was delivered")
    print(f"{a.topic}: {n} messages written")


if __name__ == "__main__":
    main()
