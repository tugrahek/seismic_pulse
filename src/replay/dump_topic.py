"""Writes every message a scratch topic holds to a file, one line {"partition", "offset", "value"} in offset order per
partition. Runs in the replay image; reads only.

  dump_topic.py --topic p3.hour.triggers --save /out/p3/hour_triggers.jsonl
"""
import argparse
import json
import os
import uuid

from confluent_kafka import Consumer, TopicPartition


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bootstrap", default="kafka:19092")
    ap.add_argument("--topic", required=True)
    ap.add_argument("--save", required=True)
    a = ap.parse_args()
    if os.path.exists(a.save):
        raise SystemExit(f"{a.save} exists: use a new name")
    c = Consumer({"bootstrap.servers": a.bootstrap, "group.id": f"dump-{uuid.uuid4().hex[:8]}",
                  "enable.auto.commit": False})
    parts = sorted(c.list_topics(a.topic, timeout=20).topics[a.topic].partitions)
    marks = {p: c.get_watermark_offsets(TopicPartition(a.topic, p), timeout=20) for p in parts}
    c.assign([TopicPartition(a.topic, p, marks[p][0]) for p in parts])
    nxt = {p: marks[p][0] for p in parts}
    os.makedirs(os.path.dirname(a.save), exist_ok=True)
    n = 0
    with open(a.save, "w", encoding="utf-8") as f:
        while any(nxt[p] < marks[p][1] for p in parts):
            msg = c.poll(2.0)
            if msg is None:
                continue
            if msg.error():
                raise RuntimeError(msg.error())
            nxt[msg.partition()] = msg.offset() + 1
            n += 1
            f.write(json.dumps({"partition": msg.partition(), "offset": msg.offset(),
                                "value": json.loads(msg.value())}) + "\n")
    c.close()
    print(f"{a.topic}: {n} messages from {len(parts)} partition(s) written to {a.save}")


if __name__ == "__main__":
    main()
