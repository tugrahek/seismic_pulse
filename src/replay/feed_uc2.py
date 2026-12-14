"""Writes UC2 input messages into a scratch topic p3.* with one partition, in order. Runs in the replay image.

  feed_uc2.py --topic p3.fix.x.triggers --file /out/p3/fix/x/triggers.jsonl   (a topic that holds messages is left alone)
  feed_uc2.py --topic p3.hour.triggers --end-of-input                         (closes a trigger topic after UC1 is done)
"""
import argparse
import json

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bootstrap", default="kafka:19092")
    ap.add_argument("--topic", required=True)
    what = ap.add_mutually_exclusive_group(required=True)
    what.add_argument("--file")
    what.add_argument("--end-of-input", action="store_true")
    a = ap.parse_args()
    if not a.topic.startswith(("p3.", "p6.")):
        raise SystemExit(f"refusing topic '{a.topic}': only scratch topics named p3.* or p6.* are fed")
    admin = AdminClient({"bootstrap.servers": a.bootstrap})
    topics = admin.list_topics(timeout=10).topics
    if a.topic not in topics:
        for f in admin.create_topics([NewTopic(a.topic, num_partitions=1, replication_factor=1,
                                               config={"retention.ms": "-1"})]).values():
            f.result()
    elif len(topics[a.topic].partitions) != 1:
        raise SystemExit(f"{a.topic} has {len(topics[a.topic].partitions)} partitions, expected one")
    elif a.file:
        c = Consumer({"bootstrap.servers": a.bootstrap, "group.id": "feed-check", "enable.auto.commit": False})
        _, high = c.get_watermark_offsets(TopicPartition(a.topic, 0), timeout=20)
        c.close()
        if high:
            print(f"{a.topic} already holds {high} messages: nothing written")
            return
    if a.file:
        with open(a.file, encoding="utf-8") as f:
            messages = [json.loads(line) for line in f]
    else:
        messages = [{"type": "end_of_input"}]
    p = Producer({"bootstrap.servers": a.bootstrap, "enable.idempotence": True})
    for m in messages:
        p.produce(a.topic, value=json.dumps(m).encode(), partition=0)
        p.poll(0)
    if p.flush(60):
        raise SystemExit("not every message was delivered")
    print(f"{a.topic}: {len(messages)} messages written")


if __name__ == "__main__":
    main()
