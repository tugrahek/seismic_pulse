"""Counts and fingerprints what a scratch topic holds and, optionally, compares it with a producer dry run.

  verify_topic.py --bootstrap kafka:19092 --topic p1.seis.waveform.chunks --compare /out/replay/waveform_dryrun.jsonl
  verify_topic.py --file /out/replay/waveform_dryrun.jsonl            (summarise a dry-run file, no Kafka)

Fingerprint: SHA-256 over the sorted per-message digests of (key, Kafka timestamp, JSON value). It ignores the
partition a chunk landed on and the order of messages, but not their content. A dry run (producer --out FILE) with the same
arguments must give the same fingerprint as the topic.
"""
import argparse
import hashlib
import json
import sys
import uuid
from collections import Counter, defaultdict

from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, ConfigResource


def canon(key, ts, value) -> bytes:
    return json.dumps([key, ts, value], sort_keys=True, separators=(",", ":")).encode()


def kind_of(value: dict) -> str:
    return value.get("type") or "chunk"


class Summary:
    def __init__(self):
        self.digests, self.kinds, self.total = [], Counter(), 0
        self.key_parts = defaultdict(set)
        self.ts_min = self.ts_max = None

    def add(self, key, ts, value, partition=None):
        self.digests.append(hashlib.sha256(canon(key, ts, value)).digest())
        self.kinds[kind_of(value)] += 1
        self.total += 1
        if key is not None and partition is not None:
            self.key_parts[key].add(partition)
        self.ts_min = ts if self.ts_min is None else min(self.ts_min, ts)
        self.ts_max = ts if self.ts_max is None else max(self.ts_max, ts)

    def result(self) -> dict:
        h = hashlib.sha256()
        for d in sorted(self.digests):
            h.update(d)
        return {
            "total": self.total,
            "kinds": dict(self.kinds),
            "fingerprint": h.hexdigest(),
            "ts_min": self.ts_min,
            "ts_max": self.ts_max,
            "keys": len(self.key_parts),
            "keys_on_more_than_one_partition": sorted(k for k, p in self.key_parts.items() if len(p) > 1),
        }


def read_file(path: str) -> Summary:
    s = Summary()
    with open(path, encoding="utf-8") as f:
        for line in f:
            obj = json.loads(line)
            key, ts = obj.pop("_key"), obj.pop("_ts")
            obj.pop("_partition", None)
            s.add(key, ts, obj)
    return s


def read_topic(bootstrap: str, topic: str):
    admin = AdminClient({"bootstrap.servers": bootstrap})
    res = ConfigResource(ConfigResource.Type.TOPIC, topic)
    retention = admin.describe_configs([res])[res].result()["retention.ms"].value
    c = Consumer({"bootstrap.servers": bootstrap, "group.id": f"verify-{uuid.uuid4().hex[:8]}",
                  "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    parts = sorted(c.list_topics(topic, timeout=20).topics[topic].partitions)
    marks = {p: c.get_watermark_offsets(TopicPartition(topic, p), timeout=20) for p in parts}
    c.assign([TopicPartition(topic, p, marks[p][0]) for p in parts])
    nxt = {p: marks[p][0] for p in parts}
    s = Summary()
    per_part = {p: 0 for p in parts}
    while any(nxt[p] < marks[p][1] for p in parts):
        msg = c.poll(2.0)
        if msg is None:
            continue
        if msg.error():
            raise RuntimeError(msg.error())
        p = msg.partition()
        nxt[p] = msg.offset() + 1
        per_part[p] += 1
        key = msg.key().decode() if msg.key() is not None else None
        s.add(key, msg.timestamp()[1], json.loads(msg.value()), p)
    c.close()
    info = {"topic": topic, "partitions": len(parts), "retention_ms": retention,
            "end_offsets_sum": sum(h for _, h in marks.values()), "start_offsets_sum": sum(lo for lo, _ in marks.values()),
            "per_partition_count": per_part}
    return s, info


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bootstrap", default="kafka:19092")
    ap.add_argument("--topic")
    ap.add_argument("--compare", help="producer dry-run file (--out) to compare with")
    ap.add_argument("--file", help="only summarise this dry-run file")
    ap.add_argument("--save", help="write the result JSON here")
    a = ap.parse_args()
    out = {}
    if a.file:
        out["file"] = {"path": a.file, **read_file(a.file).result()}
    else:
        s, info = read_topic(a.bootstrap, a.topic)
        out["topic"] = {**info, **s.result()}
        out["topic"]["consumed_equals_end_offsets"] = (s.total == info["end_offsets_sum"] - info["start_offsets_sum"])
        if a.compare:
            f = read_file(a.compare).result()
            out["dry_run"] = {"path": a.compare, **f}
            out["match"] = {"total": f["total"] == s.total, "kinds": f["kinds"] == dict(s.kinds),
                            "fingerprint": f["fingerprint"] == out["topic"]["fingerprint"]}
    text = json.dumps(out, indent=1, sort_keys=True)
    print(text)
    if a.save:
        with open(a.save, "w", encoding="utf-8") as f:
            f.write(text + "\n")
    if "match" in out and not all(out["match"].values()):
        sys.exit(1)


if __name__ == "__main__":
    main()
