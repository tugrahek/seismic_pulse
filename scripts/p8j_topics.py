"""Phase 8j: counts the messages of Kafka topics and the duplicates among them, read-only (no consumer group is committed).
Runs in a throwaway container of the replay image (confluent-kafka) on the compose network, started by scripts/p8j-drill.ps1:
  python /s/p8j_topics.py --bootstrap kafka:19092 --out /o/<file>.json TOPIC [TOPIC ...]
A duplicate is a message whose partition, key and value (SHA-256) occurred before in the same topic. The scan reads every partition from
offset 0 to its end offset at the start of the scan and stops after --max-seconds."""
import argparse
import hashlib
import json
import sys
import time


def summarize(messages):
    """messages: iterable of (partition, key bytes|None, value bytes|None) -> {"messages", "distinct", "duplicates", "duplicate_examples"}."""
    seen, dups, n, ex = set(), 0, 0, []
    for part, key, value in messages:
        n += 1
        h = (part, hashlib.sha256(key or b"").hexdigest(), hashlib.sha256(value or b"").hexdigest())
        if h in seen:
            dups += 1
            if len(ex) < 5:
                ex.append({"partition": part, "key": (key or b"").decode("utf-8", "replace")[:80], "value": (value or b"").decode("utf-8", "replace")[:160]})
        else:
            seen.add(h)
    return {"messages": n, "distinct": len(seen), "duplicates": dups, "duplicate_examples": ex}


def scan(bootstrap, topic, max_seconds):
    from confluent_kafka import Consumer, TopicPartition
    c = Consumer({"bootstrap.servers": bootstrap, "group.id": "p8j-scan-unused", "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    md = c.list_topics(topic, timeout=30).topics[topic]
    if md.error is not None:
        c.close()
        return {"error": str(md.error)}
    ends = {}
    for p in md.partitions:
        lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=30)
        ends[p] = hi
    todo = {p for p, hi in ends.items() if hi > 0}
    c.assign([TopicPartition(topic, p, 0) for p in todo])
    msgs, t0 = [], time.time()
    while todo and time.time() - t0 < max_seconds:
        for m in c.consume(1000, 1.0):
            if m.error():
                continue
            if m.offset() < ends[m.partition()]:
                msgs.append((m.partition(), m.key(), m.value()))
            if m.offset() >= ends[m.partition()] - 1:
                todo.discard(m.partition())
    c.close()
    r = summarize(msgs)
    r.update({"end_offsets": {str(p): hi for p, hi in sorted(ends.items())}, "end_offset_sum": sum(ends.values()), "complete": not todo})
    return r


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="kafka:19092")
    ap.add_argument("--out", required=True)
    ap.add_argument("--max-seconds", type=int, default=240)
    ap.add_argument("topics", nargs="+")
    a = ap.parse_args(argv)
    res = {t: scan(a.bootstrap, t, a.max_seconds) for t in a.topics}
    with open(a.out, "w") as f:
        json.dump(res, f, indent=1)
    print(json.dumps({t: {k: v for k, v in r.items() if k in ("messages", "distinct", "duplicates", "complete", "error")} for t, r in res.items()}))
    return 0 if all(r.get("complete") for r in res.values()) else 1


if __name__ == "__main__":
    sys.exit(main())
