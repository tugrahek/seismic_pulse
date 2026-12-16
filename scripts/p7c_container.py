"""Phase 7c tasks that run in the replay image (ObsPy and the Kafka client are only there).

  verify-files <list.json> <manifest.json>   open every downloaded miniSEED file with ObsPy and record size, SHA-256, traces and time span
  dump-topic <topic> <out.jsonl>             every message value of a scratch topic (one partition, from the earliest offset)"""
import hashlib
import json
import os
import sys


def verify_files(listing: str, out: str) -> int:
    import obspy

    with open(listing, encoding="utf-8") as f:
        files = json.load(f)["files"]
    records, bad = [], 0
    for item in files:
        name = item["url"].rsplit("/", 1)[1]
        path = os.path.join("/cache", name)
        rec = {"file": name, "seed_id": item["seed_id"], "url": item["url"], "expected_bytes": item["bytes"]}
        try:
            rec["bytes"] = os.path.getsize(path)
            h = hashlib.sha256()
            with open(path, "rb") as f:
                for block in iter(lambda: f.read(1 << 20), b""):
                    h.update(block)
            rec["sha256"] = h.hexdigest()
            st = obspy.read(path)
            rec.update(traces=len(st), samples=int(sum(t.stats.npts for t in st)), sampling_rate=sorted({t.stats.sampling_rate for t in st}),
                       start=str(min(t.stats.starttime for t in st)), end=str(max(t.stats.endtime for t in st)))
            rec["ok"] = rec["bytes"] == item["bytes"] and rec["traces"] > 0
        except Exception as e:  # any unreadable file is recorded, not raised: the report names it
            rec.update(ok=False, error=f"{type(e).__name__}: {e}"[:200])
        bad += 0 if rec["ok"] else 1
        records.append(rec)
    with open(out, "w", encoding="utf-8", newline="\n") as f:
        json.dump({"files": records, "count": len(records), "not_ok": bad, "total_bytes": sum(r.get("bytes", 0) for r in records)}, f, indent=1)
        f.write("\n")
    print(f"{len(records)} files opened, {bad} not ok")
    return 1 if bad else 0


def dump_topic(topic: str, out: str) -> int:
    from confluent_kafka import Consumer, TopicPartition

    c = Consumer({"bootstrap.servers": "kafka:19092", "group.id": "p7c-dump", "enable.auto.commit": False})
    low, high = c.get_watermark_offsets(TopicPartition(topic, 0), timeout=20)
    c.assign([TopicPartition(topic, 0, low)])
    n = 0
    with open(out, "w", encoding="utf-8", newline="\n") as f:
        while n < high - low:
            m = c.poll(10)
            if m is None or m.error():
                raise SystemExit(f"read stopped at {n} of {high - low}: {m.error() if m else 'timeout'}")
            f.write(m.value().decode("utf-8") + "\n")
            n += 1
    c.close()
    print(f"{n} messages of {topic}")
    return 0


if __name__ == "__main__":
    if len(sys.argv) != 4 or sys.argv[1] not in ("verify-files", "dump-topic"):
        raise SystemExit(__doc__)
    sys.exit((verify_files if sys.argv[1] == "verify-files" else dump_topic)(sys.argv[2], sys.argv[3]))
