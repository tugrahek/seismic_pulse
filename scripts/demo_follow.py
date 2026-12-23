"""Phase 8i: the read-only Kafka follower of the live view. Runs in the replay image (confluent-kafka) on the compose network, started by
scripts/demo-run.ps1 as container seismic-demoview-<tag>. It reads the derived trigger topic of the demo run from its beginning and writes every
trigger (and the end-of-input mark) to a file as it arrives, one JSON line {"kind": "msg", "t_ms", "offset", "value"}; every few seconds it adds
the end offsets of the three demo topics, {"kind": "offsets", "t_ms", "wave", "catalog", "triggers"}. It commits nothing (no consumer group
offsets), writes to no topic and ends when the marker file appears.

The trigger topic carries far more progress records (one per partition clock and batch) than triggers, and they come first in each batch (the
publisher of uc1_triggers.py). The follower therefore drains everything that is there in batches before it asks for end offsets; in rehearsal 2 it
took one message per loop turn and never got past the progress records to the first trigger (offset 240).
A step that fails because no broker answers (a Kafka restart, drill 1 of 8j) is written as {"kind": "error", ...} and the loop goes on.

  python /s/demo_follow.py --triggers p6.demo-T.triggers --wave p6.demo-T.waveform.chunks --catalog p6.demo-T.catalog.feed \
      --out /o/demo_T_follow.jsonl --marker /o/demo_T_follow.stop
"""
import argparse
import json
import os
import time
import uuid

SHOWN = ("trigger", "end_of_input")


def records(messages, now_ms: int) -> list:
    """The lines for a batch of messages (objects with value(), offset(), error()): every trigger and the end-of-input mark; progress and feature
    records are read and skipped."""
    out = []
    for m in messages:
        if m is None or m.error():
            continue
        try:
            value = json.loads(m.value())
        except (TypeError, ValueError):
            continue
        if isinstance(value, dict) and value.get("type") in SHOWN:
            out.append({"kind": "msg", "t_ms": now_ms, "offset": m.offset(), "value": value})
    return out


def guarded(step, write, what: str):
    """Runs one step of the loop. An exception (no broker answers, for example while Kafka restarts: drill 1 of 8j, where the follower ended at
    the first failed offset request) is written as {"kind": "error", "t_ms", "what", "error"} and the loop goes on; returns None then."""
    try:
        return step()
    except Exception as e:  # noqa: BLE001 - any client error; the consumer reconnects by itself
        write({"kind": "error", "t_ms": int(time.time() * 1000), "what": what, "error": f"{type(e).__name__}: {e}"[:300]})
        return None


def drain(consumer, write, batch: int = 500, timeout: float = 0.2, max_batches: int = 200) -> int:
    """Reads until nothing more is there (at most max_batches batches), writing the lines of each batch at once. Returns the messages read."""
    n = 0
    for _ in range(max_batches):
        msgs = consumer.consume(num_messages=batch, timeout=timeout)
        if not msgs:
            break
        n += len(msgs)
        for rec in records(msgs, int(time.time() * 1000)):
            write(rec)
    return n


def main():
    from confluent_kafka import OFFSET_BEGINNING, Consumer, TopicPartition
    from confluent_kafka.admin import AdminClient, OffsetSpec

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bootstrap", default="kafka:19092")
    ap.add_argument("--triggers", required=True)
    ap.add_argument("--wave", required=True)
    ap.add_argument("--catalog", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--marker", required=True)
    ap.add_argument("--offsets-every", type=float, default=2.0)
    ap.add_argument("--max-seconds", type=int, default=3600)
    a = ap.parse_args()
    for t in (a.triggers, a.wave, a.catalog):
        if not t.startswith("p6.demo-"):
            raise SystemExit(f"the follower reads demo topics (p6.demo-*) only, not {t}")
    c = Consumer({"bootstrap.servers": a.bootstrap, "group.id": f"demoview-{uuid.uuid4().hex[:8]}", "enable.auto.commit": False,
                  "auto.offset.reset": "earliest"})
    adm = AdminClient({"bootstrap.servers": a.bootstrap})
    end = time.time() + a.max_seconds
    parts = {}
    while time.time() < end and not os.path.exists(a.marker):
        md = c.list_topics(timeout=10).topics
        if all(t in md for t in (a.triggers, a.wave, a.catalog)):
            parts = {t: sorted(md[t].partitions) for t in (a.triggers, a.wave, a.catalog)}
            break
        time.sleep(1)
    if not parts:
        raise SystemExit("the demo topics did not appear")
    c.assign([TopicPartition(a.triggers, p, OFFSET_BEGINNING) for p in parts[a.triggers]])
    every = [TopicPartition(t, p) for t in (a.triggers, a.wave, a.catalog) for p in parts[t]]

    def end_offsets():
        # one request for all partitions of the three topics
        try:
            fut = adm.list_offsets({tp: OffsetSpec.latest() for tp in every}, request_timeout=5)
            got = {(tp.topic, tp.partition): f.result().offset for tp, f in fut.items()}
        except Exception:
            got = {(tp.topic, tp.partition): c.get_watermark_offsets(tp, timeout=5)[1] for tp in every}
        keys = (("wave", a.wave), ("catalog", a.catalog), ("triggers", a.triggers))
        rec = {key: sum(v for (t, _), v in got.items() if t == topic) for key, topic in keys}
        # per partition as well: demo-run.ps1 takes the warm-up targets from these (no Kafka tool JVM in the Kafka container)
        rec["partitions"] = {key: {str(p): v for (t, p), v in sorted(got.items()) if t == topic} for key, topic in keys}
        return rec

    last = 0.0
    with open(a.out, "a", encoding="utf-8", newline="\n") as f:
        def write(rec):
            f.write(json.dumps(rec) + "\n")
            f.flush()

        while time.time() < end and not os.path.exists(a.marker):
            guarded(lambda: drain(c, write), write, "read the trigger topic")
            now = time.time()
            if now - last >= a.offsets_every:
                last = now
                rec = guarded(end_offsets, write, "end offsets")
                if rec is not None:
                    write({"kind": "offsets", "t_ms": int(now * 1000), **rec})
                else:
                    time.sleep(1)
    c.close()


if __name__ == "__main__":
    main()
