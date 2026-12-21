"""Offline check of the tiebreak waveform producer (Phase 8d4/8d5): one whole day of the 40 stations through the course producer or the tiebreak producer, with a
sink that hashes every message instead of writing to Kafka. Needs ObsPy, so it runs in the Linux replay image (scripts/replay.ps1 check_tiebreak ...).

  python check_tiebreak.py --day 2019-07-14 --mode course|tiebreak [--speed max]

The sink is the course `Sink` with `send` replaced: it counts the message and updates a SHA-256 over (key, timestamp, partition, value bytes as the Kafka path
serializes them, json.dumps(value)) in send order; heartbeats go through the course `Sink.heartbeat`, so they are in the hash. Prints one JSON line:
{day, mode, messages, chunks, heartbeats, sha256, duplicate_chunk_pairs, error}. `error` is the exception text when the producer stopped (the course producer on 2019-07-15).
"""
import argparse
import hashlib
import importlib.util
import json
import os
import sys
import traceback

ASSETS = os.environ.get("ASSETS", "/assets")
CACHE = os.environ.get("CACHE", "/cache")


def load_course_producer():
    sys.path.insert(0, os.path.join(ASSETS, "producers"))
    spec = importlib.util.spec_from_file_location("waveform_producer_check", os.path.join(ASSETS, "producers", "waveform_producer.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--day", required=True)
    ap.add_argument("--mode", required=True, choices=("course", "tiebreak"))
    a = ap.parse_args()
    producer = load_course_producer()
    if a.mode == "tiebreak":
        sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
        import waveform_tiebreak
        waveform_tiebreak.install(producer)
    h = hashlib.sha256()
    seen = {}
    counts = {"chunks": 0, "heartbeats": 0}
    base = producer.Sink

    class HashSink(base):
        def send(self, key, value, ts_ms, partition=None):
            self.n += 1
            h.update(f"{key}\x00{ts_ms}\x00{partition}\x00".encode() + json.dumps(value).encode() + b"\n")
            if key is None:
                counts["heartbeats"] += 1
            else:
                counts["chunks"] += 1
                k = (key, value["start_event_ms"])
                seen[k] = seen.get(k, 0) + 1

    producer.Sink = HashSink
    end = f"{a.day}T00:00:00Z"
    from datetime import date, timedelta
    nxt = (date.fromisoformat(a.day) + timedelta(days=1)).isoformat() + "T00:00:00Z"
    sys.argv = ["waveform_producer.py", "--stations", "all", "--start", end, "--end", nxt, "--speed", "max", "--wall-zero", "0",
                "--data-dir", CACHE, "--out", os.devnull, "--log", os.devnull, "--assets", os.path.join(ASSETS, "data")]
    error = None
    sink_holder = {}
    orig_init = HashSink.__init__

    def init(self, *args, **kw):
        orig_init(self, *args, **kw)
        sink_holder["sink"] = self
    HashSink.__init__ = init
    try:
        producer.main()
    except Exception as e:  # the course producer stops with a TypeError on a tie of two chunks
        error = f"{type(e).__name__}: {e}"
        traceback.print_exc(file=sys.stderr)
    n = sink_holder["sink"].n if "sink" in sink_holder else 0
    print(json.dumps({"day": a.day, "mode": a.mode, "messages": n, "chunks": counts["chunks"], "heartbeats": counts["heartbeats"], "sha256": h.hexdigest(),
                      "duplicate_chunk_pairs": sum(1 for v in seen.values() if v > 1), "error": error}))
    return 0 if error is None else 1


if __name__ == "__main__":
    sys.exit(main())
