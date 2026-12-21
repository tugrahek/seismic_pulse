"""Runs one of the course reference producers against a SCRATCH topic.

The reference producers hard-code their topic names, and a repeated run appends duplicates. The real topics
(seis.waveform.chunks, seis.catalog.feed) must stay the clean replay set (course section 3.3), so this wrapper imports
the unmodified course producer, replaces its TOPIC constant and refuses any topic that is not named p1.*, p2.*, p3.*, p5.* or p6.*.

  python run_producer.py waveform p1.seis.waveform.chunks --bootstrap kafka:19092 --stations dev --start ... --end ...
  python run_producer.py catalog  p1.seis.catalog.feed     --bootstrap kafka:19092 --start ... --end ...
Everything after the topic is passed to the producer unchanged (use --out FILE for a dry run without Kafka), except the flag --tiebreak of the waveform producer
(Phase 8d4, day 2019-07-15): it is removed and installs the tiebreak of waveform_tiebreak.py (a counter after (send time, start, seed) in the heap, so that two
duplicate chunks never compare their dicts). Without the flag the course producer runs exactly as before.
"""
import importlib
import os
import sys

ASSETS_PRODUCERS = "/assets/producers"
REAL_TOPICS = {"seis.waveform.chunks", "seis.catalog.feed"}


def main():
    if len(sys.argv) < 3 or sys.argv[1] not in ("waveform", "catalog"):
        raise SystemExit(__doc__)
    kind, topic, rest = sys.argv[1], sys.argv[2], sys.argv[3:]
    if topic in REAL_TOPICS or not topic.startswith(("p1.", "p2.", "p3.", "p5.", "p6.")):
        raise SystemExit(f"refusing topic '{topic}': only scratch topics named p1.*, p2.*, p3.*, p5.* or p6.* are written")
    sys.path.insert(0, ASSETS_PRODUCERS)
    producer = importlib.import_module(f"{kind}_producer")
    if "--tiebreak" in rest:
        if kind != "waveform":
            raise SystemExit("--tiebreak is for the waveform producer only")
        rest = [x for x in rest if x != "--tiebreak"]
        sys.path.append(os.path.dirname(os.path.abspath(__file__)))
        import waveform_tiebreak
        waveform_tiebreak.install(producer)
    producer.TOPIC = topic  # main() reads this module global when it creates the Sink
    sys.argv = [f"{kind}_producer.py", *rest]
    producer.main()


if __name__ == "__main__":
    main()
