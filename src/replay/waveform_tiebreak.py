"""Tiebreak for the course waveform producer (Phase 8d4, day 2019-07-15 only).

The course producer keeps the chunks that are due later in a heap of tuples (send_event_ms, start, seed, chunk). When two chunks of a station have the same
send time and the same start (a duplicated chunk in a source file: CI.CLC..HHZ, 2019-07-15, 14 starts between 20:07:49 and 20:08:02) the tuple comparison reaches the
two chunk dicts and raises `TypeError: '<' not supported between instances of 'dict' and 'dict'` (B3, tag h, 3,491,754 of 4,204,448 messages).

The course file is a read-only asset and is not copied or edited. This module replaces the `heapq` name inside the imported course module with a small adapter: a
push stores (send_event_ms, start, seed, seq, chunk) with a counter `seq` that only increases, a pop gives back the (send_event_ms, start, seed, chunk) the course
code expects. Chunks that differ in (send_event_ms, start, seed) are ordered exactly as before (the comparison never reaches `seq`); chunks that tie are sent in the order
they were pushed, which is the order of the source file. Topic, key, value, timestamp, partition, heartbeats and pacing are the course code's own: the Sink, Pacer,
`hour_chunks` and `main` are not touched, and all duplicates are sent (the day keeps its expected 4,204,448 messages).

Used by run_producer.py with the flag --tiebreak (waveform only); scripts/p7g.ps1 passes it only when the driver was given -Tiebreak for the day.
"""
import heapq
import itertools


class TiebreakHeapq:
    """The part of the heapq module that the course producer calls (heappush, heappop), with a counter before the chunk dict."""

    def __init__(self):
        self._seq = itertools.count()

    def heappush(self, heap, item):
        due, start, seed, chunk = item
        heapq.heappush(heap, (due, start, seed, next(self._seq), chunk))

    def heappop(self, heap):
        due, start, seed, _seq, chunk = heapq.heappop(heap)
        return due, start, seed, chunk


def install(producer):
    """Replaces the `heapq` name of the imported course module `waveform_producer` (a fresh counter per call) and returns the module."""
    if not hasattr(producer, "heapq"):
        raise RuntimeError("the course producer has no 'heapq' name: its code changed, the tiebreak is not installed")
    producer.heapq = TiebreakHeapq()
    return producer
