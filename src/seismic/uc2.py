"""UC2 core (course section 4): station triggers -> event candidates -> catalog matching and candidate lifecycle.

Pure Python without Spark. One Uc2 object holds the whole state; every input message goes through feed(), which returns
the output records it caused. Messages are those of two topics:

  triggers  {"type": "trigger", "seed_id", "kind", "trigger_event_ms"}     (only TRIGGER_ON is used)
            {"type": "progress", "partition", "clock_ms", "lateness_ms"}   UC1 partition clock, after its triggers
            {"type": "end_of_input"}
  catalog   {"type": "publication", "event_id", "version", "available_at_ms", "origin_ms", "lat", "lon"}
            {"type": "heartbeat", "event_ms"} / {"type": "slot_tick", "slot_ms"}   (reference catalog producer)

Each topic must be fed in its own order; how the two are interleaved does not change a candidate's rows.

Event time:
  - Trigger frontier F = min over UC1 partitions of clock - (lateness + one chunk). UC1 releases a chunk once its end plus
    the lateness is behind the partition clock, so on input without extra delay every later trigger is newer than F.
  - Association uses F only: triggers are processed in (time, seed_id) order up to F.
  - Matching merges publications (at available_at), closed candidates (first trigger + association window) and the 24 h
    deadlines in time order, up to but excluding min(F, catalog clock). A version is therefore never used before it was
    available, however far the catalog has been read ahead.

Association: a trigger joins an open candidate (inside its window, within the radius of its first station); a retrigger of
a member is absorbed. Otherwise it waits as a possible first trigger, and the oldest waiting one that has three stations
becomes a candidate. A waiting trigger whose window passes is dropped alone. Groups below three stations are not written.

Matching is the reference rule (one-to-one, greedy by score, ties by event_id then candidate_id), recomputed on the
connected component of eligible pairs that a publication or a new candidate touches, which gives the greedy result over
everything seen so far."""
import bisect
import csv
import hashlib
import json
from collections import deque
from dataclasses import dataclass

from seismohelpers import distance_km
from seismohelpers.io import CHUNK_MS

STATE_VERSION = 1
END_OF_TIME = 1 << 62

PRELIMINARY, CONFIRMED, PENDING_VALIDATION = "PRELIMINARY", "CONFIRMED", "PENDING_VALIDATION"
UNMATCHED, MATCHED, REVISED, DISCARDED = "UNMATCHED", "MATCHED", "REVISED", "DISCARDED"
CANDIDATE, LATE_TRIGGER = "candidate", "late_trigger"


@dataclass(frozen=True)
class Params:
    window_ms: int
    radius_km: float
    preliminary_stations: int
    confirmed_stations: int
    match_window_ms: int
    match_radius_km: float
    unmatched_after_ms: int
    retention_ms: int
    dedupe_horizon_ms: int

    @classmethod
    def from_rules(cls, raw: dict) -> "Params":
        r = raw["uc2"]
        p = cls(int(r["window_ms"]), float(r["radius_km"]), int(r["preliminary_stations"]), int(r["confirmed_stations"]),
                int(r["match_window_ms"]), float(r["match_radius_km"]), int(r["unmatched_after_ms"]),
                int(r["candidate_retention_ms"]), int(r["dedupe_horizon_ms"]))
        if not 1 <= p.preliminary_stations <= p.confirmed_stations:
            raise ValueError("uc2: preliminary_stations must not exceed confirmed_stations")
        if p.retention_ms <= p.unmatched_after_ms:
            raise ValueError("uc2: candidate_retention_ms must exceed unmatched_after_ms")
        return p


def load_stations(stations_csv: str) -> dict:
    """seed_id -> (lat, lon) from data/stations.csv of the course package."""
    with open(stations_csv, encoding="utf-8") as f:
        return {r["seed_id"]: (float(r["lat"]), float(r["lon"])) for r in csv.DictReader(f)}


def candidate_id(first_trigger_ms: int, first_seed_id: str) -> str:
    return hashlib.sha1(f"{first_seed_id}|{first_trigger_ms}".encode()).hexdigest()[:16]


class Uc2:
    # fields of the stored state; the two indexes are rebuilt from them
    FIELDS = ("lateness_ms", "catalog_clock", "eos", "done_f", "swept_to", "waiting", "seen", "anchors", "open",
              "cands", "events")
    QUEUES = ("pubs", "to_enter", "to_expire")

    def __init__(self, params: Params, stations: dict, partitions: int):
        self.params = params
        self.stations = stations
        self.partitions = partitions
        self.clocks = {}          # UC1 partition -> clock_ms
        self.lateness_ms = 0
        self.catalog_clock = None
        self.eos = False
        self.done_f = None        # frontier up to which triggers have been processed
        self.swept_to = 0         # origins below this have been checked for pruning
        self.waiting = []         # [time, seed_id] above the frontier, sorted
        self.seen = []            # [time, seed_id] of the last dedupe horizon, sorted
        self.anchors = []         # processed triggers that belong to no candidate yet
        self.open = []            # candidates whose association window is open
        self.cands = {}           # candidate_id -> closed candidate that can be matched
        self.events = {}          # event_id -> [version, origin_ms, lat, lon]
        self.pubs = deque()       # [available_at, event_id, version, origin_ms, lat, lon] not yet applied
        self.to_enter = deque()   # candidate_ids waiting to enter matching, in close order
        self.to_expire = deque()  # candidate_ids whose 24 h deadline is ahead, in the same order
        self._index()

    def _stale_ms(self) -> int:
        """An origin this far behind the matching time can only pair with a candidate that is already closed."""
        return self.params.window_ms + self.params.match_window_ms + 15_000

    def _index(self):
        self.cand_index = sorted((c["t0"], cid) for cid, c in self.cands.items())
        self.event_index = sorted((e[1], eid) for eid, e in self.events.items())
        self._near_station = {}

    # ------------------------------------------------------------- state
    def dump(self) -> str:
        state = {k: getattr(self, k) for k in self.FIELDS}
        state.update({k: list(getattr(self, k)) for k in self.QUEUES})
        state.update({"v": STATE_VERSION, "clocks": self.clocks})
        return json.dumps(state, separators=(",", ":"))

    @classmethod
    def load(cls, text: str, params: Params, stations: dict, partitions: int) -> "Uc2":
        raw = json.loads(text)
        if raw["v"] != STATE_VERSION:
            raise ValueError(f"state version {raw['v']} is not {STATE_VERSION}: start from a new checkpoint")
        u = cls(params, stations, partitions)
        for k in cls.FIELDS:
            setattr(u, k, raw[k])
        for k in cls.QUEUES:
            setattr(u, k, deque(raw[k]))
        u.clocks = {int(k): v for k, v in raw["clocks"].items()}
        u._index()
        return u

    # ------------------------------------------------------------- input
    def feed(self, m: dict) -> list:
        out = []
        kind = m["type"]
        if kind == "trigger":
            if m["kind"] != "TRIGGER_ON":
                return out
            self._trigger(int(m["trigger_event_ms"]), m["seed_id"], out)
        elif kind == "progress":
            p = int(m["partition"])
            if not 0 <= p < self.partitions:
                raise ValueError(f"progress of partition {p}, expected 0..{self.partitions - 1}")
            self.clocks[p] = max(self.clocks.get(p, 0), int(m["clock_ms"]))
            self.lateness_ms = max(self.lateness_ms, int(m["lateness_ms"]))
        elif kind == "publication":
            self._catalog_time(int(m["available_at_ms"]))
            self.pubs.append([int(m["available_at_ms"]), str(m["event_id"]), int(m["version"]), int(m["origin_ms"]),
                              float(m["lat"]), float(m["lon"])])
        elif kind == "heartbeat":
            self._catalog_time(int(m["event_ms"]))
        elif kind == "slot_tick":
            self._catalog_time(int(m["slot_ms"]))
        elif kind == "end_of_input":
            self.eos = True
        else:
            raise ValueError(f"unknown message type {kind!r}")
        self._advance(out)
        return out

    def _catalog_time(self, t: int):
        if self.catalog_clock is not None and t < self.catalog_clock:
            raise ValueError(f"catalog message at {t} after {self.catalog_clock}: the feed is ordered by available_at")
        self.catalog_clock = t

    def _trigger(self, t: int, seed_id: str, out: list):
        if seed_id not in self.stations:
            raise KeyError(f"{seed_id}: not in stations.csv")
        key = [t, seed_id]
        i = bisect.bisect_left(self.seen, key)
        if i < len(self.seen) and self.seen[i] == key:
            return  # repeated message of an at-least-once publisher
        self.seen.insert(i, key)
        if self.done_f is not None and t <= self.done_f:
            out.append({"record_type": LATE_TRIGGER, "seed_id": seed_id, "trigger_event_ms": t,
                        "frontier_ms": min(self.done_f, END_OF_TIME)})
            return
        bisect.insort(self.waiting, key)

    # ------------------------------------------------------------- engine
    def frontier(self):
        if self.eos:
            return END_OF_TIME
        if len(self.clocks) < self.partitions:
            return None
        return min(self.clocks.values()) - (self.lateness_ms + CHUNK_MS)

    def _advance(self, out: list):
        f = self.frontier()
        if f is None:
            return
        if self.done_f is None or f > self.done_f:
            self._associate(f, out)
        self._match(f, out)

    # ------------------------------------------------------------- association
    def _associate(self, f: int, out: list):
        n = bisect.bisect_left(self.waiting, [f + 1])
        due, self.waiting = self.waiting[:n], self.waiting[n:]
        for t, seed_id in due:
            self._close(lambda c: c["t0"] + self.params.window_ms < t, out)
            self._place(t, seed_id, out)
        # everything up to f has been processed: windows that end at or before f are complete
        self._close(lambda c: c["t0"] + self.params.window_ms <= f, out)
        self.anchors = [a for a in self.anchors if a[0] + self.params.window_ms > f]
        self.done_f = f
        del self.seen[:bisect.bisect_left(self.seen, [min(f, self._newest_seen()) - self.params.dedupe_horizon_ms])]

    def _newest_seen(self) -> int:
        return self.seen[-1][0] if self.seen else 0

    def _within(self, seed_a: str, seed_b: str) -> bool:
        return distance_km(*self.stations[seed_a], *self.stations[seed_b]) <= self.params.radius_km

    def _place(self, t: int, seed_id: str, out: list):
        p = self.params
        reach = [c for c in self.open if t - c["t0"] <= p.window_ms and self._within(c["stations"][0], seed_id)]
        for c in reach:
            if seed_id not in c["stations"]:
                c["stations"].append(seed_id)
                if len(c["stations"]) == p.confirmed_stations:
                    self._emit(c, CONFIRMED, t, out)
                return
        if reach:
            return  # a member triggering again inside the window
        self.anchors = [a for a in self.anchors if t - a[0] <= p.window_ms]
        self.anchors.append([t, seed_id])
        for i, (first_t, first_seed) in enumerate(self.anchors):
            group = []
            for t2, seed2 in self.anchors[i:]:
                if t2 - first_t <= p.window_ms and seed2 not in group and self._within(first_seed, seed2):
                    group.append(seed2)
            if len(group) >= p.preliminary_stations:
                c = {"id": candidate_id(first_t, first_seed), "t0": first_t, "stations": group}
                self.anchors = [a for a in self.anchors
                                if not (a[1] in group and first_t <= a[0] <= first_t + p.window_ms)]
                self.open.append(c)
                self._emit(c, PRELIMINARY, t, out)
                if len(group) >= p.confirmed_stations:
                    self._emit(c, CONFIRMED, t, out)
                return

    def _close(self, expired, out: list):
        done = sorted((c for c in self.open if expired(c)), key=lambda c: (c["t0"], c["id"]))
        for c in done:
            self.open.remove(c)
            at = c["t0"] + self.params.window_ms
            if len(c["stations"]) < self.params.confirmed_stations:
                self._emit(c, DISCARDED, at, out)
                continue
            self._emit(c, PENDING_VALIDATION, at, out)
            self.cands[c["id"]] = {"t0": c["t0"], "stations": c["stations"], "state": PENDING_VALIDATION,
                                   "entered": False, "match": None, "had_match": False}
            bisect.insort(self.cand_index, (c["t0"], c["id"]))
            self.to_enter.append(c["id"])
            self.to_expire.append(c["id"])

    def _emit(self, c: dict, state: str, at: int, out: list, cid: str = None):
        match = c.get("match")
        out.append({"record_type": CANDIDATE, "candidate_id": cid or c["id"], "state": state, "state_event_ms": at,
                    "first_trigger_event_ms": c["t0"], "stations": list(c["stations"]),
                    "catalog_event_id": match[0] if match else None, "catalog_version": match[1] if match else None})

    # ------------------------------------------------------------- matching
    def _match(self, f: int, out: list):
        if self.catalog_clock is None:
            return
        limit = min(f, self.catalog_clock)
        while True:
            times = []
            if self.pubs:
                times.append(self.pubs[0][0])
            if self.to_enter:
                times.append(self.cands[self.to_enter[0]]["t0"] + self.params.window_ms)
            if self.to_expire:
                times.append(self.cands[self.to_expire[0]]["t0"] + self.params.unmatched_after_ms)
            if not times or min(times) >= limit:
                return
            self._step(min(times), out)

    def _step(self, now: int, out: list):
        """Everything that happens at one instant of event time, then the net change of every candidate touched."""
        p = self.params
        events, cands = set(), set()
        while self.pubs and self.pubs[0][0] == now:
            self._apply(self.pubs.popleft(), now, events, cands)
        while self.to_enter and self.cands[self.to_enter[0]]["t0"] + p.window_ms == now:
            cid = self.to_enter.popleft()
            self.cands[cid]["entered"] = True
            cands.add(cid)
        if events or cands:
            for cid, new in sorted(self._rematch(events, cands).items(), key=lambda x: (self.cands[x[0]]["t0"], x[0])):
                c = self.cands[cid]
                c["match"] = new
                if new:
                    c["state"] = REVISED if c["had_match"] else MATCHED
                    c["had_match"] = True
                else:  # retracted without a replacement
                    c["state"] = UNMATCHED if now >= c["t0"] + p.unmatched_after_ms else PENDING_VALIDATION
                self._emit(c, c["state"], now, out, cid)
        while self.to_expire and self.cands[self.to_expire[0]]["t0"] + p.unmatched_after_ms == now:
            cid = self.to_expire.popleft()
            c = self.cands[cid]
            if not c["match"] and c["state"] != UNMATCHED:
                c["state"] = UNMATCHED
                self._emit(c, UNMATCHED, now, out, cid)
        self._prune(now)

    def _apply(self, pub: list, now: int, events: set, cands: set):
        _, eid, version, origin, lat, lon = pub
        old = self.events.get(eid)
        if old is not None:
            if version <= old[0]:
                return
            cands.update(self._candidates_near(eid))  # partners of the old location may lose the event
            self.event_index.remove((old[1], eid))
        else:
            if not self._near_any_station(lat, lon):
                return
            if origin < now - self._stale_ms() and not self._candidates_in(origin):
                return
        self.events[eid] = [version, origin, lat, lon]
        bisect.insort(self.event_index, (origin, eid))
        events.add(eid)

    def _near_any_station(self, lat: float, lon: float) -> bool:
        key = (lat, lon)
        if key not in self._near_station:
            self._near_station[key] = any(distance_km(a, b, lat, lon) <= self.params.match_radius_km
                                          for a, b in self.stations.values())
        return self._near_station[key]

    def _candidates_in(self, origin: int) -> list:
        """Candidates whose first trigger lies in the match window after an origin time."""
        lo = bisect.bisect_left(self.cand_index, (origin,))
        hi = bisect.bisect_left(self.cand_index, (origin + self.params.match_window_ms + 1,))
        return [cid for _, cid in self.cand_index[lo:hi]]

    def score(self, cid: str, eid: str):
        """The reference pairing score, or None when the two cannot pair."""
        c, (_, origin, lat, lon) = self.cands[cid], self.events[eid]
        dt = c["t0"] - origin
        if not 0 <= dt <= self.params.match_window_ms:
            return None
        d = distance_km(*self.stations[c["stations"][0]], lat, lon)
        if d > self.params.match_radius_km:
            return None
        return dt / self.params.match_window_ms + d / self.params.match_radius_km

    def _candidates_near(self, eid: str) -> list:
        return [cid for cid in self._candidates_in(self.events[eid][1])
                if self.cands[cid]["entered"] and self.score(cid, eid) is not None]

    def _events_near(self, cid: str) -> list:
        """(score, event_id) of every event the candidate can pair with."""
        t0 = self.cands[cid]["t0"]
        lo = bisect.bisect_left(self.event_index, (t0 - self.params.match_window_ms,))
        hi = bisect.bisect_left(self.event_index, (t0 + 1,))
        scored = ((self.score(cid, eid), eid) for _, eid in self.event_index[lo:hi])
        return [(s, eid) for s, eid in scored if s is not None]

    def _rematch(self, events: set, cands: set) -> dict:
        """Greedy one-to-one over the connected component(s) of the touched nodes; returns the matches that changed."""
        comp_e, comp_c, pairs = set(), set(), []
        todo = [("e", e) for e in events] + [("c", c) for c in cands]
        while todo:
            side, key = todo.pop()
            seen = comp_e if side == "e" else comp_c
            if key in seen:
                continue
            seen.add(key)
            if side == "e":
                todo += [("c", c) for c in self._candidates_near(key)]
            else:
                for s, e in self._events_near(key):
                    pairs.append((s, e, key))
                    todo.append(("e", e))
        used_e, new = set(), {}
        for _, e, c in sorted(pairs):
            if e not in used_e and c not in new:
                used_e.add(e)
                new[c] = [e, self.events[e][0]]
        return {c: new.get(c) for c in comp_c if new.get(c) != self.cands[c]["match"]}

    def _prune(self, now: int):
        bound = now - self._stale_ms()
        if bound > self.swept_to:
            lo = bisect.bisect_left(self.event_index, (self.swept_to,))
            hi = bisect.bisect_left(self.event_index, (bound,))
            for origin, eid in self.event_index[lo:hi]:
                if not self._candidates_in(origin):
                    self.event_index.remove((origin, eid))
                    del self.events[eid]
            self.swept_to = bound
        while self.cand_index and self.cand_index[0][0] < now - self.params.retention_ms:
            _, cid = self.cand_index.pop(0)
            del self.cands[cid]
