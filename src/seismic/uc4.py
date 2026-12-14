"""UC4 core (course section 4, "UC4 -- Experimental early magnitude and alert latency"): P-wave features at every station
trigger, and one magnitude estimate per PRELIMINARY candidate. Pure Python without Spark.

Two parts, both fed one message at a time:

FeatureTracker (inside UC1, behind a flag). For every TRIGGER_ON it collects the raw velocity of the window that starts at the
trigger sample (3 s = 300 samples at 100 Hz, course: "the first 3 s of P wave ... each from its own trigger") and applies the
course helper dsp.pd_tauc to it: Pd in metres, tau_c in seconds. The velocity is the counts of the chunks divided by the station
sensitivity (dsp.counts_to_velocity), not the band-passed signal of the STA/LTA. It emits one 'features' record per trigger:
status 'ok' with pd and tau_c, or an invalid status with both None; a number is never produced for a window that is not
complete and contiguous:
  gap         a chunk is missing inside the window (also a gap of less than the UC1 reset gap, where UC1 itself keeps filtering)
  incomplete  the window did not complete within incomplete_after_ms of event time after its end (the channel went silent)
  flat        a constant window: Pd is 0 or tau_c is undefined
Wall clock fields come from the caller (wall_ms of UC1's chunk() call, None in tests that do not need them):
  third_chunk_arrival_wall_ms  when the chunk that holds the trigger sample arrived
  ready_wall_ms                when the chunk that completes the 3 s window arrived (the same chunk when it holds all of it)

Uc4. Joins the PRELIMINARY candidates of UC2 with the features of their first three stations and scores them:
  trigger           {"type": "trigger", "seed_id", "kind", "trigger_event_ms"}     only TRIGGER_ON is used
  trigger_features  {"type": "trigger_features", "seed_id", "trigger_event_ms", "status", "pd", "tauc", wall fields}
  candidate         a candidate record of UC2 (record_type "candidate"); only state PRELIMINARY is used
  frontier          {"type": "frontier", "frontier_ms"}   UC2's frontier: no later candidate has a first trigger before it
                                                          minus the association window; the state is pruned with it
  end_of_input
Station i of a candidate is the trigger UC2 used for it: the candidate message carries "members" ([[seed_id, trigger_ms], ...] from
uc4_groups.GroupTracingUc2, which notes the group UC2 builds). Without that key (a plain uc2.Uc2, a candidate read from a table) the join falls back to
the first TRIGGER_ON of the station in [first trigger, state_event_ms] (state_event_ms of a PRELIMINARY row is the trigger that completed
the group of three), the rule of 6a; it differs from UC2 when UC2 had used the earlier trigger of a station for another candidate.
The candidate waits until the features of all three triggers are known (valid or not); how the messages interleave
changes when a row appears, never what it holds. Each PRELIMINARY candidate ends in exactly one row: a 'prediction' (with a model),
or 'unscored' with a reason. A 'uc4_features' record (the training row and the audit of every prediction) is written for every
candidate whose three windows are valid, with or without a model.

Feature definitions (course): mean_log_pd = mean of log10(Pd) over the three stations, mean_tauc = mean of tau_c, mean_log_dist =
mean of log10(1 + d) with d the distance in km from the first station to stations 2 and 3."""
import bisect
import json
import math
from dataclasses import dataclass

from seismohelpers import distance_km, dsp

from . import mlplatform

STATE_VERSION = 1
SAMPLE_MS = 10
FEATURES, PREDICTION, UNSCORED, TRAINING_ROW = "features", "prediction", "unscored", "uc4_features"
OK, GAP, INCOMPLETE, FLAT = "ok", "gap", "incomplete", "flat"
FEATURE_NAMES = ("mean_log_pd", "mean_tauc", "mean_log_dist")
MODEL_NAME = "eew_magnitude"


@dataclass(frozen=True)
class FeatureParams:
    window_ms: int = 3000
    incomplete_after_ms: int = 60_000

    @property
    def samples(self) -> int:
        return self.window_ms // SAMPLE_MS


@dataclass(frozen=True)
class Params:
    window_ms: int
    stations: int
    alert_magnitude: float
    incomplete_after_ms: int
    association_window_ms: int
    margin_ms: int
    event_time: str
    model_name: str

    @classmethod
    def from_config(cls, raw: dict, association_window_ms: int = 15_000) -> "Params":
        """From the 'uc4' section of conf/uc4.<rule_version>.json (association_window_ms: uc2.window_ms of the rule file)."""
        r = raw["uc4"]
        p = cls(int(r["window_ms"]), int(r["stations"]), float(r["alert_magnitude"]), int(r["incomplete_after_ms"]),
                int(association_window_ms), int(r["margin_ms"]), str(r["event_time"]), str(r["model_name"]))
        if p.window_ms <= 0 or p.window_ms % SAMPLE_MS:
            raise ValueError("uc4.window_ms must be a positive multiple of 10 ms")
        if p.stations != 3:
            raise ValueError("uc4.stations: the course features are defined over the first three stations")
        if p.event_time not in ("first_trigger", "ready"):
            raise ValueError("uc4.event_time must be 'first_trigger' or 'ready'")
        return p

    @property
    def feature_params(self) -> FeatureParams:
        return FeatureParams(self.window_ms, self.incomplete_after_ms)


# ------------------------------------------------------------------------------------------------ features at the trigger
class FeatureTracker:
    """The pending P-wave windows of one UC1 partition. All state is JSON values (to_state / from_state)."""

    def __init__(self, params: FeatureParams = FeatureParams()):
        self.params = params
        self.windows = {}   # seed_id -> pending windows, in trigger order: {"t", "v" (velocity so far), "third" (wall or None)}
        self.arrivals = {}  # "seed_id|start_ms" -> wall_ms of a chunk that is buffered and not yet released

    # ------------------------------------------------------------- state
    def to_state(self) -> dict:
        return {"windows": self.windows, "arrivals": self.arrivals}

    @classmethod
    def from_state(cls, params: FeatureParams, state: dict) -> "FeatureTracker":
        tracker = cls(params)
        tracker.windows = {seed: [dict(w) for w in ws] for seed, ws in state["windows"].items()}
        tracker.arrivals = dict(state["arrivals"])
        return tracker

    def pending(self) -> int:
        return sum(len(ws) for ws in self.windows.values())

    # ------------------------------------------------------------- input
    def arrived(self, seed_id: str, start_ms: int, wall_ms) -> None:
        """A chunk was accepted into the reorder buffer (not a duplicate, not too late)."""
        if wall_ms is not None:
            self.arrivals[f"{seed_id}|{start_ms}"] = int(wall_ms)

    def release(self, seed_id: str, start_ms: int, velocity: list, on_indexes, discontinuity: bool, out: list) -> None:
        """A chunk was released into the filter. velocity: its samples in m/s; on_indexes: sample indexes of its TRIGGER_ONs;
        discontinuity: the chunk does not start where the previous released chunk of the channel ended."""
        arrival = self.arrivals.pop(f"{seed_id}|{start_ms}", None)
        need = self.params.samples
        pending = self.windows.pop(seed_id, [])
        if discontinuity:
            for w in pending:
                out.append(self._record(seed_id, w, GAP))
            pending = []
        else:
            still = []
            for w in pending:
                w["v"].extend(velocity[:need - len(w["v"])])
                if len(w["v"]) == need:
                    out.append(self._finish(seed_id, w, arrival))
                else:
                    still.append(w)
            pending = still
        for i in on_indexes:
            w = {"t": start_ms + i * SAMPLE_MS, "v": list(velocity[i:i + need]), "third": arrival}
            if len(w["v"]) == need:
                out.append(self._finish(seed_id, w, arrival))
            else:
                pending.append(w)
        if pending:
            self.windows[seed_id] = pending

    def expire(self, clock_ms: int, out: list) -> None:
        """Windows whose data never came: event time is past their end by incomplete_after_ms."""
        limit = self.params.window_ms + self.params.incomplete_after_ms
        for seed_id in sorted(self.windows):
            keep = []
            for w in self.windows[seed_id]:
                if w["t"] + limit <= clock_ms:
                    out.append(self._record(seed_id, w, INCOMPLETE))
                else:
                    keep.append(w)
            if keep:
                self.windows[seed_id] = keep
            else:
                del self.windows[seed_id]

    # ------------------------------------------------------------- output
    @staticmethod
    def _record(seed_id: str, w: dict, status: str, pd=None, tauc=None, ready=None) -> dict:
        return {"record_type": FEATURES, "seed_id": seed_id, "trigger_event_ms": w["t"], "status": status, "pd": pd,
                "tauc": tauc, "third_chunk_arrival_wall_ms": w["third"], "ready_wall_ms": ready}

    def _finish(self, seed_id: str, w: dict, ready) -> dict:
        pd, tauc = dsp.pd_tauc(w["v"])
        if not (pd > 0.0 and math.isfinite(tauc) and tauc > 0.0):
            return self._record(seed_id, w, FLAT)
        return self._record(seed_id, w, OK, pd, tauc, ready)


# ------------------------------------------------------------------------------------------------ the join and the estimate
def window_features(stations: dict, members: list, pd: list, tauc: list) -> dict:
    """The course features of three stations (SEED ids in trigger order) from their Pd (m) and tau_c (s)."""
    first = stations[members[0]]
    log_dist = [math.log10(1.0 + distance_km(*first, *stations[s])) for s in members[1:3]]
    return {"mean_log_pd": sum(math.log10(x) for x in pd) / 3.0, "mean_tauc": sum(tauc) / 3.0,
            "mean_log_dist": sum(log_dist) / 2.0}


class Uc4:
    FIELDS = ("ons", "feats", "waiting", "done", "frontier")

    def __init__(self, params: Params, stations: dict, model: dict = None):
        self.params = params
        self.stations = stations
        self.model = mlplatform.validate(model) if model is not None else None
        self.ons = {}       # seed_id -> sorted TRIGGER_ON times
        self.feats = {}     # "seed_id|t" -> features record (without record_type)
        self.waiting = {}   # candidate_id -> {"t0", "t3", "stations", "keys"}
        self.done = {}      # candidate_id -> first trigger time, of candidates that already ended in a row
        self.frontier = None
        self._index()

    def _index(self):
        self.by_key = {}
        for cid, c in self.waiting.items():
            for key in c["keys"]:
                self.by_key.setdefault(key, []).append(cid)

    # ------------------------------------------------------------- state
    def dump(self) -> str:
        state = {k: getattr(self, k) for k in self.FIELDS}
        state["v"] = STATE_VERSION
        return json.dumps(state, separators=(",", ":"))

    @classmethod
    def load(cls, text: str, params: Params, stations: dict, model: dict = None) -> "Uc4":
        raw = json.loads(text)
        if raw["v"] != STATE_VERSION:
            raise ValueError(f"state version {raw['v']} is not {STATE_VERSION}: start from a new checkpoint")
        u = cls(params, stations, model)
        for k in cls.FIELDS:
            setattr(u, k, raw[k])
        u._index()
        return u

    # ------------------------------------------------------------- input
    def feed(self, m: dict, wall_ms=None) -> list:
        kind = m.get("type", m.get("record_type"))
        if kind == "trigger":
            if m["kind"] == "TRIGGER_ON":
                times = self.ons.setdefault(m["seed_id"], [])
                i = bisect.bisect_left(times, int(m["trigger_event_ms"]))
                if i == len(times) or times[i] != int(m["trigger_event_ms"]):
                    times.insert(i, int(m["trigger_event_ms"]))
            return []
        if kind == "trigger_features":
            return self._features(m, wall_ms)
        if kind == "candidate":
            return self._candidate(m, wall_ms)
        if kind == "frontier":
            return self.advance(int(m["frontier_ms"]), wall_ms)
        if kind == "end_of_input":
            return self.end(wall_ms)
        return []

    @staticmethod
    def key(seed_id: str, t: int) -> str:
        return f"{seed_id}|{int(t)}"

    def _features(self, m: dict, wall_ms) -> list:
        key = self.key(m["seed_id"], m["trigger_event_ms"])
        if key in self.feats:
            return []  # repeated message of an at-least-once publisher
        self.feats[key] = {k: m.get(k) for k in ("status", "pd", "tauc", "third_chunk_arrival_wall_ms", "ready_wall_ms")}
        out = []
        for cid in sorted(self.by_key.get(key, ())):
            if cid in self.waiting:
                self._resolve(cid, out, wall_ms)
        return out

    def _member(self, seed_id: str, t0: int, t3: int):
        times = self.ons.get(seed_id, [])
        i = bisect.bisect_left(times, t0)
        return times[i] if i < len(times) and times[i] <= t3 else None

    def _candidate(self, c: dict, wall_ms) -> list:
        if c["state"] != "PRELIMINARY":
            return []
        cid, t0, t3 = c["candidate_id"], int(c["first_trigger_event_ms"]), int(c["state_event_ms"])
        if cid in self.done or cid in self.waiting:
            return []
        members = list(c["stations"])[:3]
        group = c.get("members")  # UC2's own group (uc4_groups.GroupTracingUc2): the triggers UC2 used, in its order
        if group is not None:
            times = [int(t) for s, t in group[:3]] if [s for s, _ in group[:3]] == members else []
        else:
            times = [self._member(s, t0, t3) for s in members] if len(members) == 3 else []
        if len(members) < 3 or len(times) < 3 or any(t is None for t in times):
            self.done[cid] = t0
            reason = "stations" if len(members) < 3 else "member_trigger_missing"
            return [{"record_type": UNSCORED, "candidate_id": cid, "first_trigger_event_ms": t0, "reason": reason}]
        keys = [self.key(s, t) for s, t in zip(members, times)]
        self.waiting[cid] = {"t0": t0, "t3": t3, "stations": members, "times": times, "keys": keys}
        for key in keys:
            self.by_key.setdefault(key, []).append(cid)
        out = []
        self._resolve(cid, out, wall_ms)
        return out

    def _resolve(self, cid: str, out: list, wall_ms) -> None:
        c = self.waiting[cid]
        recs = [self.feats.get(k) for k in c["keys"]]
        if any(r is None for r in recs):
            return
        del self.waiting[cid]
        for key in c["keys"]:
            self.by_key[key].remove(cid)
        self.done[cid] = c["t0"]
        bad = [r["status"] for r in recs if r["status"] != OK]
        if bad:
            out.append({"record_type": UNSCORED, "candidate_id": cid, "first_trigger_event_ms": c["t0"], "reason": bad[0]})
            return
        features = window_features(self.stations, c["stations"], [r["pd"] for r in recs], [r["tauc"] for r in recs])
        detail = dict(features)
        for i, r in enumerate(recs, 1):
            detail[f"pd_{i}"], detail[f"tauc_{i}"] = r["pd"], r["tauc"]
        ready = [r["ready_wall_ms"] for r in recs if r["ready_wall_ms"] is not None]
        third = recs[2]["third_chunk_arrival_wall_ms"]
        ready_wall = max(ready) if len(ready) == 3 else None
        consistent = c["times"][0] == c["t0"] and c["times"][2] == c["t3"]
        event_ms = c["t0"] if self.params.event_time == "first_trigger" else c["t3"] + self.params.window_ms
        out.append({"record_type": TRAINING_ROW, "candidate_id": cid, "first_trigger_event_ms": c["t0"],
                    "state_event_ms": c["t3"], "stations": c["stations"], "trigger_event_ms": c["times"],
                    "consistent": consistent, "features": detail})
        if self.model is not None:
            value = mlplatform.score(self.model, features)
            out.append({"record_type": PREDICTION, "entity_id": cid, "event_ms": event_ms, "features": detail,
                        "prediction": value, "alerted": value >= self.params.alert_magnitude,
                        "third_chunk_arrival_wall_ms": third, "ready_wall_ms": ready_wall,
                        "emitted_wall_ms": wall_ms, "model_name": self.model["model_name"],
                        "model_version": self.model["model_version"]})

    # ------------------------------------------------------------- time
    def advance(self, frontier_ms: int, wall_ms=None) -> list:
        """UC2's frontier moved: end the candidates whose features can no longer arrive, then drop what no later candidate
        can use. A candidate's first trigger is at most the association window before its completing trigger, which lies after
        the frontier that closed the previous groups, so triggers older than frontier - window - margin are never a member."""
        if self.frontier is not None and frontier_ms <= self.frontier:
            return []
        self.frontier = frontier_ms
        out = []
        horizon = self.params.window_ms + self.params.incomplete_after_ms + self.params.margin_ms
        for cid in sorted(c for c, w in self.waiting.items() if w["t3"] + horizon <= frontier_ms):
            self._give_up(cid, out)
        bound = frontier_ms - self.params.association_window_ms - self.params.margin_ms
        for seed_id in list(self.ons):
            times = self.ons[seed_id]
            del times[:bisect.bisect_left(times, bound)]
            if not times:
                del self.ons[seed_id]
        needed = {key for c in self.waiting.values() for key in c["keys"]}
        for key in [k for k in self.feats if int(k.rsplit("|", 1)[1]) < bound and k not in needed]:
            del self.feats[key]
        for cid in [c for c, t0 in self.done.items() if t0 < bound]:
            del self.done[cid]
        return out

    def _give_up(self, cid: str, out: list) -> None:
        c = self.waiting.pop(cid)
        for key in c["keys"]:
            self.by_key[key].remove(cid)
        self.done[cid] = c["t0"]
        out.append({"record_type": UNSCORED, "candidate_id": cid, "first_trigger_event_ms": c["t0"], "reason": "no_features"})

    def end(self, wall_ms=None) -> list:
        """End of the input: every candidate still waiting never gets its features."""
        out = []
        for cid in sorted(self.waiting, key=lambda c: (self.waiting[c]["t0"], c)):
            self._give_up(cid, out)
        return out


def step(core2, core4: Uc4, m: dict, wall_ms=None) -> list:
    """One message of the log through UC2 and the UC4 join together, as the Spark operator does it; returns the records of both
    in the order they arise. core2 is a seismic.uc2.Uc2 (used as it is, nothing of it is changed).
      trigger_features  only the join gets it (UC2 refuses message types it does not know)
      trigger           the join learns the TRIGGER_ON first, so it is known when UC2 builds a candidate from it
      anything else     UC2; every PRELIMINARY candidate it returns goes to the join, then UC2's frontier if it moved
      end_of_input      after UC2, the join gives up on every candidate that is still waiting"""
    kind = m.get("type")
    if kind == "trigger_features":
        return core4.feed(m, wall_ms)
    if kind == "trigger":
        core4.feed(m, wall_ms)
    before = core2.done_f
    out = core2.feed(m)
    groups = getattr(core2, "groups", None)  # a GroupTracingUc2 notes the triggers of the group it builds; a plain Uc2 does not
    for r in list(out):
        if r["record_type"] == "candidate" and r["state"] == "PRELIMINARY":
            note = groups.pop(r["candidate_id"], None) if groups is not None else None
            out += core4.feed(r if note is None else {**r, "members": note}, wall_ms)
    if core2.done_f is not None and core2.done_f != before:
        out += core4.feed({"type": "frontier", "frontier_ms": core2.done_f}, wall_ms)
    if kind == "end_of_input":
        out += core4.end(wall_ms)
    return out
