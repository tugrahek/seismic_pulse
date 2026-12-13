"""UC1 core (course section 4): reorder buffer, band-pass and recursive STA/LTA, station triggers and station health.

Pure Python without Spark, so that the same code runs in the streaming operator, in the unit tests and (later) in the
UC4 training runs. Filter and STA/LTA are the course helpers (seismohelpers.dsp), unchanged.

One Uc1Partition holds the state of one Kafka partition: a clock and one sub-state per seed_id. Its records must be fed
one at a time in offset order. Event time advances only through accepted chunk ends and heartbeats of that partition, so
the result depends on the partition's log alone and not on how it was cut into micro-batches.

The reference rule (build/build_fixtures.py of the course package), applied per channel:
  - same (seed_id, start) seen before -> duplicate, dropped;
  - start earlier than the end of the audio already released into the filter -> too late (a gap);
  - otherwise buffered, and released in start order once chunk end + lateness <= clock;
  - a gap longer than gap_reset_ms between released chunks resets filter and STA/LTA (silent warm-up again).
"""
import bisect
import csv
import json
from dataclasses import dataclass

from seismohelpers import dsp
from seismohelpers.io import CHUNK_MS

from . import uc4

STATE_VERSION = 1
HEALTH_MS = 60_000
SAMPLE_MS = 10
# the frozen band-pass of the helpers (dsp.BANDPASS_SOS); the rule file records it, it cannot change it
BANDPASS_HZ = (1.0, 20.0)

TRIGGER, HEALTH, LATE = "trigger", "health", "late"


@dataclass(frozen=True)
class Params:
    on_threshold: float
    off_threshold: float
    gap_reset_ms: int
    lateness_ms: int
    duplicate_horizon_ms: int

    @classmethod
    def from_rules(cls, raw: dict, lateness_ms: int = None) -> "Params":
        """From the 'uc1' section of a rule file. STA/LTA lengths and the band-pass are fixed inside the course helpers;
        a rule file that asks for other values is refused instead of being silently ignored."""
        r = raw["uc1"]
        fixed = (("sta_seconds", r["sta_seconds"], dsp.STA_SECONDS), ("lta_seconds", r["lta_seconds"], dsp.LTA_SECONDS),
                 ("bandpass_hz", tuple(r["bandpass_hz"]), BANDPASS_HZ))
        for name, wanted, available in fixed:
            if wanted != available:
                raise ValueError(f"uc1.{name}={wanted} is not supported: the course helpers fix it at {available}")
        return cls(float(r["on_threshold"]), float(r["off_threshold"]), int(r["gap_reset_ms"]),
                   int(r["lateness_ms"] if lateness_ms is None else lateness_ms), int(r["duplicate_horizon_ms"]))


def load_sensitivities(stations_csv: str) -> dict:
    """seed_id -> counts per m/s (data/stations.csv of the course package)."""
    with open(stations_csv, encoding="utf-8") as f:
        return {r["seed_id"]: float(r["sensitivity_counts_per_m_s"]) for r in csv.DictReader(f)}


def threshold(ratios, on: bool, peak: float, first_sample_ms: int, params: Params):
    """ON above on_threshold, OFF below off_threshold (as dsp.triggers, with configurable values).
    Returns (events, on, peak); events are (kind, time_ms, peak_ratio): the ratio at onset for ON, the largest ratio of
    the whole episode for OFF."""
    events = []
    for i, r in enumerate(ratios):
        if not on:
            if r > params.on_threshold:
                on, peak = True, r
                events.append(("TRIGGER_ON", first_sample_ms + i * SAMPLE_MS, r))
        else:
            if r > peak:
                peak = r
            if r < params.off_threshold:
                on = False
                events.append(("TRIGGER_OFF", first_sample_ms + i * SAMPLE_MS, peak))
    return events, on, peak


class Channel:
    """State of one seed_id. All fields are JSON values, so a state can be stored and restored exactly."""

    FIELDS = ("z", "sta", "lta", "n", "on", "peak", "buf", "seen", "last_end", "first_ms", "next_minute", "minutes",
              "duplicates", "too_late", "resets")

    def __init__(self):
        self.reset_signal()
        self.buf = {}            # start_ms -> samples, waiting for release
        self.seen = []           # sorted chunk starts of the last duplicate_horizon_ms
        self.last_end = None     # end of the audio released into the filter
        self.first_ms = None     # start of the first accepted chunk
        self.next_minute = None  # oldest health minute not yet emitted
        self.minutes = {}        # minute_ms -> [chunks, duplicates, too_late, covered_ms, delay_sum_ms, delay_n]
        self.duplicates = self.too_late = self.resets = 0

    def reset_signal(self):
        self.z = dsp.bandpass_init().z
        self.sta, self.lta, self.n = 0.0, 0.0, 0
        self.on, self.peak = False, 0.0

    def minute(self, event_ms: int) -> list:
        """Counters of the minute of event_ms; a minute already emitted is replaced by the oldest open one."""
        m = max(event_ms - event_ms % HEALTH_MS, self.next_minute)
        if m not in self.minutes:
            self.minutes[m] = [0, 0, 0, 0, 0, 0]
        return self.minutes[m]


class Uc1Partition:
    def __init__(self, params: Params, sensitivity: dict, features: uc4.FeatureParams = None):
        """features: switches the UC4 hook on (P-wave Pd and tau_c at every TRIGGER_ON, see seismic.uc4). Without it the
        partition is the UC1 of Phase 2: the same records and the same stored state."""
        self.params = params
        self.sensitivity = sensitivity
        self.clock = None
        self.channels = {}
        self.features = uc4.FeatureTracker(features) if features is not None else None

    # ------------------------------------------------------------- state
    def dump(self) -> str:
        state = {"v": STATE_VERSION, "clock": self.clock,
                 "channels": {s: {k: getattr(c, k) for k in Channel.FIELDS} for s, c in self.channels.items()}}
        if self.features is not None:
            state["p4"] = self.features.to_state()
        return json.dumps(state, separators=(",", ":"))

    @classmethod
    def load(cls, text: str, params: Params, sensitivity: dict, features: uc4.FeatureParams = None) -> "Uc1Partition":
        raw = json.loads(text)
        if raw["v"] != STATE_VERSION:
            raise ValueError(f"state version {raw['v']} is not {STATE_VERSION}: start from a new checkpoint")
        if "p4" in raw and features is None:
            raise ValueError("the state holds UC4 feature windows: load it with the feature hook switched on")
        p = cls(params, sensitivity, features)
        if features is not None and "p4" in raw:
            p.features = uc4.FeatureTracker.from_state(features, raw["p4"])
        p.clock = raw["clock"]
        for seed_id, fields in raw["channels"].items():
            c = Channel()
            for k in Channel.FIELDS:
                setattr(c, k, fields[k])
            # JSON object keys are strings
            c.buf = {int(k): v for k, v in c.buf.items()}
            c.minutes = {int(k): v for k, v in c.minutes.items()}
            p.channels[seed_id] = c
        return p

    # ------------------------------------------------------------- input
    def heartbeat(self, event_ms: int) -> list:
        self._advance(event_ms)
        return self._progress()

    def chunk(self, seed_id: str, start_ms: int, samples, sampling_rate: float = dsp.SAMPLING_RATE, wall_ms=None) -> list:
        """One waveform chunk. Returns output records (dicts with 'record_type'). wall_ms (epoch ms of its arrival) is only
        used by the UC4 hook, for the wall clock fields of the features."""
        if sampling_rate != dsp.SAMPLING_RATE:
            raise ValueError(f"{seed_id}: sampling rate {sampling_rate}, the helpers need {dsp.SAMPLING_RATE}")
        if seed_id not in self.sensitivity:
            raise KeyError(f"{seed_id}: no sensitivity (not in stations.csv)")
        c = self.channels.get(seed_id)
        if c is None:
            c = self.channels[seed_id] = Channel()
        if c.first_ms is None:
            c.first_ms = start_ms
            c.next_minute = start_ms - start_ms % HEALTH_MS
        end = start_ms + len(samples) * SAMPLE_MS
        delay = 0 if self.clock is None else max(0, self.clock - end)
        i = bisect.bisect_left(c.seen, start_ms)
        if i < len(c.seen) and c.seen[i] == start_ms:
            c.duplicates += 1
            c.minute(start_ms)[1] += 1
            return []
        c.seen.insert(i, start_ms)
        if c.last_end is not None and start_ms < c.last_end:
            c.too_late += 1
            counters = c.minute(start_ms)
            counters[2] += 1
            counters[4] += delay
            counters[5] += 1
            return [{"record_type": LATE, "seed_id": seed_id, "start_event_ms": start_ms, "n_samples": len(samples),
                     "clock_ms": self.clock}]
        if c.last_end is None and start_ms < c.first_ms:
            # an earlier chunk arrived before anything was released (no minute can be closed yet): data starts there
            c.first_ms = start_ms
            c.next_minute = start_ms - start_ms % HEALTH_MS
        counters = c.minute(start_ms)
        counters[0] += 1
        counters[4] += delay
        counters[5] += 1
        c.buf[start_ms] = list(samples)
        if self.features is not None:
            self.features.arrived(seed_id, start_ms, wall_ms)
        self._advance(end)
        return self._progress()

    # ------------------------------------------------------------- engine
    def _advance(self, event_ms: int):
        if self.clock is None or event_ms > self.clock:
            self.clock = event_ms

    def _progress(self) -> list:
        """Release every chunk that is due, then emit every health minute that is complete."""
        out = []
        for seed_id, c in self.channels.items():
            if c.buf:
                due = sorted(s for s, x in c.buf.items() if s + len(x) * SAMPLE_MS + self.params.lateness_ms <= self.clock)
                for s in due:
                    self._release(seed_id, c, s, c.buf.pop(s), out)
            self._close_minutes(seed_id, c, out)
            horizon = self.clock - self.params.duplicate_horizon_ms
            if c.seen and c.seen[0] < horizon:
                del c.seen[:bisect.bisect_left(c.seen, horizon)]
        if self.features is not None:
            self.features.expire(self.clock, out)
        return out

    def _release(self, seed_id: str, c: Channel, start_ms: int, samples: list, out: list):
        previous_end = c.last_end
        if c.last_end is not None and start_ms - c.last_end > self.params.gap_reset_ms:
            c.reset_signal()
            c.resets += 1
        bp = dsp.SosState(z=c.z)
        st = dsp.StaLtaState(c.sta, c.lta, c.n)
        velocity = dsp.counts_to_velocity(samples, self.sensitivity[seed_id])
        ratios = dsp.recursive_stalta(dsp.bandpass(velocity, bp), st)
        events, c.on, c.peak = threshold(ratios, c.on, c.peak, start_ms, self.params)
        c.z, c.sta, c.lta, c.n = bp.z, st.sta, st.lta, st.n
        for kind, t, peak in events:
            out.append({"record_type": TRIGGER, "seed_id": seed_id, "kind": kind, "trigger_event_ms": t,
                        "peak_ratio": peak})
        if self.features is not None:
            self.features.release(seed_id, start_ms, velocity,
                                  [(t - start_ms) // SAMPLE_MS for kind, t, _ in events if kind == "TRIGGER_ON"],
                                  previous_end is not None and start_ms != previous_end, out)
        end = start_ms + len(samples) * SAMPLE_MS
        c.last_end = end
        # sample time covered per health minute (a chunk may cross a minute boundary)
        t = start_ms
        while t < end:
            minute_end = t - t % HEALTH_MS + HEALTH_MS
            if minute_end - HEALTH_MS >= c.next_minute:
                c.minute(t)[3] += min(end, minute_end) - t
            t = minute_end

    def _close_minutes(self, seed_id: str, c: Channel, out: list):
        """A minute is complete when every chunk overlapping it must have been released: its end + lateness + one chunk."""
        if c.next_minute is None:
            return
        while c.next_minute + HEALTH_MS + self.params.lateness_ms + CHUNK_MS <= self.clock:
            m = c.next_minute
            chunks, duplicates, too_late, covered, delay_sum, delay_n = c.minutes.pop(m, [0, 0, 0, 0, 0, 0])
            expected = m + HEALTH_MS - max(m, c.first_ms)
            out.append({"record_type": HEALTH, "seed_id": seed_id, "minute_event_ms": m, "chunks": chunks,
                        "duplicates": duplicates, "chunks_too_late": too_late,
                        "gap_seconds": max(0, expected - covered) / 1000.0,
                        "mean_delay_ms": int(round(delay_sum / delay_n)) if delay_n else 0})
            c.next_minute = m + HEALTH_MS
