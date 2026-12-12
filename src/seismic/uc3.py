"""UC3 core (course section 4): the catalog feed -> region features, 7-day forecasts and their delayed labels.

Pure Python without Spark. One Uc3 object holds the whole state; every message of the catalog topic goes through feed(), which
returns the records it caused. This is the only implementation of the features: the live job, the bounded job, the training-set
job and the offline checks all call it (the training run is the one batch step of the project; it reuses this function).

Messages (the reference catalog producer, topic with one partition, in order of available_at):
  {"type": "publication", "event_id", "version", "available_at_ms", "origin_ms", "lat", "lon", "magnitude", ...}
  {"type": "slot_tick", "slot_ms"}            00, 06, 12, 18 UTC; a forecast is issued at each tick
  {"type": "heartbeat", ...} / anything else  ignored: nothing here depends on how many heartbeats the topic holds

Records returned, all plain dicts:
  profile     the features of one cell at one slot (quiet cells included) and the base-rate forecast
  forecast    one row of predictions_avro per model: prediction, baseline, features, is_warmup
  label       the label of a (cell, slot) once it is decided at t + 14 days; again with label_version + 1 if it changes
  evaluation  forecast joined with its decided label: squared errors of the model and of the base rate

Causality. A tick at time t is processed when it arrives, after every publication that precedes it in the topic, i.e. with
available_at <= t (the feed is sorted by available_at and no publication shares a tick's millisecond). Features come from the
latest version of each event that is known at that point and count by origin time, so they never use a later publication.

The event map. event_id -> latest version [version, origin_ms, cell, magnitude]. A higher version replaces the entry, in
another cell if the position moved, so every earthquake counts once; an equal or lower version (a repeated publication) is
ignored. Events below both magnitude thresholds are not stored, but one that was stored and is revised below stays, so it stops
counting. Events below count_min_magnitude only matter for max_mag_7d and are dropped 8 days after their origin.

Settle rules (what keeps the state small and never changes a result):
  - The course says the final version arrives at most 7 days after the origin (measured on the feed: 168.0 h). So an event whose
    origin is 30 days behind a tick can no longer enter n_30d and cannot be revised: it is folded into per-cell counters
    (events of M >= count_min_magnitude, events of M >= 3, origin of the last M >= 3) and dropped from the map.
  - A publication whose origin is already behind that horizon cannot occur on this feed; it is ignored and counted in
    late_ignored, so a broken feed shows up instead of silently changing counts.
  - Labels need events up to 14 days old and a re-evaluation up to 30 days, both inside the 30 days that the map keeps.

Features at tick t for a cell (origin in the window (t - w, t]):
  n_1d, n_7d, n_30d: events of M >= count_min_magnitude (1.5, course section UC3, feature table: "Events of M >= 1.5 in the last
  1, 7, 30 days"); n_m3_30d: M >= 3 in 30 days; max_mag_7d: the largest magnitude of events of M >= max_mag_min_magnitude in 7 days
  (0.0 without one; the course says only "largest magnitude in 7 days", so the course-literal value is 0.0 = every event; a
  value of 1.5 restricts it to the counted events); hours_since_m3: capped at 8,760, also when there never was one;
  rate_ratio_7d = n_7d / weekly average (0.0 when that average is 0); fault_km: static, regions.geojson.
Long-term rates are expanding averages over everything known at t, counted from the first message of the feed:
  weekly average = (events + pseudo_count) / weeks,  daily M>=3 rate = (events + pseudo_count) / days,  base rate 1 - exp(-7 * rate)
  with at least one week and one day of history. The course gives no smoothing, so pseudo_count is 0.0 (a cell without events has
  rate 0); a positive value keeps such a cell away from a zero rate. Run the core over the whole feed from 2000-01-01: a shorter
  feed shortens the history these averages see.

Labels. label(cell, t) = 1 if the cell holds an M >= 3 event with origin in (t, t + 7 days], decided at the first tick at or after
t + 14 days from the map at that tick (every version of such an event is available by then); it equals the course scorer's rule on the
final catalog. A slot is PENDING_LABEL, never 0, until then: no label record exists. Emission: output starts at emit_from_ms, rows
before warmup_until_ms are tagged is_warmup, forecasts stop at emit_until_ms while labels keep being decided as the feed goes on."""
import json
import math
from dataclasses import dataclass
from datetime import datetime

from . import mlplatform

STATE_VERSION = 1
END_OF_TIME = 1 << 62
HOUR, DAY = 3_600_000, 86_400_000
WEEK = 7 * DAY
HORIZON_MS = 7 * DAY          # forecast window
LABEL_CUTOFF_MS = 14 * DAY    # horizon plus the days in which revisions can still arrive
WINDOW_MS = 30 * DAY          # longest feature window; also how long events and decided slots are kept
SETTLE_SMALL_MS = 8 * DAY     # an event below count_min_magnitude no longer matters (7-day max_mag window, final within 7 days)
CAP_HOURS = 8760.0
M3 = 3.0
FEATURES = ("n_1d", "n_7d", "n_30d", "n_m3_30d", "max_mag_7d", "hours_since_m3", "rate_ratio_7d", "fault_km")

LAT0, LON0, STEP = 32.0, -121.0, 0.5
ROWS, COLS = 10, 14           # 32-37 N, 121-114 W


def cell_id(lat: float, lon: float):
    """'35.5_-118.0' (south-west corner) of the 0.5 degree cell, None outside the 140 cells; same grid as the course scorer."""
    if not (LAT0 <= lat < LAT0 + ROWS * STEP and LON0 <= lon < LON0 + COLS * STEP):
        return None
    return f"{LAT0 + int((lat - LAT0) // STEP) * STEP:.1f}_{LON0 + int((lon - LON0) // STEP) * STEP:.1f}"


def load_cells(regions_geojson: str) -> tuple:
    """((cell_id, fault_km), ...) of data/regions.geojson, south to north and west to east."""
    with open(regions_geojson, encoding="utf-8") as f:
        features = json.load(f)["features"]
    cells = [(p["region_cell"], float(p["fault_km"])) for p in (x["properties"] for x in features)]
    cells.sort(key=lambda c: tuple(float(v) for v in c[0].split("_")))
    if len(cells) != ROWS * COLS:
        raise ValueError(f"expected {ROWS * COLS} cells, found {len(cells)}")
    return tuple(cells)


@dataclass(frozen=True)
class Params:
    cells: tuple                       # ((cell_id, fault_km), ...)
    emit_from_ms: int                  # first slot that produces profile and forecast rows
    warmup_until_ms: int               # rows of slots before this are tagged is_warmup
    emit_until_ms: int = END_OF_TIME   # forecasts for slots at or after this are not issued
    models: tuple = ()                 # model dicts (mlplatform); empty = features only (training-set runs)
    feature_version: str = "f1"
    count_min_magnitude: float = 1.5      # events counted in n_1d, n_7d, n_30d, the long-term weekly average
    max_mag_min_magnitude: float = 0.0    # events considered for max_mag_7d
    pseudo_count: float = 0.0             # smoothing of the long-term rates

    def __post_init__(self):
        for m in self.models:
            mlplatform.validate(m)
            missing = [f for f in m["features"] if f not in FEATURES]
            if missing:
                raise ValueError(f"model {m['model_name']}/{m['model_version']} uses unknown features {missing}")
            if m["feature_version"] != self.feature_version:
                raise ValueError(f"model {m['model_version']} wants feature_version {m['feature_version']}")

    @property
    def store_min_magnitude(self) -> float:
        return min(self.count_min_magnitude, self.max_mag_min_magnitude)

    @classmethod
    def from_config(cls, raw: dict, window: str, models: tuple = (), cells: tuple = None, overrides: dict = None) -> "Params":
        """Params of a window (conf/uc3.<rule_version>.json: "uc3": {"windows": {name: {emit_from, warmup_until, emit_until}},
        ...}). `overrides` replaces keys of the "uc3" block (tests; the 5a values were max_mag_min_magnitude 1.5, pseudo_count 0.5)."""
        u = {**raw["uc3"], **(overrides or {})}
        w = u["windows"][window]
        when = lambda text: END_OF_TIME if text is None else int(datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp() * 1000)
        return cls(cells if cells is not None else load_cells(u["regions_geojson"]), when(w["emit_from"]), when(w["warmup_until"]),
                   when(w.get("emit_until")), tuple(models), raw["feature_version"], float(u["count_min_magnitude"]),
                   float(u["max_mag_min_magnitude"]), float(u["pseudo_count"]))


class Uc3:
    def __init__(self, params: Params):
        self.p = params
        self.index = {c: i for i, (c, _) in enumerate(params.cells)}
        n = len(params.cells)
        self.start = None                 # time of the first message: where the long-term averages begin
        self.last_tick = None
        self.late_ignored = 0
        self.recent = {}                  # event_id -> [version, origin_ms, cell index or -1, magnitude]
        self.folded15 = [0] * n           # settled events of M >= count_min_magnitude
        self.folded3 = [0] * n            # settled events of M >= 3
        self.last_m3 = [None] * n         # origin of the newest settled M >= 3
        self.slots = {}                   # slot_ms -> {"rows": [[baseline, [predictions]]...], "labels": None | [..], "lv": [..]}

    # ------------------------------------------------------------------ state
    def dump(self) -> str:
        return json.dumps({"v": STATE_VERSION, "start": self.start, "last_tick": self.last_tick, "late": self.late_ignored,
                           "recent": self.recent, "f15": self.folded15, "f3": self.folded3, "m3": self.last_m3,
                           "slots": self.slots}, separators=(",", ":"))

    @classmethod
    def load(cls, text: str, params: Params) -> "Uc3":
        raw = json.loads(text)
        if raw["v"] != STATE_VERSION:
            raise ValueError(f"state version {raw['v']} is not {STATE_VERSION}: start from a new checkpoint")
        u = cls(params)
        u.start, u.last_tick, u.late_ignored = raw["start"], raw["last_tick"], raw["late"]
        u.recent, u.folded15, u.folded3, u.last_m3 = raw["recent"], raw["f15"], raw["f3"], raw["m3"]
        u.slots = {int(k): v for k, v in raw["slots"].items()}
        return u

    # ------------------------------------------------------------------ input
    def feed(self, m: dict) -> list:
        kind = m.get("type")
        if kind == "publication":
            return self._publish(m)
        if kind == "slot_tick":
            return self._tick(int(m["slot_ms"]))
        return []

    def _seen(self, t: int):
        if self.start is None:
            self.start = t

    def _cell(self, lat: float, lon: float) -> int:
        return self.index.get(cell_id(float(lat), float(lon)), -1)

    def _publish(self, m: dict) -> list:
        self._seen(int(m["available_at_ms"]))
        eid, version, origin, mag = str(m["event_id"]), int(m["version"]), int(m["origin_ms"]), float(m["magnitude"])
        if self.last_tick is not None and origin <= self.last_tick - WINDOW_MS:
            self.late_ignored += 1
            return []
        cur = self.recent.get(eid)
        if cur is None:
            if mag < self.p.store_min_magnitude:
                return []
            old = None
        elif version <= cur[0]:
            return []
        else:
            old = (cur[1], cur[2], cur[3])
        new = (origin, self._cell(m["lat"], m["lon"]), mag)
        self.recent[eid] = [version, *new]
        return self._relabel(old, new, int(m["available_at_ms"]))

    def _tick(self, t: int) -> list:
        self._seen(t)
        if self.last_tick is not None and t <= self.last_tick:
            return []                       # a repeated tick changes nothing
        self.last_tick = t
        out = []
        self._fold(t)
        self._decide(t, out)
        if self.p.emit_from_ms <= t < self.p.emit_until_ms:
            self._emit(t, out)
        for s in [s for s, e in self.slots.items() if e["labels"] is not None and s + WINDOW_MS <= t]:
            del self.slots[s]
        return out

    # ------------------------------------------------------------------ settle
    def _fold(self, t: int):
        horizon, small = t - WINDOW_MS, t - SETTLE_SMALL_MS
        old = [eid for eid, e in self.recent.items() if e[1] <= horizon or (e[3] < self.p.count_min_magnitude and e[1] <= small)]
        for eid in old:
            _, origin, c, mag = self.recent.pop(eid)
            if c < 0 or mag < self.p.count_min_magnitude:
                continue
            self.folded15[c] += 1
            if mag >= M3:
                self.folded3[c] += 1
                if self.last_m3[c] is None or origin > self.last_m3[c]:
                    self.last_m3[c] = origin

    # ------------------------------------------------------------------ forecasts
    def _emit(self, t: int, out: list):
        p, n = self.p, len(self.p.cells)
        n1, n7, n30, n3, mx = [0] * n, [0] * n, [0] * n, [0] * n, [0.0] * n
        tot15, tot3, last = list(self.folded15), list(self.folded3), list(self.last_m3)
        for _, origin, c, mag in self.recent.values():
            if c < 0 or origin > t:
                continue
            age = t - origin
            if age < 7 * DAY and mag >= p.max_mag_min_magnitude and mag > mx[c]:
                mx[c] = mag
            if mag < p.count_min_magnitude:
                continue
            tot15[c] += 1
            if age < DAY:
                n1[c] += 1
            if age < 7 * DAY:
                n7[c] += 1
            if age < WINDOW_MS:
                n30[c] += 1
            if mag >= M3:
                tot3[c] += 1
                if age < WINDOW_MS:
                    n3[c] += 1
                if last[c] is None or origin > last[c]:
                    last[c] = origin
        weeks = max((t - self.start) / WEEK, 1.0)
        days = max((t - self.start) / DAY, 1.0)
        warm = t < p.warmup_until_ms
        rows = []
        for i, (cell, fault_km) in enumerate(p.cells):
            weekly = (tot15[i] + p.pseudo_count) / weeks
            features = {"n_1d": float(n1[i]), "n_7d": float(n7[i]), "n_30d": float(n30[i]), "n_m3_30d": float(n3[i]),
                        "max_mag_7d": mx[i],
                        "hours_since_m3": CAP_HOURS if last[i] is None else min((t - last[i]) / HOUR, CAP_HOURS),
                        "rate_ratio_7d": n7[i] / weekly if weekly > 0 else 0.0, "fault_km": fault_km}
            baseline = 1.0 - math.exp(-7.0 * ((tot3[i] + p.pseudo_count) / days))
            predictions = [mlplatform.score(model, features) for model in p.models]
            out.append({"record_type": "profile", "entity_id": cell, "event_ms": t, "is_warmup": warm, "features": features,
                        "baseline": baseline})
            for model, prediction in zip(p.models, predictions):
                out.append({"record_type": "forecast", "model_name": model["model_name"], "model_version": model["model_version"],
                            "entity_id": cell, "event_ms": t, "prediction": prediction, "baseline": baseline,
                            "is_warmup": warm, "features": features})
            rows.append([baseline, predictions] if p.models else [])
        self.slots[t] = {"rows": rows, "labels": None, "lv": None}

    # ------------------------------------------------------------------ labels
    def _labels(self, s: int) -> list:
        hit = [0] * len(self.p.cells)
        for _, origin, c, mag in self.recent.values():
            if c >= 0 and mag >= M3 and s < origin <= s + HORIZON_MS:
                hit[c] = 1
        return hit

    def _decide(self, t: int, out: list):
        for s in sorted(s for s, e in self.slots.items() if e["labels"] is None and s + LABEL_CUTOFF_MS <= t):
            entry = self.slots[s]
            entry["labels"], entry["lv"] = self._labels(s), [1] * len(self.p.cells)
            for i in range(len(self.p.cells)):
                self._label_records(s, i, t, out)

    def _relabel(self, old, new, at: int) -> list:
        """A publication moved or changed an event: the labels it touches are decided again, and a changed one is emitted."""
        touched = set()
        for item in (old, new):
            if item is not None and item[1] >= 0 and item[2] >= M3:
                touched.add((item[0], item[1]))
        out = []
        if not touched:
            return out
        for s in sorted(self.slots):
            entry = self.slots[s]
            if entry["labels"] is None:
                continue
            cells = {c for o, c in touched if s < o <= s + HORIZON_MS}
            if not cells:
                continue
            now = self._labels(s)
            for c in sorted(cells):
                if now[c] != entry["labels"][c]:
                    entry["labels"][c] = now[c]
                    entry["lv"][c] += 1
                    self._label_records(s, c, at, out)
        return out

    def _label_records(self, s: int, i: int, at: int, out: list):
        entry, p = self.slots[s], self.p
        cell, label, version, warm = p.cells[i][0], entry["labels"][i], entry["lv"][i], s < p.warmup_until_ms
        out.append({"record_type": "label", "entity_id": cell, "event_ms": s, "label": label, "label_version": version,
                    "decided_ms": at, "is_warmup": warm})
        if not p.models:
            return
        baseline, predictions = entry["rows"][i]
        for model, prediction in zip(p.models, predictions):
            out.append({"record_type": "evaluation", "model_name": model["model_name"], "model_version": model["model_version"],
                        "entity_id": cell, "event_ms": s, "prediction": prediction, "baseline": baseline, "label": label,
                        "label_version": version, "decided_ms": at, "is_warmup": warm,
                        "squared_error": (prediction - label) ** 2, "baseline_squared_error": (baseline - label) ** 2})
