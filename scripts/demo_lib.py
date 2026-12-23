"""Phase 8i: the pure logic of the demo replay (scripts/demo-run.ps1, scripts/demo-hive.ps1) and the live view. No cluster is needed for any
function here; tests/test_demo.py runs them on simulated input. The command line is what the two scripts call.

  python -B scripts/demo_lib.py names                                   a new tag (date and time) and every name derived from it, as JSON
  python -B scripts/demo_lib.py check-tag --tag T --topics F --hdfs-exists 0|1   refuses a tag whose topics or folder exist (exit 1)
  python -B scripts/demo_lib.py hive-running --text F                   refuses while HiveServer2 or the metastore runs (exit 1)
  python -B scripts/demo_lib.py demo-jobs --text F                      refuses while a container of a demo run runs (exit 1)
  python -B scripts/demo_lib.py view --wall-zero MS --follow F --polls DIR --marker F --log F   the live view (prints until the marker appears)
  python -B scripts/demo_lib.py summary --dump F --tag T --out F         the summary of a run from the dump of its output files
  python -B scripts/demo_lib.py render --tag T --dir D                  sql/demo.sql for a tag, checked by the database guard
  python -B scripts/demo_lib.py external --text F                       an existing demo table must be EXTERNAL and must not purge its files
  python -B scripts/demo_lib.py hive-counts --text F --summary F        Hive row counts against the counts read from the files
  python -B scripts/demo_lib.py compare --a F --b F --out F             two runs: the same rows apart from the excluded fields
  python -B scripts/demo_lib.py latest --dir out/demo                   the tag of the latest completed demo run
  python -B scripts/demo_lib.py warmup --tag T --wall-zero MS --follow F --uc1 F --uc4 F --state F   one step of the warm-up check
  python -B scripts/demo_lib.py compare-8g --dump F --out F            the trigger rows from the M7.1 origin on against 8g runs a and b
                                                                       (docs/results/p8g-m71-triggers.json; exit 3: reference missing, skipped)
  python -B scripts/demo_lib.py make-ref-8g                            writes that reference from the local 8g dumps (out/demo/p8g_*_triggers_b64.txt)

The view only reads: the trigger lines come from a Kafka follower (scripts/demo_follow.py, a file written as messages arrive), the candidates and
predictions from dumps of the output files that demo-run.ps1 takes through the HDFS client container. Every line says when it was put on screen
relative to its data; a polled value is never shown with a better latency than the poll gives. Catalog values are never shown as system output: the
origin time of the M7.1 is used only as the reference of a delay, and labelled as the catalog's.
"""
import argparse
import base64
import collections
import io
import json
import math
import os
import re
import sys
import tarfile
import time
from datetime import datetime, timezone

sys.dont_write_bytecode = True

# The data window 03:17:00 to 03:22:00 with a fast warm-up (owner's decision after rehearsal 2): the course producers send every record before --align-at
# as fast as possible and the rest in real time (Pacer in course-assets-v1/producers/replay.py), so the detectors have 2 minutes of history before
# 03:19:00 (a 03:19:00 start gave a CLC trigger 9.6 s before the M7.1 that 8g, started 03:17:00, did not have).
WINDOW_START = "2019-07-06T03:17:00Z"    # first data (warm-up, sent at once)
ALIGN_AT = "2019-07-06T03:19:00Z"        # real time from here: sent at --wall-zero
WINDOW_END = "2019-07-06T03:22:00Z"
M71_EVENT_ID = "38457511"
M71_ORIGIN_MS = 1562383193040            # 2019-07-06T03:19:53.040Z, course catalog (catalog_feed.csv)
M71_WINDOW_MS = 30000                    # a trigger, candidate or prediction "of the M7.1": first trigger within 30 s after its origin
DEV_STATIONS = ("CLC", "TOW2", "SRT", "JRC2", "SLA")
EVIDENCE_RUN = "p7-exp1b-0706-live"      # the finished evidence run of 2019-07-06 (docs/results/p8e-14day.json)
MODEL = "/work/conf/models/eew_magnitude.v1.json"
STATE_ORDER = ("PRELIMINARY", "CONFIRMED", "PENDING_VALIDATION", "UNMATCHED", "MATCHED", "REVISED", "DISCARDED")
DEMO_TABLES = ("triggers_avro", "candidates_avro", "station_health_avro", "predictions_avro", "candidate_transitions_avro")
# fields left out when two runs are compared: the run id, and every field taken from the wall clock (a replay at speed 1 never repeats it)
EXCLUDED = {
    "triggers_avro": ("run_id", "emitted_wall_ms"),
    "candidates_avro": ("run_id",),
    "candidate_transitions_avro": ("run_id",),
    "predictions_avro": ("run_id", "third_chunk_arrival_wall_ms", "ready_wall_ms", "emitted_wall_ms"),
    "station_health_avro": ("run_id", "mean_delay_ms"),
}
FILE_FIELD = "_file"                      # added by decode_dump: the file name carries the run id and the batch number
TAG_RE = re.compile(r"^\d{8}-\d{6}$")
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SQL_FILE = os.path.join(ROOT, "sql", "demo.sql")


def iso_ms(text: str) -> int:
    return int(datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc).timestamp() * 1000)


# ---------------------------------------------------------------------------------------------- tag and names
def make_tag(now: datetime) -> str:
    return now.strftime("%Y%m%d-%H%M%S")


def names(tag: str) -> dict:
    if not TAG_RE.match(tag):
        raise ValueError(f"a demo tag is yyyyMMdd-HHmmss, not {tag!r}")
    root = f"/spike/demo/{tag}"
    return {"tag": tag, "run_id": f"demo-{tag}",
            "wave": f"p6.demo-{tag}.waveform.chunks", "catalog": f"p6.demo-{tag}.catalog.feed", "triggers": f"p6.demo-{tag}.triggers",
            "root": root, "out": f"{root}/out", "work": f"{root}/work",
            "uc1": f"seismic-uc1-demo-{tag}", "uc4": f"seismic-uc4-demo-{tag}", "follow": f"seismic-demoview-{tag}",
            "log": f"out\\demo\\demo_{tag}", "wave_log": f"demo_{tag}_wave_log.jsonl", "cat_log": f"demo_{tag}_cat_log.jsonl",
            "window": [WINDOW_START, ALIGN_AT, WINDOW_END], "warmup": f"out\\demo\\demo_{tag}_warmup.json"}


def tag_conflicts(tag: str, topics: list, hdfs_exists: bool, local_exists: bool = False) -> list:
    """Reasons why a tag cannot be used: a topic of the tag, its HDFS folder or its local files exist already."""
    n = names(tag)
    out = [f"topic {t} exists" for t in topics if t.strip().startswith(f"p6.demo-{tag}.")]
    if hdfs_exists:
        out.append(f"{n['root']} exists in HDFS")
    if local_exists:
        out.append(f"{n['log']}_* exists")
    return out


# ---------------------------------------------------------------------------------------------- refusal rules
HIVE_SERVICES = ("seismic-hiveserver2-1", "seismic-metastore-1")


def hive_running(running_names: str) -> str:
    """'' when neither Hive service runs; otherwise what to do. running_names: docker ps --format {{.Names}}."""
    up = [n for n in HIVE_SERVICES if n in {x.strip() for x in running_names.splitlines()}]
    if not up:
        return ""
    return (f"{' and '.join(up)} running: the live part of the demo runs without Hive (memory). "
            r"Stop them first with  .\scripts\compose.ps1 stop hiveserver2 metastore  (or .\scripts\demo-stop.ps1), then run demo-run again")


def demo_jobs(ps_text: str) -> list:
    """The containers of a demo run among 'name|image|command' lines (docker ps --no-trunc): its UC1, its UC2+UC4 job, its Kafka follower,
    and a replay container (producer or end-of-input feeder) whose command names a demo topic."""
    out = []
    for line in ps_text.splitlines():
        parts = line.split("|", 2)
        if len(parts) < 2:
            continue
        name, image = parts[0].strip(), parts[1].strip()
        cmd = parts[2] if len(parts) > 2 else ""
        if name.startswith(("seismic-uc1-demo-", "seismic-uc4-demo-", "seismic-demoview-")):
            out.append(name)
        elif image.startswith("seismic-replay") and "p6.demo-" in cmd:
            out.append(name)
    return out


# ---------------------------------------------------------------------------------------------- the live view
def hms(ms: int, digits: int = 2) -> str:
    d = datetime.fromtimestamp(ms / 1000, tz=timezone.utc)
    s = d.strftime("%H:%M:%S")
    if digits:
        s += "." + f"{ms % 1000:03d}"[:digits]
    return s


def host_clock(now_ms: int) -> str:
    return time.strftime("%H:%M:%S", time.localtime(now_ms / 1000))


def station(seed_id: str) -> str:
    p = seed_id.split(".")
    return p[1] if len(p) > 1 else seed_id


def short_kind(kind: str) -> str:
    return {"TRIGGER_ON": "ON", "TRIGGER_OFF": "OFF"}.get(kind, kind)


def fmt(now_ms: int, what: str, text: str) -> str:
    return f"{host_clock(now_ms)}  {what:<10} {text}"


def is_m71(first_trigger_ms: int) -> bool:
    return M71_ORIGIN_MS <= first_trigger_ms <= M71_ORIGIN_MS + M71_WINDOW_MS


def secs(ms: float) -> str:
    return f"{ms / 1000:.1f}"


def origin_text(event_ms: int) -> str:
    """Where a data time lies against the M7.1 origin (catalog), said plainly; a time before the origin is never called the M7.1's."""
    d = (event_ms - M71_ORIGIN_MS) / 1000
    if d < 0:
        return f"{-d:.2f} s BEFORE the M7.1 origin (catalog)"
    return f"{d:.2f} s after the M7.1 origin (catalog)"


class View:
    """The lines of the live view. The producers send every record before align_ms (the warm-up, data from window_start_ms) at once, and event time
    align_ms at wall_zero_ms, the rest in real time (speed 1); so a data time t >= align_ms is on the wall clock at wall_of(t). A row whose data time is
    in the warm-up did not arrive in real time: no latency is shown for it. Every method returns the new lines (each event once)."""

    def __init__(self, wall_zero_ms: int, align_ms: int = None, window_start_ms: int = None, window_end_ms: int = None, clock_every_s: int = 15):
        self.wz = wall_zero_ms
        self.al = align_ms if align_ms is not None else iso_ms(ALIGN_AT)
        self.ws = window_start_ms if window_start_ms is not None else iso_ms(WINDOW_START)
        self.we = window_end_ms if window_end_ms is not None else iso_ms(WINDOW_END)
        marks = [(t, "clock") for t in range(self.al, self.we, clock_every_s * 1000)]
        marks += [(self.we, "end")]
        if self.al < M71_ORIGIN_MS < self.we:
            marks.append((M71_ORIGIN_MS, "origin"))
        self.marks = sorted(marks)
        self.mark_i = 0
        self.last_left = None
        self.warmup_said = False
        self.warmup_done_said = False
        self.seen_triggers, self.seen_cand, self.seen_pred = set(), set(), set()
        self.kafka_down = False
        self.first = {}

    def wall_of(self, event_ms: int) -> int:
        return self.wz + (event_ms - self.al)

    def warm(self, event_ms: int) -> bool:
        return event_ms < self.al

    def note(self, key: str, value):
        self.first.setdefault(key, value)

    def tick(self, now_ms: int) -> list:
        out = []
        if not self.warmup_said:
            self.warmup_said = True
            minutes = (self.al - self.ws) / 60000
            out.append(fmt(now_ms, "WARM-UP", f"warm-up: {minutes:g} minutes of data ({hms(self.ws, 0)} to {hms(self.al, 0)} UTC) sent at once, "
                                              f"so the detectors have history; no latency is shown for warm-up rows"))
        if now_ms < self.wz:
            left = math.ceil((self.wz - now_ms) / 1000)
            if self.last_left is None or (left != self.last_left and (left % 10 == 0 or left <= 5)):
                out.append(fmt(now_ms, "COUNTDOWN", f"real time from {hms(self.al, 0)} UTC in {left:>3} s  (5 stations, speed 1)"))
            self.last_left = left
            return out
        replay = self.al + (now_ms - self.wz)
        while self.mark_i < len(self.marks) and self.marks[self.mark_i][0] <= replay:
            t, kind = self.marks[self.mark_i]
            self.mark_i += 1
            if kind == "origin":
                text = f"{hms(t, 1)} UTC  catalog reference: origin time of the M7.1 (not computed by the system)"
            elif kind == "end":
                text = f"{hms(t, 0)} UTC  end of the window: the jobs read what is left, then stop"
            elif t == self.al:
                text = f"{hms(t, 0)} UTC  real time from {hms(t, 0)} (speed 1)"
                self.note("real_time_start_on_screen_ms", now_ms)
            else:
                text = f"{hms(t, 0)} UTC"
            out.append(fmt(now_ms, "REPLAY", text))
        return out

    def on_warmup(self, status: dict, now_ms: int) -> list:
        """The warm-up status written by demo-run.ps1 once both jobs have read every warm-up record."""
        if self.warmup_done_said or not status or not status.get("consumed_wall_ms"):
            return []
        self.warmup_done_said = True
        before = (self.wall_of(M71_ORIGIN_MS) - int(status["consumed_wall_ms"])) / 1000
        self.note("warmup_consumed", {"on_screen_ms": now_ms, **status})
        where = f"{before:.1f} s before" if before >= 0 else f"{-before:.1f} s AFTER"
        return [fmt(now_ms, "WARM-UP", f"warm-up read by both jobs at {host_clock(int(status['consumed_wall_ms']))}, {where} the M7.1 data reaches them")]

    def on_follow(self, rec: dict, now_ms: int) -> list:
        # the follower writes {"kind": "error"} when Kafka does not answer (a broker restart, drill 1 of 8j) and goes on: one line when it starts,
        # one when Kafka answers again
        if rec.get("kind") == "error":
            if self.kafka_down:
                return []
            self.kafka_down = True
            return [fmt(now_ms, "KAFKA", f"the trigger follower cannot reach Kafka ({rec.get('error', '')[:80]}); trigger lines resume when it answers")]
        out = []
        if self.kafka_down and rec.get("kind") in ("msg", "offsets"):
            self.kafka_down = False
            out.append(fmt(now_ms, "KAFKA", "Kafka answers the trigger follower again"))
        v = rec.get("value") or {}
        if v.get("type") != "trigger":
            return out
        return out + self.on_trigger(v, now_ms)

    def on_trigger(self, v: dict, now_ms: int) -> list:
        key = (v["seed_id"], v["kind"], v["trigger_event_ms"])
        if key in self.seen_triggers:
            return []
        self.seen_triggers.add(key)
        t = int(v["trigger_event_ms"])
        if v["kind"] == "TRIGGER_ON":
            self.note("first_trigger", {"on_screen_ms": now_ms, "event_ms": t, "seed_id": v["seed_id"], "emitted_wall_ms": v.get("emitted_wall_ms"), "warm_up": self.warm(t)})
            if is_m71(t):
                self.note("m71_trigger", {"on_screen_ms": now_ms, "event_ms": t, "seed_id": v["seed_id"], "emitted_wall_ms": v.get("emitted_wall_ms")})
        ratio = v.get("peak_ratio")
        rtext = f"  peak ratio {ratio:5.1f}" if isinstance(ratio, (int, float)) else ""
        near = f"  {origin_text(t)}" if abs(t - M71_ORIGIN_MS) <= 60000 else ""
        when = "warm-up data: no latency" if self.warm(t) else f"on screen {secs(now_ms - self.wall_of(t))} s after its data time (Kafka)"
        return [fmt(now_ms, "TRIGGER", f"{station(v['seed_id']):<5} {short_kind(v['kind']):<3}  {hms(t)} UTC{rtext}{near}   {when}")]

    def on_tables(self, tables: dict, now_ms: int) -> list:
        out = []
        cands = sorted(tables.get("candidates_avro", []), key=lambda r: (r["first_trigger_event_ms"], r["candidate_id"], len(r.get("stations") or []), state_rank(r["state"])))
        for r in cands:
            key = (r["candidate_id"], r["state"])
            if key in self.seen_cand:
                continue
            self.seen_cand.add(key)
            ft = int(r["first_trigger_event_ms"])
            n = len(r.get("stations") or [])
            self.note("first_candidate", {"on_screen_ms": now_ms, "first_trigger_ms": ft, "candidate_id": r["candidate_id"], "state": r["state"], "stations": n})
            if is_m71(ft):
                self.note("m71_candidate", {"on_screen_ms": now_ms, "first_trigger_ms": ft, "candidate_id": r["candidate_id"], "state": r["state"], "stations": n})
            if self.warm(ft):
                when = "warm-up data: no latency"
            else:
                when = f"on screen {(now_ms - self.wall_of(ft)) / 1000:.0f} s after the first trigger (HDFS poll)"
            near = f"  first trigger {origin_text(ft)}" if abs(ft - M71_ORIGIN_MS) <= 60000 else ""
            out.append(fmt(now_ms, "CANDIDATE", f"{r['candidate_id'][:8]}  first trigger {hms(ft)} UTC  {n} stations  {r['state']:<18}{near}  {when}"))
        for r in sorted(tables.get("predictions_avro", []), key=lambda r: (r["event_ms"], r["entity_id"])):
            key = (r["entity_id"], r.get("model_name"), r.get("model_version"))
            if key in self.seen_pred:
                continue
            self.seen_pred.add(key)
            ev = int(r["event_ms"])
            alert = "  ALERT" if r.get("alerted") else ""
            model = f"{r.get('model_name', '?')} {r.get('model_version', '?')}"
            head = f"M {r['prediction']:.1f} predicted by the system (model {model}), candidate {r['entity_id'][:8]} (first trigger {hms(ev)} UTC){alert}"
            info = {"on_screen_ms": now_ms, "candidate_id": r["entity_id"], "prediction": r["prediction"], "emitted_wall_ms": r["emitted_wall_ms"], "event_ms": ev}
            if self.warm(ev):
                info["warm_up"] = True
                self.note("first_magnitude", info)
                out.append(fmt(now_ms, "MAGNITUDE", f"{head}   warm-up data: no latency"))
                continue
            if is_m71(ev):
                ref, ref_text = self.wall_of(M71_ORIGIN_MS), "after the M7.1 origin (catalog time)"
            else:
                ref, ref_text = self.wall_of(ev), "after its first trigger"
            emitted = int(r["emitted_wall_ms"]) - ref
            screen = now_ms - ref
            info.update({"emitted_after_ref_ms": emitted, "on_screen_after_ref_ms": screen, "reference": ref_text})
            self.note("first_magnitude", info)
            if is_m71(ev):
                self.note("m71_magnitude", info)
            out.append(fmt(now_ms, "MAGNITUDE", f"{head}   emitted {secs(emitted)} s {ref_text}, on screen {screen / 1000:.0f} s after (HDFS poll)"))
        return out


def state_rank(state: str) -> int:
    return STATE_ORDER.index(state) if state in STATE_ORDER else len(STATE_ORDER)


# ---------------------------------------------------------------------------------------------- the dump of the output files
def decode_dump(text: str):
    """The output of one HDFS poll: any lines, then a line 'TAR' and one line with the base64 of a tar of the copied table folders.
    Returns {table: [rows]} (the partition values of the path added to each row, and the file name as _file), or None when there is no TAR line."""
    import fastavro
    lines = text.splitlines()
    marks = [i for i, line in enumerate(lines) if line.strip() == "TAR"]
    if not marks:
        return None
    i = marks[-1]
    b64 = lines[i + 1].strip() if i + 1 < len(lines) else ""
    tables = {}
    if not b64:
        return tables
    with tarfile.open(fileobj=io.BytesIO(base64.b64decode(b64))) as tf:
        for m in tf.getmembers():
            if not m.isfile() or not m.name.endswith(".avro") or os.path.basename(m.name).startswith("."):
                continue
            parts = [p for p in m.name.split("/") if p not in (".", "")]
            table = parts[0]
            part = dict(p.split("=", 1) for p in parts[1:-1] if "=" in p)
            for rec in fastavro.reader(tf.extractfile(m)):
                row = dict(rec)
                for k, v in part.items():
                    row.setdefault(k, v)
                row[FILE_FIELD] = parts[-1]
                tables.setdefault(table, []).append(row)
    return tables


# ---------------------------------------------------------------------------------------------- the summary of a run
def summarize(tables: dict, tag: str, run_id: str) -> dict:
    trig = tables.get("triggers_avro", [])
    on = [r for r in trig if r["kind"] == "TRIGGER_ON"]
    m71_on = sorted({station(r["seed_id"]) for r in on if is_m71(int(r["trigger_event_ms"]))})
    first_on = min(on, key=lambda r: r["trigger_event_ms"]) if on else None
    cands = collections.OrderedDict()
    for r in sorted(tables.get("candidates_avro", []), key=lambda r: (r["first_trigger_event_ms"], r["candidate_id"], len(r["stations"] or []), state_rank(r["state"]))):
        c = cands.setdefault(r["candidate_id"], {"candidate_id": r["candidate_id"], "first_trigger_ms": int(r["first_trigger_event_ms"]),
                                                  "first_trigger_utc": hms(int(r["first_trigger_event_ms"]), 3), "states": [], "max_stations": 0,
                                                  "catalog_event_id": None})
        c["states"].append(r["state"])
        c["max_stations"] = max(c["max_stations"], len(r["stations"] or []))
        c["catalog_event_id"] = r.get("catalog_event_id") or c["catalog_event_id"]
    preds = [{"candidate_id": r["entity_id"], "prediction": round(float(r["prediction"]), 3), "alerted": r.get("alerted"),
              "model": f"{r.get('model_name')} {r.get('model_version')}", "event_ms": int(r["event_ms"]), "first_trigger_utc": hms(int(r["event_ms"]), 3)}
             for r in sorted(tables.get("predictions_avro", []), key=lambda r: r["event_ms"])]
    m71_c = [c for c in cands.values() if is_m71(c["first_trigger_ms"])]
    m71_p = [p for p in preds if is_m71(p["event_ms"])]
    counts = {t: len(tables.get(t, [])) for t in DEMO_TABLES}
    ok = (m71_on == sorted(DEV_STATIONS)) and bool(m71_c) and bool(m71_p)
    return {"tag": tag, "run_id": run_id, "counts": counts,
            "triggers": {"rows": len(trig), "on": len(on), "off": len(trig) - len(on),
                         "first_on": {"station": station(first_on["seed_id"]), "utc": hms(int(first_on["trigger_event_ms"]), 3),
                                      "after_m71_origin_s": round((int(first_on["trigger_event_ms"]) - M71_ORIGIN_MS) / 1000, 3)} if first_on else None},
            "m71": {"stations_with_on_trigger": m71_on, "candidates": [c["candidate_id"] for c in m71_c],
                    "predictions": [{"candidate_id": p["candidate_id"], "prediction": p["prediction"], "alerted": p["alerted"]} for p in m71_p]},
            "candidates": list(cands.values()), "predictions": preds, "m71_ok": ok}


def summary_lines(s: dict) -> list:
    t = s["triggers"]
    out = [f"SUMMARY    tag {s['tag']}, run id {s['run_id']}",
           f"SUMMARY    triggers: {t['rows']} ({t['on']} ON, {t['off']} OFF)"
           + (f"; first ON trigger {t['first_on']['station']} {t['first_on']['utc']} UTC, {t['first_on']['after_m71_origin_s']:+.2f} s from the M7.1 origin (catalog)" if t["first_on"] else ""),
           f"SUMMARY    M7.1: ON triggers from {len(s['m71']['stations_with_on_trigger'])} of 5 stations ({', '.join(s['m71']['stations_with_on_trigger']) or 'none'})"]
    out.append(f"SUMMARY    candidates: {len(s['candidates'])}")
    for c in s["candidates"]:
        out.append(f"SUMMARY      {c['candidate_id'][:8]}  first trigger {c['first_trigger_utc']} UTC ({origin_text(c['first_trigger_ms'])}), up to {c['max_stations']} stations, states {' > '.join(c['states'])}"
                   + (f", catalog event {c['catalog_event_id']}" if c["catalog_event_id"] else ", no catalog match in the window"))
    out.append(f"SUMMARY    predictions: {len(s['predictions'])}")
    for p in s["predictions"]:
        out.append(f"SUMMARY      candidate {p['candidate_id'][:8]}: M {p['prediction']:.2f} predicted ({p['model']}), alerted {p['alerted']}")
    out.append("SUMMARY    rows in the output files: " + ", ".join(f"{k} {v}" for k, v in s["counts"].items()))
    for p in s["m71"]["predictions"]:
        out.append(f"SUMMARY    M7.1 prediction M {p['prediction']:.2f} (system), next to {M71_REFERENCE_PREDICTION} of run p6-lat-m71-a")
    out.append(f"SUMMARY    M7.1 check (5 stations, a candidate starting after the origin, its prediction): {'OK' if s['m71_ok'] else 'NOT MET'}")
    return out


# ---------------------------------------------------------------------------------------------- the warm-up
def last_batch_end(lines: list) -> dict:
    """{topic: {partition: offset}} of the last 'BATCH {...}' line of a job log (launch.py: 'end' is the JSON of the end offsets)."""
    for line in reversed(lines):
        if line.startswith("BATCH {"):
            try:
                end = json.loads(line[6:])["end"]
                end = json.loads(end) if isinstance(end, str) else end
                return {t: {str(p): int(o) for p, o in parts.items()} for t, parts in end.items()}
            except (ValueError, KeyError, TypeError, AttributeError):
                continue
    return {}


def covers(consumed: dict, target: dict) -> bool:
    return all(int(consumed.get(p, -1)) >= int(o) for p, o in target.items())


def warmup_step(state: dict, offsets: list, uc1_end: dict, uc4_end: dict, now_ms: int, wall_zero_ms: int, topics: dict) -> dict:
    """One step of the warm-up check; returns the new state.
    offsets: the follower's offsets records (t_ms, partitions{wave, catalog, triggers}); uc1_end / uc4_end: last_batch_end of the job logs;
    topics: {"wave", "catalog", "triggers"} names. The warm-up is what the producers sent before the wall zero: the end offsets of the waveform and
    catalog topics in the last follower record at least 1 s before the wall zero ('stable' if a record 1.5 s or more before that has the same).
    UC1 has read it when its offsets reach the waveform targets; the UC2+UC4 job when it has read the catalog targets and the trigger topic up to its
    end offsets in the first follower record after UC1 had read the warm-up. Times are those of the step that saw it (steps of about 2 s)."""
    s = dict(state or {})
    s.setdefault("phase", "targets")
    recs = sorted((r for r in offsets if isinstance(r.get("partitions"), dict)), key=lambda r: r["t_ms"])
    if s["phase"] == "targets":
        if now_ms < wall_zero_ms:
            return s
        before = [r for r in recs if r["t_ms"] <= wall_zero_ms - 1000]
        if not before:
            s["phase"] = "failed"
            s["reason"] = "no offsets record of the follower before the wall zero"
            return s
        t = before[-1]
        earlier = [r for r in before if r["t_ms"] <= t["t_ms"] - 1500]
        s["wave_target"], s["catalog_target"] = t["partitions"]["wave"], t["partitions"]["catalog"]
        s["stable"] = bool(earlier) and earlier[-1]["partitions"]["wave"] == t["partitions"]["wave"] and earlier[-1]["partitions"]["catalog"] == t["partitions"]["catalog"]
        s["warmup_messages"] = {"wave": sum(t["partitions"]["wave"].values()), "catalog": sum(t["partitions"]["catalog"].values())}
        s["phase"] = "uc1"
    if s["phase"] == "uc1" and covers(uc1_end.get(topics["wave"], {}), s["wave_target"]):
        s["uc1_wall_ms"] = now_ms
        s["phase"] = "triggers"
    if s["phase"] == "triggers":
        after = [r for r in recs if r["t_ms"] >= s["uc1_wall_ms"]]
        if after:
            s["triggers_target"] = after[0]["partitions"]["triggers"]
            s["phase"] = "uc4"
    if s["phase"] == "uc4":
        u = uc4_end
        if covers(u.get(topics["catalog"], {}), s["catalog_target"]) and covers(u.get(topics["triggers"], {}), s["triggers_target"]):
            s["consumed_wall_ms"] = now_ms
            m71_wall = wall_zero_ms + (M71_ORIGIN_MS - iso_ms(ALIGN_AT))
            s["before_m71_wall_s"] = round((m71_wall - now_ms) / 1000, 1)
            s["before_m71"] = now_ms < m71_wall
            s["phase"] = "done"
    return s


# ---------------------------------------------------------------------------------------------- the trigger rows against 8g
M71_REFERENCE_PREDICTION = 4.76          # p6-lat-m71-a (docs/results/p6e-m71-a-latency.json, 4.759)
REF_8G_DUMPS = ("out/demo/p8g_a_triggers_b64.txt", "out/demo/p8g_b_triggers_b64.txt")   # 8g runs a and b, window 03:17:00 to 03:22:00 (local, not committed)
REF_8G = "docs/results/p8g-m71-triggers.json"  # the committed reference: written from REF_8G_DUMPS by 'make-ref-8g'
REF_EXCLUDED = ("run_id", "emitted_wall_ms")   # trigger_id is seed|kind|ms (uc1_triggers.py), not derived from the run id: it is compared
REF_FIELDS = ("trigger_id", "seed_id", "kind", "trigger_event_ms", "peak_ratio")
COMPARISON_SKIPPED = 3                          # exit code of compare-8g when the reference file is missing


def reference_from_dumps(dumps: dict) -> dict:
    """The committed 8g reference: the trigger rows from the M7.1 origin on, equal in every dump (apart from REF_EXCLUDED), sorted."""
    picked = {}
    for name, rows in dumps.items():
        picked[name] = sorted(({k: r[k] for k in REF_FIELDS} for r in rows if int(r["trigger_event_ms"]) >= M71_ORIGIN_MS),
                              key=lambda r: (r["trigger_event_ms"], r["seed_id"], r["kind"]))
    first = next(iter(picked.values()), [])
    if not first or any(v != first for v in picked.values()):
        raise ValueError("the 8g dumps differ from the M7.1 origin on, or are empty: no reference written")
    return {"what": "UC1 trigger rows from the M7.1 origin (2019-07-06T03:19:53Z) on, 8g runs a and b (window 03:17:00 to 03:22:00 UTC, "
                    "5 dev stations, rules v1); equal in both runs",
            "sources": sorted(os.path.basename(n) for n in dumps),
            "written_by": "python -B scripts/demo_lib.py make-ref-8g",
            "excluded_fields": list(REF_EXCLUDED), "fields": list(REF_FIELDS), "rows": first}


def dump_reference(ref: dict) -> str:
    """Readable JSON: one line per row."""
    head = {k: v for k, v in ref.items() if k != "rows"}
    body = json.dumps(head, indent=1)[:-2]
    rows = ",\n".join("  " + json.dumps(r, sort_keys=False) for r in ref["rows"])
    return body + ',\n "rows": [\n' + rows + "\n ]\n}\n"


def load_reference(text: str) -> list:
    return [dict(r) for r in json.loads(text)["rows"]]


def load_file_dump(text: str) -> list:
    """Rows of a dump written as 'FILE <hdfs path>' lines, each followed by one line with the base64 of that Avro file (8g)."""
    import fastavro
    lines = text.splitlines()
    rows = []
    for i, line in enumerate(lines):
        if line.startswith("FILE ") and line.strip().endswith(".avro") and i + 1 < len(lines):
            rows += [dict(r) for r in fastavro.reader(io.BytesIO(base64.b64decode(lines[i + 1].strip())))]
    return rows


def compare_triggers_from_origin(rows: list, ref: list) -> dict:
    """The trigger rows from the M7.1 origin on against a reference run, apart from REF_EXCLUDED (and the partition values and file name)."""
    def norm(r):
        return json.dumps({k: r[k] for k in ("trigger_id", "seed_id", "kind", "trigger_event_ms", "peak_ratio")}, sort_keys=True)
    a = collections.Counter(norm(r) for r in rows if int(r["trigger_event_ms"]) >= M71_ORIGIN_MS)
    b = collections.Counter(norm(r) for r in ref if int(r["trigger_event_ms"]) >= M71_ORIGIN_MS)
    only_demo, only_ref = sorted((a - b).elements()), sorted((b - a).elements())
    return {"rows_demo": sum(a.values()), "rows_ref": sum(b.values()), "only_demo": only_demo, "only_ref": only_ref,
            "same": not only_demo and not only_ref, "excluded_fields": list(REF_EXCLUDED)}


# ---------------------------------------------------------------------------------------------- Hive: sql/demo.sql and the database guard
def sections(sql_text: str) -> list:
    """'-- @ddl' and '-- @query <name>: <title>' sections of sql/demo.sql -> [(kind, name, title, body)]."""
    out, cur = [], None
    for line in sql_text.splitlines():
        m = re.match(r"^--\s*@(ddl|query)\s*(?:(\w+)\s*:\s*(.*))?$", line.strip())
        if m:
            cur = [m.group(1), m.group(2) or "ddl", (m.group(3) or "").strip(), []]
            out.append(cur)
        elif cur is not None:
            cur[3].append(line)
    return [(k, n, t, "\n".join(b).strip() + "\n") for k, n, t, b in out]


def render(sql_text: str, tag: str) -> str:
    n = names(tag)
    return sql_text.replace("{{OUT}}", n["out"]).replace("{{RUN_ID}}", n["run_id"]).replace("{{EVIDENCE_RUN}}", EVIDENCE_RUN) \
        .replace("{{M71_FROM}}", str(M71_ORIGIN_MS)).replace("{{M71_TO}}", str(M71_ORIGIN_MS + M71_WINDOW_MS))


def statements(sql_text: str) -> list:
    body = "\n".join(line for line in sql_text.splitlines() if not line.strip().startswith("--"))
    return [s.strip() for s in body.split(";") if s.strip()]


_TARGETS = [
    (re.compile(r"^CREATE\s+EXTERNAL\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?([\w.`]+)", re.I), "table"),
    (re.compile(r"^DROP\s+TABLE\s+(?:IF\s+EXISTS\s+)?([\w.`]+)", re.I), "table"),
    (re.compile(r"^ALTER\s+TABLE\s+([\w.`]+)", re.I), "table"),
    (re.compile(r"^MSCK\s+(?:REPAIR\s+)?TABLE\s+([\w.`]+)", re.I), "table"),
    (re.compile(r"^CREATE\s+DATABASE\s+(?:IF\s+NOT\s+EXISTS\s+)?([\w`]+)", re.I), "database"),
]
_READ_ONLY = re.compile(r"^(SELECT|WITH|SHOW|DESCRIBE|DESC|EXPLAIN|SET\s+hive\.)", re.I)


def guard(sql_text: str) -> list:
    """Problems of a SQL text for the demo: every statement that changes something must name a table of database demo (qualified), or create
    database demo; a table is only ever EXTERNAL and never purges its files; reads (SELECT, SHOW, DESCRIBE) may name any table."""
    problems = []
    for st in statements(sql_text):
        flat = " ".join(st.split())
        if re.search(r"external\.table\.purge'?\s*=\s*'?true", flat, re.I):
            problems.append(f"purges files: {flat[:80]}")
        if _READ_ONLY.match(flat):
            continue
        for rx, kind in _TARGETS:
            m = rx.match(flat)
            if m:
                name = m.group(1).replace("`", "").lower()
                if kind == "database" and name != "demo":
                    problems.append(f"creates database {name}, not demo")
                if kind == "table" and not re.match(r"^demo\.\w+$", name):
                    problems.append(f"touches {name}, a table outside database demo")
                break
        else:
            problems.append(f"not allowed in the demo: {flat[:80]}")
    return problems


def check_external(describe_text: str) -> str:
    """'' when DESCRIBE FORMATTED shows an external table that does not purge its files; else the reason."""
    if "EXTERNAL_TABLE" not in describe_text:
        return "not an external table"
    if re.search(r"external\.table\.purge\s+true", describe_text, re.I) or re.search(r"external\.table\.purge'?\s*=\s*'?true", describe_text, re.I):
        return "external.table.purge is true"
    return ""


def hive_counts(tsv: str, file_counts: dict) -> dict:
    """The counts query (one row 'table<TAB>n' per demo table, header first) against the rows read from the files."""
    hive = {}
    for line in tsv.splitlines():
        p = line.strip().split("\t")
        if len(p) == 2 and p[1].isdigit():
            hive[p[0].strip()] = int(p[1])
    rows = [{"table": t, "hive": hive.get(t), "files": file_counts.get(t), "equal": hive.get(t) == file_counts.get(t)} for t in DEMO_TABLES]
    return {"rows": rows, "equal": all(r["equal"] for r in rows)}


# ---------------------------------------------------------------------------------------------- two runs
def normalize(table: str, row: dict) -> str:
    drop = set(EXCLUDED.get(table, ("run_id",))) | {FILE_FIELD}
    return json.dumps({k: v for k, v in row.items() if k not in drop}, sort_keys=True, default=str)


def compare(a: dict, b: dict, tables=("triggers_avro", "candidates_avro", "predictions_avro", "candidate_transitions_avro", "station_health_avro")) -> dict:
    out = {"excluded_fields": {t: list(EXCLUDED[t]) + [FILE_FIELD] for t in tables}, "tables": {}, "same": True}
    for t in tables:
        ca = collections.Counter(normalize(t, r) for r in a.get(t, []))
        cb = collections.Counter(normalize(t, r) for r in b.get(t, []))
        only_a, only_b = list((ca - cb).elements()), list((cb - ca).elements())
        out["tables"][t] = {"rows_a": sum(ca.values()), "rows_b": sum(cb.values()), "only_a": only_a, "only_b": only_b, "same": not only_a and not only_b}
        out["same"] = out["same"] and out["tables"][t]["same"]
    return out


def latest(directory: str) -> str:
    """The tag of the latest demo run whose summary says completed (demo_<tag>_summary.json in out/demo)."""
    best = ""
    for f in os.listdir(directory) if os.path.isdir(directory) else []:
        m = re.match(r"^demo_(\d{8}-\d{6})_summary\.json$", f)
        if not m:
            continue
        try:
            with open(os.path.join(directory, f), encoding="utf-8-sig") as fh:
                if json.load(fh).get("completed") is True and m.group(1) > best:
                    best = m.group(1)
        except (OSError, ValueError):
            continue
    return best


# ---------------------------------------------------------------------------------------------- the view loop (command line)
def read_new_lines(path: str, pos: int):
    if not os.path.exists(path):
        return [], pos
    with open(path, "rb") as f:
        f.seek(pos)
        data = f.read()
    cut = data.rfind(b"\n")
    if cut < 0:
        return [], pos
    return data[:cut].decode("utf-8", "replace").splitlines(), pos + cut + 1


def run_view(a) -> int:
    view = View(a.wall_zero)
    pos, done_polls = 0, set()
    end = time.time() + a.max_seconds
    log = open(a.log, "a", encoding="utf-8", newline="\n")

    def emit(lines, now_ms):
        for line in lines:
            sys.stdout.write(line + "\n")
            log.write(json.dumps({"t_ms": now_ms, "line": line}) + "\n")
        sys.stdout.flush()
        log.flush()

    while time.time() < end:
        stopping = os.path.exists(a.marker)
        now_ms = int(time.time() * 1000)
        emit(view.tick(now_ms), now_ms)
        if a.warmup and not view.warmup_done_said and os.path.exists(a.warmup):
            try:
                with open(a.warmup, encoding="utf-8-sig") as fh:
                    emit(view.on_warmup(json.load(fh), now_ms), now_ms)
            except (OSError, ValueError):
                pass
        lines, pos = read_new_lines(a.follow, pos)
        for line in lines:
            try:
                emit(view.on_follow(json.loads(line), now_ms), now_ms)
            except (ValueError, KeyError):
                continue
        if os.path.isdir(a.polls):
            for f in sorted(os.listdir(a.polls)):
                if not f.endswith(".txt") or f in done_polls:
                    continue
                done_polls.add(f)
                with open(os.path.join(a.polls, f), encoding="ascii", errors="replace") as fh:
                    tables = decode_dump(fh.read())
                if tables:
                    now_ms = int(time.time() * 1000)
                    emit(view.on_tables(tables, now_ms), now_ms)
        if stopping:
            break
        time.sleep(0.5)
    with open(a.first, "w", encoding="utf-8") as fh:
        json.dump({"wall_zero_ms": a.wall_zero, "first": view.first, "triggers_shown": len(view.seen_triggers),
                   "candidate_states_shown": len(view.seen_cand), "predictions_shown": len(view.seen_pred)}, fh, indent=1)
    log.close()
    return 0


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("names"); p.add_argument("--tag", help="the names of an existing tag (default: a new tag from the date and time)")
    p = sub.add_parser("check-tag"); p.add_argument("--tag", required=True); p.add_argument("--topics", required=True)
    p.add_argument("--hdfs-exists", type=int, required=True); p.add_argument("--local-exists", type=int, default=0)
    p = sub.add_parser("hive-running"); p.add_argument("--text", required=True)
    p = sub.add_parser("demo-jobs"); p.add_argument("--text", required=True)
    p = sub.add_parser("view"); p.add_argument("--wall-zero", type=int, required=True); p.add_argument("--follow", required=True)
    p.add_argument("--polls", required=True); p.add_argument("--marker", required=True); p.add_argument("--log", required=True)
    p.add_argument("--first", required=True); p.add_argument("--max-seconds", type=int, default=1800)
    p.add_argument("--warmup", help="the warm-up status file of demo-run.ps1 (JSON with consumed_wall_ms)")
    p = sub.add_parser("summary"); p.add_argument("--dump", required=True); p.add_argument("--tag", required=True); p.add_argument("--out", required=True)
    p = sub.add_parser("render"); p.add_argument("--tag", required=True); p.add_argument("--dir", required=True)
    p = sub.add_parser("external"); p.add_argument("--text", required=True)
    p = sub.add_parser("hive-counts"); p.add_argument("--text", required=True); p.add_argument("--summary", required=True)
    p = sub.add_parser("compare"); p.add_argument("--a", required=True); p.add_argument("--b", required=True); p.add_argument("--out", required=True)
    p = sub.add_parser("latest"); p.add_argument("--dir", required=True)
    p = sub.add_parser("warmup"); p.add_argument("--tag", required=True); p.add_argument("--wall-zero", type=int, required=True)
    p.add_argument("--follow", required=True); p.add_argument("--uc1", required=True); p.add_argument("--uc4", required=True); p.add_argument("--state", required=True)
    p = sub.add_parser("compare-8g"); p.add_argument("--dump", required=True); p.add_argument("--out", required=True)
    p.add_argument("--ref", help="the reference JSON (default: %s)" % REF_8G)
    p = sub.add_parser("make-ref-8g"); p.add_argument("--dump", action="append", help="default: %s" % ", ".join(REF_8G_DUMPS))
    p.add_argument("--out", default=REF_8G)
    a = ap.parse_args(argv)

    def text(path):
        with open(path, encoding="utf-8-sig", errors="replace") as f:
            return f.read()

    if a.cmd == "names":
        print(json.dumps(names(a.tag or make_tag(datetime.now()))))
        return 0
    if a.cmd == "check-tag":
        r = tag_conflicts(a.tag, text(a.topics).splitlines(), bool(a.hdfs_exists), bool(a.local_exists))
        print(json.dumps({"ok": not r, "reasons": r}))
        return 0 if not r else 1
    if a.cmd == "hive-running":
        m = hive_running(text(a.text))
        print(m or "neither HiveServer2 nor the metastore runs")
        return 1 if m else 0
    if a.cmd == "demo-jobs":
        r = demo_jobs(text(a.text))
        print(", ".join(r) if r else "no demo job runs")
        return 1 if r else 0
    if a.cmd == "view":
        return run_view(a)
    if a.cmd == "summary":
        tables = decode_dump(text(a.dump))
        if tables is None:
            print("SUMMARY    the dump of the output has no TAR block: no summary")
            return 1
        n = names(a.tag)
        s = summarize(tables, a.tag, n["run_id"])
        with open(a.out, "w", encoding="utf-8") as f:
            json.dump(s, f, indent=1)
        print("\n".join(summary_lines(s)))
        return 0
    if a.cmd == "render":
        os.makedirs(a.dir, exist_ok=True)
        files = []
        for kind, name, title, body in sections(render(text(SQL_FILE), a.tag)):
            problems = guard(body)
            if problems:
                print(json.dumps({"ok": False, "section": name, "problems": problems}))
                return 1
            path = os.path.join(a.dir, f"demo_{a.tag}_{name}.sql")
            with open(path, "w", encoding="ascii", newline="\n") as f:
                f.write(body)
            files.append({"kind": kind, "name": name, "title": title, "file": path})
        print(json.dumps({"ok": True, "files": files}))
        return 0
    if a.cmd == "external":
        r = check_external(text(a.text))
        print(r or "external, files are kept")
        return 1 if r else 0
    if a.cmd == "hive-counts":
        with open(a.summary, encoding="utf-8") as f:
            counts = json.load(f)["counts"]
        r = hive_counts(text(a.text), counts)
        print(json.dumps(r))
        return 0 if r["equal"] else 1
    if a.cmd == "compare":
        r = compare(decode_dump(text(a.a)) or {}, decode_dump(text(a.b)) or {})
        with open(a.out, "w", encoding="utf-8") as f:
            json.dump(r, f, indent=1)
        print(json.dumps({t: {k: v for k, v in x.items() if k in ("rows_a", "rows_b", "same")} for t, x in r["tables"].items()} | {"same": r["same"]}))
        return 0 if r["same"] else 1
    if a.cmd == "warmup":
        def lines(path):
            try:
                with open(path, encoding="utf-8", errors="replace") as f:
                    return f.read().splitlines()
            except OSError:
                return []
        state = {}
        if os.path.exists(a.state):
            try:
                state = json.loads(text(a.state))
            except ValueError:
                state = {}
        offsets = []
        for line in lines(a.follow):
            try:
                r = json.loads(line)
            except ValueError:
                continue
            if r.get("kind") == "offsets":
                offsets.append(r)
        n = names(a.tag)
        s = warmup_step(state, offsets, last_batch_end(lines(a.uc1)), last_batch_end(lines(a.uc4)), int(time.time() * 1000), a.wall_zero,
                        {"wave": n["wave"], "catalog": n["catalog"], "triggers": n["triggers"]})
        tmp = a.state + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(s, f)
        os.replace(tmp, a.state)
        print(json.dumps(s))
        return 0
    if a.cmd == "compare-8g":
        ref = a.ref or os.path.join(ROOT, REF_8G)
        if not os.path.exists(ref):
            with open(a.out, "w", encoding="utf-8") as f:
                json.dump({"same": None, "skipped": True, "reason": f"reference file {ref} missing"}, f, indent=1)
            print(f"SUMMARY    trigger rows against 8g: comparison skipped (reference file {os.path.relpath(ref, ROOT)} missing)")
            return COMPARISON_SKIPPED
        rows = (decode_dump(text(a.dump)) or {}).get("triggers_avro", [])
        x = compare_triggers_from_origin(rows, load_reference(text(ref)))
        same = x["same"] and x["rows_ref"] > 0
        with open(a.out, "w", encoding="utf-8") as f:
            json.dump({"same": same, "skipped": False, "ref": ref, "result": x}, f, indent=1)
        print(f"SUMMARY    trigger rows from the M7.1 origin on against 8g runs a and b ({os.path.basename(ref)}): {x['rows_demo']} / {x['rows_ref']}, "
              f"{'equal' if same else 'DIFFERENT'} (excluded: {', '.join(x['excluded_fields'])})")
        for d in x["only_demo"]:
            print(f"SUMMARY      only in the demo: {d}")
        for d in x["only_ref"]:
            print(f"SUMMARY      only in the reference: {d}")
        return 0 if same else 1
    if a.cmd == "make-ref-8g":
        paths = a.dump or [os.path.join(ROOT, p) for p in REF_8G_DUMPS]
        ref = reference_from_dumps({p: load_file_dump(text(p)) for p in paths})
        with open(a.out, "w", encoding="utf-8", newline="\n") as f:
            f.write(dump_reference(ref))
        print(f"{len(ref['rows'])} rows written to {a.out}")
        return 0
    if a.cmd == "latest":
        t = latest(a.dir)
        print(t)
        return 0 if t else 1
    return 2


if __name__ == "__main__":
    sys.exit(main())
