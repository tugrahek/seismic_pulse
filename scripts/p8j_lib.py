"""Phase 8j: the pure logic of the failure drills (scripts/p8j-drill.ps1). No cluster is needed for any function here; tests/test_p8j.py runs
them on simulated input. The command line is what the harness calls.

  python -B scripts/p8j_lib.py first-m71 --follow F                       wall ms at which the follower received the first TRIGGER_ON from the M7.1 origin on
  python -B scripts/p8j_lib.py after --follow F --t-ms MS                 the first message the follower received after MS (any type, and the first trigger)
  python -B scripts/p8j_lib.py compare --ref DUMP --drill DUMP --out F    the 5 tables of a drill run against a reference run (accepted run B)
  python -B scripts/p8j_lib.py restarts --samples F                       StartedAt changes per service in the harness's inspect samples
  python -B scripts/p8j_lib.py verdict-restart --summary F --samples F [--tolerate NAME --issued N]
                                                                          is the demo-run result explained only by the planned restart of NAME (once)?
  python -B scripts/p8j_lib.py leftovers --tag T --containers F --processes F   containers and host processes of one demo run that are still there
  python -B scripts/p8j_lib.py compare-counts --before F --after F        the counts query before and after (per table name, any row order)
"""
import argparse
import collections
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import demo_lib as dl  # noqa: E402
from p8g_ready import RULES_SHA256  # noqa: E402

# station_health fields that describe how the chunks arrived (order and delay against the event clock), not what the data holds:
# mean_delay_ms (event clock minus chunk end on arrival), duplicates (a chunk start seen twice), chunks_too_late (a chunk older than the
# end of what was already released). chunks and gap_seconds describe the data and must be equal.
ARRIVAL_FIELDS = ("mean_delay_ms", "duplicates", "chunks_too_late")
SH_KEY = ("seed_id", "minute_event_ms")
RESTART_GUARD = "a service restarted"
OTHER_TABLES = ("triggers_avro", "candidates_avro", "predictions_avro", "candidate_transitions_avro")


def follow_messages(lines):
    out = []
    for line in lines:
        try:
            r = json.loads(line)
        except ValueError:
            continue
        if r.get("kind") == "msg" and isinstance(r.get("value"), dict):
            out.append(r)
    return out


def first_m71_trigger_ms(lines):
    """Wall ms at which the follower received the first TRIGGER_ON whose data time is at or after the M7.1 origin, or None."""
    for r in follow_messages(lines):
        v = r["value"]
        if v.get("type") == "trigger" and v.get("kind") == "TRIGGER_ON" and int(v.get("trigger_event_ms", 0)) >= dl.M71_ORIGIN_MS:
            return int(r["t_ms"])
    return None


def first_after(lines, t_ms):
    """The first message (any type) and the first trigger the follower received after t_ms: {"any": {...}|None, "trigger": {...}|None}."""
    res = {"any": None, "trigger": None}
    for r in follow_messages(lines):
        if int(r["t_ms"]) <= t_ms:
            continue
        if res["any"] is None:
            res["any"] = {"t_ms": int(r["t_ms"]), "offset": r.get("offset"), "type": r["value"].get("type")}
        if res["trigger"] is None and r["value"].get("type") == "trigger":
            res["trigger"] = {"t_ms": int(r["t_ms"]), "offset": r.get("offset"), "seed_id": r["value"].get("seed_id"),
                              "kind": r["value"].get("kind"), "trigger_event_ms": r["value"].get("trigger_event_ms")}
    return res


def duplicate_rows(tables: dict) -> dict:
    """Per table: rows that occur more than once (every field compared except the file name)."""
    out = {}
    for t in dl.DEMO_TABLES:
        c = collections.Counter(json.dumps({k: v for k, v in r.items() if k != dl.FILE_FIELD}, sort_keys=True, default=str) for r in tables.get(t, []))
        out[t] = sum(n - 1 for n in c.values() if n > 1)
    return out


def station_health_diff(ref_rows: list, drill_rows: list) -> dict:
    """Rows matched by (seed_id, minute_event_ms); every field that differs, with both values. ok: same keys and only ARRIVAL_FIELDS differ."""
    skip = set(dl.EXCLUDED["station_health_avro"]) - set(ARRIVAL_FIELDS) | {dl.FILE_FIELD}

    def index(rows):
        d = collections.defaultdict(list)
        for r in rows:
            d[tuple(r[k] for k in SH_KEY)].append(r)
        return d
    a, b = index(ref_rows), index(drill_rows)
    diffs, multi = [], [list(k) for k, v in list(a.items()) + list(b.items()) if len(v) > 1]
    for k in sorted(set(a) & set(b)):
        ra, rb = a[k][0], b[k][0]
        for f in sorted(set(ra) | set(rb)):
            if f in skip or f in SH_KEY:
                continue
            if ra.get(f) != rb.get(f):
                diffs.append({"seed_id": k[0], "minute_event_ms": k[1], "field": f, "reference": ra.get(f), "drill": rb.get(f)})
    only_ref = [list(k) for k in sorted(set(a) - set(b))]
    only_drill = [list(k) for k in sorted(set(b) - set(a))]
    other = [d for d in diffs if d["field"] not in ARRIVAL_FIELDS]
    return {"rows_reference": len(ref_rows), "rows_drill": len(drill_rows), "only_reference": only_ref, "only_drill": only_drill,
            "keys_more_than_once": multi, "differences": diffs, "arrival_fields": list(ARRIVAL_FIELDS),
            "fields_differing": sorted({d["field"] for d in diffs}), "non_arrival_differences": other,
            "ok": not only_ref and not only_drill and not multi and not other}


def compare_drill(ref: dict, drill: dict) -> dict:
    """The drill run against the reference run: the 4 tables as in 8i (demo_lib.compare, same excluded fields), station_health by key with its
    arrival fields listed, and duplicate rows inside the drill run."""
    base = dl.compare(ref, drill, tables=OTHER_TABLES)
    sh = station_health_diff(ref.get("station_health_avro", []), drill.get("station_health_avro", []))
    dup = duplicate_rows(drill)
    tables = {t: {k: v for k, v in x.items() if k in ("rows_a", "rows_b", "same", "only_a", "only_b")} for t, x in base["tables"].items()}
    ok = base["same"] and sh["ok"] and not any(dup.values())
    return {"ok": ok, "tables": tables, "excluded_fields": base["excluded_fields"], "station_health": sh, "duplicate_rows_in_drill": dup}


def restarts(samples_lines) -> dict:
    """Restarts per service in the harness's samples ({"t":..., "state": {name: "<StartedAt> <Running>"}}): a change of StartedAt of a service
    that was seen running before. The first start of a stopped service (demo-start brings the cluster up after the harness began sampling) is not
    a restart; drill 1 of 8j first counted it as one."""
    last, was_running, n = {}, set(), collections.Counter()
    for line in samples_lines:
        try:
            s = json.loads(line)
        except ValueError:
            continue
        for name, st in (s.get("state") or {}).items():
            parts = (st or "").split(" ")
            started, running = parts[0], len(parts) > 1 and parts[1] == "true"
            if not started:
                continue
            if name in last and last[name] != started and name in was_running:
                n[name] += 1
            last[name] = started
            if running:
                was_running.add(name)
    return {k: n.get(k, 0) for k in sorted(last)}


def verdict_restart(summary: dict, changes: dict, tolerate: str = "", issued: int = 0) -> dict:
    """demo-run marks any restart of a service as a guard ('a service restarted', exit 1). The harness accepts that result only when it was
    started with -TolerateRestart NAME: exactly the guard 'a service restarted' fired, NAME restarted exactly once (the harness issued one
    restart), no other service restarted, and every other check of demo-run passed."""
    guards = list(summary.get("guards_fired") or [])
    changed = {k: v for k, v in changes.items() if v}
    other_ok = bool(summary.get("run", {}) and summary["run"].get("m71_ok")) and summary.get("seis_topics_after") == 0 and \
        summary.get("comparison_8g") != "different" and summary.get("warmup_before_m71") is True and not summary.get("aborted") and \
        summary.get("rules_sha256_after") == RULES_SHA256 and not summary.get("oom_events")
    if summary.get("completed") is True and not changed:
        return {"accepted": True, "reason": "demo-run completed, no service restarted", "guards": guards, "restarts": changed}
    if not tolerate:
        return {"accepted": False, "reason": "demo-run did not complete and no restart is tolerated", "guards": guards, "restarts": changed}
    reasons = []
    if guards != [RESTART_GUARD]:
        reasons.append(f"guards fired {guards}, tolerated only ['{RESTART_GUARD}']")
    if changed != {tolerate: 1}:
        reasons.append(f"restarts seen {changed}, tolerated only {{'{tolerate}': 1}}")
    if issued != 1:
        reasons.append(f"the harness issued {issued} restarts, tolerated 1")
    if not other_ok:
        reasons.append("another check of demo-run failed (M7.1, seis.* topics, 8g comparison, warm-up, abort)")
    return {"accepted": not reasons, "reason": "; ".join(reasons) or f"only the planned restart of {tolerate} (once)", "guards": guards, "restarts": changed}


def parse_counts(lines: list) -> dict:
    """The counts query of sql/demo.sql (tsv2: a header 'demo_table<TAB>n', then one row per table) -> {"counts": {table: n}, "problems": [...]}.
    The query has no ORDER BY, so the row order is not part of the result. A table named twice or a row that does not parse is a problem."""
    counts, problems = {}, []
    for line in lines:
        s = str(line).strip()
        if not s or s.replace(" ", "").lower() == "demo_table\tn".replace(" ", ""):
            continue
        parts = s.split("\t")
        if len(parts) != 2 or not parts[1].strip().isdigit():
            problems.append(f"row does not parse: {s[:80]}")
            continue
        t, n = parts[0].strip(), int(parts[1])
        if t in counts:
            problems.append(f"table named twice: {t}")
        counts[t] = n
    return {"counts": counts, "problems": problems}


def compare_counts(before: list, after: list, expected_tables=dl.DEMO_TABLES) -> dict:
    """Drill 2: the counts before the kill against the counts after the recovery, per table name and independent of the row order. Every table of
    expected_tables must be there exactly once on both sides, no other table, and the counts equal."""
    a, b = parse_counts(before), parse_counts(after)
    problems = [f"before: {p}" for p in a["problems"]] + [f"after: {p}" for p in b["problems"]]
    for side, c in (("before", a["counts"]), ("after", b["counts"])):
        problems += [f"{side}: table missing: {t}" for t in expected_tables if t not in c]
        problems += [f"{side}: table not expected: {t}" for t in sorted(c) if t not in expected_tables]
    for t in expected_tables:
        if t in a["counts"] and t in b["counts"] and a["counts"][t] != b["counts"][t]:
            problems.append(f"{t}: {a['counts'][t]} before, {b['counts'][t]} after")
    return {"equal": not problems, "before": a["counts"], "after": b["counts"], "problems": problems}


def leftovers(tag: str, containers: list, processes: list) -> dict:
    """Containers (docker ps -a: 'name|image|command') and host processes ('pid|command line') of the demo run TAG that still exist."""
    c = [l.split("|", 1)[0] for l in containers if l.strip() and (tag in l)]
    p = [l for l in processes if l.strip() and tag in l]
    return {"containers": c, "processes": p, "none_left": not c and not p}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("first-m71"); p.add_argument("--follow", required=True)
    p = sub.add_parser("after"); p.add_argument("--follow", required=True); p.add_argument("--t-ms", type=int, required=True)
    p = sub.add_parser("compare"); p.add_argument("--ref", required=True); p.add_argument("--drill", required=True); p.add_argument("--out", required=True)
    p = sub.add_parser("restarts"); p.add_argument("--samples", required=True)
    p = sub.add_parser("verdict-restart"); p.add_argument("--summary", required=True); p.add_argument("--samples", required=True)
    p.add_argument("--tolerate", default=""); p.add_argument("--issued", type=int, default=0)
    p = sub.add_parser("leftovers"); p.add_argument("--tag", required=True); p.add_argument("--containers", required=True); p.add_argument("--processes", required=True)
    p = sub.add_parser("compare-counts"); p.add_argument("--before", required=True); p.add_argument("--after", required=True)
    a = ap.parse_args(argv)

    def lines(path):
        try:
            with open(path, encoding="utf-8-sig", errors="replace") as f:
                return f.read().splitlines()
        except OSError:
            return []

    if a.cmd == "first-m71":
        t = first_m71_trigger_ms(lines(a.follow))
        print(t if t is not None else "")
        return 0 if t is not None else 1
    if a.cmd == "after":
        print(json.dumps(first_after(lines(a.follow), a.t_ms)))
        return 0
    if a.cmd == "compare":
        ref = dl.decode_dump("\n".join(lines(a.ref)))
        drill = dl.decode_dump("\n".join(lines(a.drill)))
        if ref is None or drill is None:
            print(json.dumps({"ok": False, "reason": "a dump has no TAR block"}))
            return 1
        r = compare_drill(ref, drill)
        with open(a.out, "w", encoding="utf-8") as f:
            json.dump(r, f, indent=1, default=str)
        print(json.dumps({"ok": r["ok"], "tables": {t: {k: x[k] for k in ("rows_a", "rows_b", "same")} for t, x in r["tables"].items()},
                          "station_health": {k: r["station_health"][k] for k in ("rows_reference", "rows_drill", "fields_differing", "ok")},
                          "duplicate_rows_in_drill": r["duplicate_rows_in_drill"]}, default=str))
        return 0 if r["ok"] else 1
    if a.cmd == "restarts":
        print(json.dumps(restarts(lines(a.samples))))
        return 0
    if a.cmd == "verdict-restart":
        with open(a.summary, encoding="utf-8-sig") as f:
            summary = json.load(f)
        v = verdict_restart(summary, restarts(lines(a.samples)), a.tolerate, a.issued)
        print(json.dumps(v))
        return 0 if v["accepted"] else 1
    if a.cmd == "compare-counts":
        r = compare_counts(lines(a.before), lines(a.after))
        print(json.dumps(r))
        return 0 if r["equal"] else 1
    if a.cmd == "leftovers":
        r = leftovers(a.tag, lines(a.containers), lines(a.processes))
        print(json.dumps(r))
        return 0 if r["none_left"] else 1
    return 2


if __name__ == "__main__":
    sys.exit(main())
