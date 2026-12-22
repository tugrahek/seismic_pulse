"""Phase 8g: the pure logic of scripts/demo-start.ps1 (checks of the clean start, the readiness summary, the exit code) and of the time-to-first-trigger run
(scripts/p8g-ttft.ps1). Nothing here starts a container or touches Docker, HDFS or /seismic: the PowerShell scripts collect raw text and call this file to judge it, so
the judgement can be tested on the host.

  p8g_ready.py check <name> [--text FILE] [--arg KEY=VALUE ...]   prints one JSON line {name, ok, detail, hint}; exit code 0 for ok, 1 for FAIL
  p8g_ready.py summary --file RESULTS.jsonl                       prints one line per check (OK or FAIL, seconds) and READY / NOT READY; exit code 0 only for READY

Checks (names): power, keepawake, space, docker, images, rules, jobs, services, hive, hdfs, seismic, kafka, tables, runs, plus timeout (a wait that ran out)."""
from __future__ import annotations

import argparse
import json
import re
import sys

RULES_SHA256 = "83a631c1e2ae6823a228f4bf08264567c45968c11eba6e773eabe88b00586eb3"
# the 9 tables of the serving layer that hold the experiment (the counts of the serve session); the views and region_profiles_pq are not part of this check
HIVE_TABLES = ("triggers_avro", "candidates_avro", "station_health_avro", "predictions_avro", "triggers_pq", "candidates_pq", "station_health_pq",
               "candidate_transitions_avro", "experiment_runs")
EVIDENCE_IDS = ("p8-0717-live", "p8-0717-bounded")          # two evidence run ids whose experiment_runs rows the small Hive query must return
IMAGES = ("seismic-spark:4.0.2", "seismic-replay:1")
ORDER = ("power", "keepawake", "space", "docker", "images", "rules", "jobs", "services", "hive", "hdfs", "seismic", "kafka", "tables", "runs")
NO_HIVE = tuple(n for n in ORDER if n not in ("hive", "tables", "runs"))      # the checks required with -NoHive
HINTS = {
    "power": "plug in the mains adapter and run again",
    "keepawake": "run the script from a normal PowerShell window (it asks Windows to stay awake) and run again",
    "space": "free space on C: (at least 4 GB) or D: (at least 10 GB) and run again",
    "docker": "start Docker Desktop by hand, wait until its engine is running, and run again",
    "images": "build or pull the missing image (docker/spark, docker/replay); nothing else is started",
    "rules": "conf/rules.v1.json differs from the accepted file: restore it with git checkout conf/rules.v1.json",
    "jobs": "a job container is still running: wait for it or stop it with docker stop <name>, then run again",
    "services": "the container does not exist or did not become healthy: see docker logs <name>; create it once with scripts/compose.ps1 up -d (the owner decides)",
    "hive": "metastore or HiveServer2 did not become healthy: see docker logs seismic-hiveserver2-1 (HiveServer2 needs up to 10 minutes after a cold start); run again or use -NoHive",
    "hdfs": "wait for the NameNode to leave safe mode (about a minute after a start); with missing blocks stop and ask before anything else",
    "seismic": "/seismic is not readable: check the NameNode and DataNode logs",
    "kafka": "Kafka does not answer: check docker logs seismic-kafka-1",
    "tables": "register the missing table with scripts/hive-register.ps1 (sql/serving.sql)",
    "runs": "experiment_runs does not have the expected rows: the serving layer is not registered; run scripts/hive-register.ps1",
    "timeout": "a wait ran out: see the log below out/demo",
}


def result(name: str, ok: bool, detail: str, hint: str | None = None) -> dict:
    return {"name": name, "ok": bool(ok), "detail": detail, "hint": "" if ok else (hint or HINTS.get(name, ""))}


# ---------------------------------------------------------------------------------------------------- the checks (pure)
def check_power(line: str) -> dict:
    return result("power", line.strip() == "Online", f"power line {line.strip() or 'unknown'}")


def check_keepawake(flag: str) -> dict:
    return result("keepawake", flag.strip().lower() in ("true", "1"), f"keep-awake requested: {flag.strip()}")


def check_space(c_free_gb: float, d_free_gb: float, min_c: float = 4.0, min_d: float = 10.0) -> dict:
    ok = c_free_gb >= min_c and d_free_gb >= min_d
    bad = [f"C: {c_free_gb:.1f} GB < {min_c:g}" if c_free_gb < min_c else "", f"D: {d_free_gb:.1f} GB < {min_d:g}" if d_free_gb < min_d else ""]
    return result("space", ok, f"C: {c_free_gb:.1f} GB, D: {d_free_gb:.1f} GB free" + ("" if ok else " (" + "; ".join(b for b in bad if b) + ")"))


def check_docker(info_rc: int, version: str = "") -> dict:
    return result("docker", info_rc == 0, f"engine reachable{(' (' + version.strip() + ')') if version.strip() else ''}" if info_rc == 0 else f"engine not reachable (docker info exit {info_rc})")


def check_images(present: dict[str, bool]) -> dict:
    missing = [i for i in IMAGES if not present.get(i)]
    return result("images", not missing, "images present: " + ", ".join(IMAGES) if not missing else "missing images: " + ", ".join(missing))


def check_rules(actual: str, expected: str = RULES_SHA256) -> dict:
    a = actual.strip().lower()
    return result("rules", bool(a) and a == expected, "conf/rules.v1.json SHA-256 equals the accepted file" if a == expected else f"conf/rules.v1.json SHA-256 is {a or 'empty'}, not the accepted file")


def check_jobs(names_text: str) -> dict:
    """names_text: the names of the running containers, one per line. A job container is a seismic container that is not one of the five services."""
    services = ("seismic-namenode-1", "seismic-datanode-1", "seismic-kafka-1", "seismic-metastore-1", "seismic-hiveserver2-1")
    jobs = [n.strip() for n in names_text.splitlines() if n.strip().startswith("seismic-") and n.strip() not in services and n.strip() != "seismic-hiveclient" and n.strip() != "seismic-hdfsclient"]
    return result("jobs", not jobs, "no job container is running" if not jobs else "job containers running: " + ", ".join(jobs))


def check_services(states: dict[str, str], wanted: list[str], name: str = "services") -> dict:
    """states: container -> 'healthy' / 'starting' / 'unhealthy' / 'missing' / 'exited' ..."""
    bad = [f"{n} {states.get(n, 'missing')}" for n in wanted if states.get(n) != "healthy"]
    return result(name, not bad, "healthy: " + ", ".join(wanted) if not bad else "not healthy: " + "; ".join(bad))


def check_hdfs(safemode_text: str, report_text: str) -> dict:
    """'Safe mode is OFF' and every 'Missing blocks' line (also '... (with replication factor 1)') equal to 0; a missing line is a failure (nothing is assumed)."""
    off = "safe mode is off" in safemode_text.lower()
    miss = [int(m) for m in re.findall(r"missing blocks[^:\n]*:\s*(\d+)", report_text, flags=re.I)]
    ok = off and bool(miss) and all(m == 0 for m in miss)
    why = []
    if not off:
        why.append("safe mode is not OFF" if safemode_text.strip() else "no answer on safe mode")
    if not miss:
        why.append("no 'Missing blocks' line in the report")
    elif any(miss):
        why.append(f"missing blocks {max(miss)}")
    return result("hdfs", ok, "safe mode OFF, missing blocks 0" if ok else "; ".join(why))


def check_seismic(rc: int, text: str) -> dict:
    dirs = [l for l in text.splitlines() if l.startswith("d")]
    return result("seismic", rc == 0 and len(dirs) > 0, f"/seismic readable ({len(dirs)} entries)" if rc == 0 and dirs else f"/seismic not readable (exit {rc})")


def check_kafka(rc: int, text: str) -> dict:
    topics = [l.strip() for l in text.splitlines() if l.strip()]
    seis = [t for t in topics if t.startswith("seis.")]
    return result("kafka", rc == 0, f"Kafka answers, {len(topics)} topics listed, {len(seis)} seis.* topics" if rc == 0 else f"Kafka did not answer (exit {rc})")


def check_tables(show_tables_text: str, wanted: tuple[str, ...] = HIVE_TABLES) -> dict:
    have = {l.strip() for l in show_tables_text.splitlines() if l.strip()}
    missing = [t for t in wanted if t not in have]
    return result("tables", not missing, f"{len(wanted)} Hive tables exist" if not missing else "missing tables: " + ", ".join(missing))


def check_runs(query_text: str, ids: tuple[str, ...] = EVIDENCE_IDS) -> dict:
    """query_text: the tsv of 'SELECT run_id, count(*) ... GROUP BY run_id' (header row first); every id has exactly one row."""
    rows = {}
    for line in query_text.splitlines():
        p = line.strip().split("\t")
        if len(p) == 2 and p[1].isdigit():
            rows[p[0]] = int(p[1])
    bad = [f"{i} has {rows.get(i, 0)} rows" for i in ids if rows.get(i, 0) != 1]
    return result("runs", not bad, f"experiment_runs has one row for each of {', '.join(ids)}" if not bad else "; ".join(bad))


def timeout_result(what: str, seconds: float) -> dict:
    return result("timeout", False, f"timeout after {seconds:.0f} s waiting for {what}", f"{what}: see the log below out/demo; run the script again, nothing was changed")


# ---------------------------------------------------------------------------------------------------- the summary and the exit code
def summarize(results: list[dict], required: tuple[str, ...] = ORDER) -> tuple[str, int]:
    """results: dicts with name, ok, detail, hint and seconds. One line per check, then READY or NOT READY with the first failed check and what to do. A required check
    that has no result counts as failed (nothing is assumed). The exit code is 0 only for READY."""
    lines = [f"{'OK  ' if r['ok'] else 'FAIL'} {r['name']:<10} {r.get('seconds', 0):>7.1f} s  {r['detail']}" for r in results]
    failed = [r for r in results if not r["ok"]]
    absent = [n for n in required if n not in {r["name"] for r in results}]
    if failed:
        f = failed[0]
        lines.append(f"NOT READY: {f['name']} failed ({f['detail']}). What to do: {f['hint']}")
        return "\n".join(lines), 1
    if absent:
        lines.append(f"NOT READY: no result for {', '.join(absent)} (the script stopped before them). What to do: run the script again")
        return "\n".join(lines), 1
    return "\n".join(lines + ["READY"]), 0


def exit_code(results: list[dict], required: tuple[str, ...] = ORDER) -> int:
    """0 only when every required check is present and ok (a check that did not run counts as failed); the same rule as summarize()."""
    ok = {r["name"]: r["ok"] for r in results}
    return 0 if all(ok.get(n) for n in required) and all(r["ok"] for r in results) else 1


# ---------------------------------------------------------------------------------------------------- command line
def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("check")
    c.add_argument("name")
    c.add_argument("--text", default="")
    c.add_argument("--text2", default="")
    c.add_argument("--arg", action="append", default=[])
    s = sub.add_parser("summary")
    s.add_argument("--file", required=True)
    s.add_argument("--required", default=",".join(ORDER))
    a = ap.parse_args(argv)
    if a.cmd == "summary":
        rs = [json.loads(l) for l in open(a.file, encoding="utf-8") if l.strip()]
        text, rc = summarize(rs, tuple(x for x in a.required.split(",") if x))
        print(text)
        return rc
    kv = dict(x.split("=", 1) for x in a.arg)

    def rd(p):
        if not p:
            return ""
        with open(p, encoding="utf-8", errors="replace") as f:
            return f.read().lstrip("\ufeff")
    t, t2 = rd(a.text), rd(a.text2)
    n = a.name
    r = {"power": lambda: check_power(t), "keepawake": lambda: check_keepawake(kv.get("flag", "")),
         "space": lambda: check_space(float(kv["c"]), float(kv["d"]), float(kv.get("minc", 4)), float(kv.get("mind", 10))),
         "docker": lambda: check_docker(int(kv.get("rc", "1")), kv.get("version", "")),
         "images": lambda: check_images({i: kv.get(i) == "1" for i in IMAGES}), "rules": lambda: check_rules(kv.get("hash", "")),
         "jobs": lambda: check_jobs(t), "services": lambda: check_services(dict(x.split(":", 1) for x in t.split() if ":" in x), kv.get("wanted", "").split(",")),
         "hive": lambda: check_services(dict(x.split(":", 1) for x in t.split() if ":" in x), kv.get("wanted", "").split(","), "hive"),
         "hdfs": lambda: check_hdfs(t, t2), "seismic": lambda: check_seismic(int(kv.get("rc", "1")), t), "kafka": lambda: check_kafka(int(kv.get("rc", "1")), t),
         "tables": lambda: check_tables(t), "runs": lambda: check_runs(t),
         "timeout": lambda: timeout_result(kv.get("what", "a wait"), float(kv.get("seconds", "0")))}.get(n)
    if r is None:
        print(f"unknown check {n}", file=sys.stderr)
        return 2
    res = r()
    print(json.dumps(res))
    return 0 if res["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
