"""Verdict on the Hive serving layer: the query results of check-serving.ps1 against an export of /seismic, the /seismic
listings and the volume list taken before and after, and the memory of HiveServer2, the metastore and the whole stack.
Runs on the host.

  check_serving.py --logs out/logs/p4c2 --export out/export/<name> --out out/logs/p4c2_verdict.json

Expects <logs>_seismic_before.txt and _after.txt (scripts/list-seismic.sh), _volumes_after.txt (docker volume ls -q) and
_client_after.txt (the number of containers called seismic-hiveclient after the run). The export must hold what /seismic
holds."""
import argparse
import json
import os
import re
import sys
from collections import Counter, defaultdict
from datetime import datetime, timedelta

sys.dont_write_bytecode = True  # the course package is read-only
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))
sys.path.insert(0, os.path.join(ROOT, "src", "replay"))
sys.path.insert(0, os.path.join(ROOT, "tests"))
sys.path.insert(0, os.path.join(ROOT, "scripts"))
from check_uc2_day import listing  # noqa: E402
from compare_uc1 import load  # noqa: E402
from test_serving_sql import read, tables  # noqa: E402  (the DDL parser)

HS2_LIMIT_MIB = 1450
METASTORE_LIMIT_MIB = 950
STACK_GATE_GIB = 6.0
VOLUMES = 4
EXPECTED = {"triggers_pq": {"p2-uc1-bounded-dev-a": 11454, "p3-bounded-dev-a": 11454},
            "station_health_pq": {"p2-uc1-bounded-dev-a": 7195, "p3-bounded-dev-a": 7195},
            "candidates_pq": {"p3-bounded-dev-a": 4324}}
VIEWS = ("triggers_pq_v", "candidates_pq_v", "station_health_pq_v", "experiment_runs_by_run")
UNITS = {"B": 1, "KiB": 1024, "MiB": 1024 ** 2, "GiB": 1024 ** 3, "kB": 1000, "MB": 1000 ** 2, "GB": 1000 ** 3}


def rows_of(path: str) -> list:
    """Data rows of a tsv written by the harness (statement line, header line, rows)."""
    with open(path, encoding="utf-8") as f:
        return [line.split("\t") for line in f.read().splitlines()[2:] if line]


def utc(ms: int) -> str:
    return (datetime(1970, 1, 1) + timedelta(milliseconds=ms)).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def cgroup(path: str) -> dict:
    sections, section = {}, None
    with open(path, encoding="ascii") as f:
        for line in f.read().splitlines():
            if line.startswith("== "):
                section = sections.setdefault(line[3:], [])
            else:
                section.append(line)
    stat = dict(l.split() for l in sections["memory.stat"])
    events = {k: int(v) for k, v in (l.split() for l in sections["memory.events"])}
    return {"peak": int(sections["memory.peak"][0]), "limit": int(sections["memory.max"][0]), "stat": stat, "events": events}


def memory_report(sample_log: str, end: str) -> dict:
    """Peak as 'docker stats' shows it, from the five-per-second samples, with the cgroup's own figures."""
    with open(sample_log, encoding="ascii") as f:
        samples = [tuple(map(int, line.split())) for line in f if len(line.split()) == 3]
    end = cgroup(end)
    mib = lambda v: round(int(v) / 1024 ** 2)
    return {"samples": len(samples), "seconds": samples[-1][0] - samples[0][0] if samples else 0,
            "peak_usage_mib": round(max(c - i for _, c, i in samples) / 1024 ** 2) if samples else None,
            "peak_memory_current_mib": mib(max(c for _, c, _ in samples)) if samples else None,
            "cgroup_memory_peak_mib": mib(end["peak"]), "limit_mib": mib(end["limit"]),
            "at_end_mib": {k: mib(end["stat"][k]) for k in ("anon", "file", "inactive_file", "kernel")},
            "memory.events": end["events"]}


def stack_report(stats_csv: str) -> dict:
    by_ts, peak = defaultdict(dict), defaultdict(float)
    with open(stats_csv, encoding="utf-8-sig") as f:
        for line in f:
            parts = line.strip().split(",", 2)
            if len(parts) < 3 or " / " not in parts[2] or not parts[2][:1].isdigit():
                continue
            ts, name, usage = parts
            m = re.match(r"([\d.]+)\s*([A-Za-z]+)", usage.split(" / ")[0])
            used = float(m.group(1)) * UNITS[m.group(2)]
            by_ts[ts][name] = used
            peak[name] = max(peak[name], used)
    totals = {ts: sum(v.values()) for ts, v in by_ts.items()}
    best = max(totals, key=totals.get)
    return {"samples": len(totals), "peak_total_gib": round(totals[best] / 1024 ** 3, 2), "at": best,
            "containers_at_that_time_mib": {n: round(v / 1024 ** 2) for n, v in sorted(by_ts[best].items())},
            "peak_per_container_mib": {n: round(v / 1024 ** 2) for n, v in sorted(peak.items())}}


def hs2_breakdown(prefix: str) -> dict:
    """Heap, non-heap and the rest of the HiveServer2 process (JMX of its web UI and /proc/1/status)."""
    load_json = lambda name: json.load(open(f"{prefix}_jmx_{name}.json", encoding="utf-8"))["beans"]
    mib = lambda v: round(v / 1024 ** 2)
    memory = load_json("memory")[0]
    status = {k: int(v.split()[0]) * 1024 for k, v in (l.split(":", 1) for l in open(f"{prefix}_hs2_proc_status.txt")
                                                          if l.startswith(("VmRSS", "VmHWM", "RssAnon", "RssFile", "VmSwap")))}
    heap, nonheap = memory["HeapMemoryUsage"], memory["NonHeapMemoryUsage"]
    other = status["RssAnon"] - heap["committed"] - nonheap["committed"]
    return {"heap_used_mib": mib(heap["used"]), "heap_committed_mib": mib(heap["committed"]), "heap_max_mib": mib(heap["max"]),
            "non_heap_used_mib": mib(nonheap["used"]), "non_heap_committed_mib": mib(nonheap["committed"]),
            "non_heap_pools_used_mib": {b["Name"]: mib(b["Usage"]["used"]) for b in load_json("pools")
                                        if b.get("Type") == "NON_HEAP"},
            "buffer_pools_used_mib": {b["Name"]: mib(b["MemoryUsed"]) for b in load_json("buffers")},
            "threads": load_json("threads")[0]["ThreadCount"],
            "process_rss_mib": mib(status["VmRSS"]), "process_rss_peak_mib": mib(status["VmHWM"]),
            "rss_anon_mib": mib(status["RssAnon"]), "rss_file_mib": mib(status["RssFile"]),
            "anon_not_heap_not_non_heap_mib (native: thread stacks, malloc arenas, direct buffers)": mib(other)}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    for name in ("--logs", "--export", "--out"):
        ap.add_argument(name, required=True)
    ap.add_argument("--rounds", type=int, default=3)
    a = ap.parse_args()
    log = lambda suffix: f"{a.logs}_{suffix}"
    rounds = range(1, a.rounds + 1)
    checks = {}

    def check(name, ok, detail):
        checks[name] = {"ok": bool(ok), "detail": detail}

    export = {t: load(a.export, t) for t in ("triggers_avro", "station_health_avro", "candidates_avro",
                                             "candidate_transitions_avro", "experiment_runs")}
    bounded = {t: [r for r in export[t] if "bounded" in r["run_id"]]
               for t in ("triggers_avro", "station_health_avro", "candidates_avro")}
    live = {t: [r for r in export[t] if "live" in r["run_id"]] for t in bounded}
    files = {"triggers_pq": bounded["triggers_avro"], "station_health_pq": bounded["station_health_avro"],
             "candidates_pq": bounded["candidates_avro"], "triggers_avro": live["triggers_avro"],
             "station_health_avro": live["station_health_avro"], "candidates_avro": live["candidates_avro"],
             "candidate_transitions_avro": export["candidate_transitions_avro"],
             "experiment_runs": export["experiment_runs"]}

    for table, rows in files.items():
        want = dict(Counter(r["run_id"] for r in rows))
        got = [{run: int(n) for run, n in rows_of(log(f"r{i}_count_{table}.tsv"))} for i in rounds]
        ok = all(g == want for g in got) and (table not in EXPECTED or want == EXPECTED[table])
        check(f"count {table}", ok, {"hive": got[-1], "files": want})
    check("experiment_runs has 6 rows", len(export["experiment_runs"]) == 6
          and sum(int(r[1]) for r in rows_of(log(f"r{a.rounds}_count_experiment_runs.tsv"))) == 6,
          len(export["experiment_runs"]))
    for table in ("predictions_avro", "region_profiles_pq"):
        got = [rows_of(log(f"r{i}_count_{table}.tsv")) for i in rounds]
        check(f"count {table}", all(g == [["0"]] for g in got), got[-1])

    # the view over experiment_runs: one row per run id, with what its segments say
    segments = {}
    for r in export["experiment_runs"]:
        segments.setdefault(r["run_id"], []).append(r)
    view = rows_of(log(f"r{a.rounds}_runs_by_run.tsv"))
    wrong = []
    for row in view:
        run, got = row[0], row[1:]
        parts = segments.get(run, [])
        joined = lambda c: ",".join(sorted({p[c] for p in parts if p[c] is not None}))
        same = lambda c: "NULL" if len({p[c] for p in parts if p[c] is not None}) != 1 else str(
            next(p[c] for p in parts if p[c] is not None))
        want = [joined(c) for c in ("track", "run_kind", "assets_version", "code_commit", "rule_version",
                                    "feature_version", "model_versions")]
        offsets = sorted({p["source_offsets"] for p in parts})
        want += [offsets[0] if len(parts) == 1 else "[" + ",".join(offsets) + "]", joined("replay_speed"),
                 same("replay_offset_ms"), same("reorder_lateness_ms")]
        times = [min(p["start_time"] for p in parts), max(p["end_time"] for p in parts)] if parts else []
        shown = [datetime.fromisoformat(got[11]), datetime.fromisoformat(got[12])]
        if got[:11] != want or got[13] != str(len(parts)) or shown != [t.replace(tzinfo=None) for t in times]:
            wrong.append({"run_id": run, "hive": got, "expected": want})
    check("experiment_runs_by_run has 4 rows that agree with the segments",
          len(view) == 4 and [r[0] for r in view] == sorted(segments) and not wrong,
          {"rows": len(view), "segments": {run: len(p) for run, p in segments.items()}, "wrong": wrong})

    # UTC: every session says so, *_ts equal *_ms in every row (by three routes), and a session that is not UTC is caught
    zones = [rows_of(log(f"r{i}_session_zone.tsv")) for i in rounds]
    check("every Hive session runs with hive.local.time.zone=UTC", all(z == [["hive.local.time.zone=UTC"]] for z in zones),
          zones[-1])
    expected_ts = {"ts_triggers": ("triggers_avro", ["trigger_event_ms", "emitted_wall_ms"]),
                   "ts_candidates": ("candidates_avro", ["first_trigger_event_ms"]),
                   "ts_health": ("station_health_avro", ["minute_event_ms"])}
    for name, (table, columns) in expected_ts.items():
        want = {}
        for run in {r["run_id"] for r in bounded[table]}:
            rows = [r for r in bounded[table] if r["run_id"] == run]
            line = [str(len(rows))]
            for c in columns:
                lo, hi = min(r[c] for r in rows), max(r[c] for r in rows)
                line += [str(len(rows)), "0", "0", str(lo), str(hi), utc(lo), utc(hi)]
            want[run] = line
        got = [{r[0]: r[1:] for r in rows_of(log(f"r{i}_{name}.tsv"))} for i in rounds]
        check(f"view {name[3:]}: *_ts equal *_ms and unix_timestamp(*_ts) = *_ms DIV 1000 in every row",
              all(g == want for g in got), got[-1])
    sample = rows_of(log(f"r{a.rounds}_ts_sample.tsv"))
    check("view triggers: sampled rows equal the files, unix_timestamp(trigger_event_ts) = trigger_event_ms / 1000",
          len(sample) == 20 and all(r[2] == utc(int(r[1])) and r[4] == utc(int(r[3])) and r[5] == r[6] == str(int(r[1]) // 1000)
                                    and abs(float(r[7]) - int(r[1]) / 1000) < 1e-6 for r in sample)
          and any(not r[4].endswith("000") for r in sample), sample[:2])
    control = rows_of(log("control_zone.tsv"))
    check("control: in a session set to America/Los_Angeles the unix_timestamp() check fails for every row",
          len(control) == 2 and all(int(r[1]) == int(r[2]) > 0 for r in control), control)

    # views: dropped and created again by the script alone
    before, after = rows_of(log("views_before.tsv")), None
    definitions = {v: (rows_of(log(f"views_a_{v}.tsv")), rows_of(log(f"views_b_{v}.tsv"))) for v in VIEWS}
    check("views come from serving.sql alone: the definitions are identical after a second apply",
          all(first == second and first for first, second in definitions.values())
          and all("from_utc_timestamp" in " ".join(sum(definitions[v][0], [])) for v in VIEWS[:3])
          and "collect_set" in " ".join(sum(definitions[VIEWS[3]][0], [])),
          {"views_before_the_script_ran": sorted(r[0] for r in before)})

    # partitions in Hive against the leaf folders in HDFS
    before, dirs_before = listing(log("seismic_before.txt"))
    after, dirs_after = listing(log("seismic_after.txt"))
    declared = {}
    for path in (("course-assets-v1", "contract", "contract.hql"), ("sql", "uc2_transitions.sql"), ("sql", "serving.sql")):
        declared.update(tables(read(*path)))
    partitions = {}
    for table, ddl in declared.items():
        if not ddl["partitions"]:
            continue
        root = ddl["location"].rstrip("/") + "/"
        leaves = {d[len(root):] for d in dirs_after if d.startswith(root)
                  and not any(other.startswith(d + "/") for other in dirs_after)}
        got = [{r[0] for r in rows_of(log(f"r{i}_partitions_{table}.tsv"))} for i in rounds]
        partitions[table] = {"hive": sorted(got[-1]), "hdfs": sorted(leaves), "ok": all(g == leaves for g in got)}
    check("SHOW PARTITIONS equals the HDFS leaf folders", len(partitions) == 9 and all(p["ok"] for p in partitions.values()),
          partitions)
    same_text = read(log("seismic_before.txt")) == read(log("seismic_after.txt"))
    check("/seismic listing and checksums unchanged", before and before == after and dirs_before == dirs_after and same_text,
          {"files_before": len(before), "files_after": len(after), "directories": len(dirs_after),
           "listing_text_identical": same_text})

    # INT64 microsecond TIMESTAMPs written by Spark, as Hive shows them
    stamps = {(r["run_id"], r["start_time"].replace(tzinfo=None), r["end_time"].replace(tzinfo=None))
              for r in export["experiment_runs"]}
    rows = rows_of(log(f"r{a.rounds}_runs_time.tsv"))
    got = {(r[0], datetime.fromisoformat(r[1]), datetime.fromisoformat(r[2])) for r in rows}
    check("experiment_runs TIMESTAMPs equal the Parquet values to the microsecond", got == stamps and len(rows) == 6,
          sorted(rows)[0][:3])
    check("experiment_runs: unix_timestamp(start_time) in UTC equals the Parquet value",
          all(int(r[3]) == int((datetime.fromisoformat(r[1]) - datetime(1970, 1, 1)).total_seconds()) for r in rows), rows[0])

    # memory
    hs2 = memory_report(log("hs2_memory.log"), log("cgroup_hs2_end.txt"))
    meta = memory_report(log("meta_memory.log"), log("cgroup_meta_end.txt"))
    stack = stack_report(log("stats.csv"))
    check(f"HiveServer2 peak <= {HS2_LIMIT_MIB} MiB", hs2["samples"] > 100 and hs2["peak_usage_mib"] <= HS2_LIMIT_MIB, hs2)
    check(f"metastore peak <= {METASTORE_LIMIT_MIB} MiB", meta["samples"] > 100 and meta["peak_usage_mib"] <= METASTORE_LIMIT_MIB,
          meta)
    check(f"whole stack including the client container <= {STACK_GATE_GIB} GiB", stack["peak_total_gib"] <= STACK_GATE_GIB, stack)
    with open(log("oom.txt"), encoding="ascii") as f:
        oom = f.read().splitlines()
    check("no OOM kill (docker events, container state, cgroup counters of both containers)",
          oom[0] == "oom events: 0" and all("oom_killed=false restarts=0" in l for l in oom[1:3])
          and all(m["memory.events"]["oom"] == m["memory.events"]["oom_kill"] == 0 for m in (hs2, meta)),
          {"docker": oom, "hs2_events": hs2["memory.events"], "metastore_events": meta["memory.events"]})
    with open(log("volumes_after.txt"), encoding="utf-8-sig") as f:
        volumes = sorted(f.read().split())
    check(f"still {VOLUMES} volumes", len(volumes) == VOLUMES and all(v.startswith("seismic_") for v in volumes), volumes)
    with open(log("client_after.txt"), encoding="utf-8-sig") as f:
        leftover = f.read().strip()
    check("no client container left behind", leftover == "0", leftover)

    result = {"ok": all(c["ok"] for c in checks.values()), "failed": [n for n, c in checks.items() if not c["ok"]],
              "hiveserver2_inside": hs2_breakdown(a.logs), "checks": checks}
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        f.write(json.dumps(result, indent=1, default=str) + "\n")
    for name, c in checks.items():
        print(f"{'PASS' if c['ok'] else 'FAIL'}  {name}")
    print("hiveserver2:", json.dumps({k: hs2[k] for k in ("peak_usage_mib", "peak_memory_current_mib", "cgroup_memory_peak_mib",
                                                          "limit_mib", "memory.events")}))
    print("metastore:  ", json.dumps({k: meta[k] for k in ("peak_usage_mib", "limit_mib", "memory.events")}))
    print("stack:      ", json.dumps({k: stack[k] for k in ("peak_total_gib", "peak_per_container_mib")}))
    print("hiveserver2 inside:", json.dumps(result["hiveserver2_inside"]))
    sys.exit(0 if result["ok"] else 1)


if __name__ == "__main__":
    main()
