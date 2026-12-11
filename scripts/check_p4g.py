"""Verdict on Phase 4g: the full Dev day written into /seismic by p4-day.ps1 (live and bounded run ids p4-live-dev-<tag> and
p4-bounded-dev-<tag>), read by Hive and scored. Runs on the host; exit code 0 only if every check passes.

  check_p4g.py --tag a --commit <hash> --export out/export/p4g-a --out out/logs/p4g_a_verdict.json

Reads out/logs/p4g_<tag>_* (listings, Hive results, memory samples, reports of check_uc2_day.py, reconcile.py and
check_timestamps.py), docs/results/ (scores of the two runs against those of Phase 3e, reconcile report) and the export."""
import argparse
import json
import os
import re
import sys
from collections import Counter, defaultdict

sys.dont_write_bytecode = True  # the course package is read-only
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for sub in ("src", os.path.join("src", "replay"), "scripts", "tests"):
    sys.path.insert(0, os.path.join(ROOT, sub))
from check_serving import UNITS, memory_report, rows_of  # noqa: E402
from check_uc2_day import listing  # noqa: E402
from compare_uc1 import load  # noqa: E402
from test_serving_sql import read, tables  # noqa: E402  (the DDL parser)

EXPECT = {"triggers": 11454, "health": 7195, "candidate_rows": 4324, "candidates": 986, "confirmed": 709, "matched": 637}
OLD_FILES = 312
HS2_LIMIT_MIB, NAMENODE_LIMIT_MIB, STACK_GATE_GIB, VOLUMES = 1450, 700, 6.0, 4
PARTITIONED = ("triggers_avro", "candidates_avro", "station_health_avro", "predictions_avro", "region_profiles_pq",
               "candidate_transitions_avro", "triggers_pq", "candidates_pq", "station_health_pq")


def per_run(rows) -> dict:
    return {r[0]: int(r[1]) for r in rows}


def comparable(score: dict) -> dict:
    """A score file without what must differ between two runs of the same input: the run id and the provenance rows."""
    return {k: v for k, v in score.items() if k not in ("run_id", "runs")}


def leaf_file_counts(files: dict, dirs: set, root: str = "/seismic") -> dict:
    """Leaf folder -> number of files in it, for every leaf folder below root."""
    leaves = {d for d in dirs if d.startswith(root + "/") and not any(o.startswith(d + "/") for o in dirs)}
    counts = Counter(os.path.dirname(p) for p in files)
    return {d: counts.get(d, 0) for d in leaves}


def run_file_counts(files: dict, run: str) -> dict:
    """Folder -> number of files of one run in it."""
    return dict(Counter(os.path.dirname(p) for p in files
                        if os.path.basename(p).startswith((f"part-{run}-", f"part-{run}."))))


def ts_row_ok(row: list, columns: int, rows_expected: int) -> bool:
    """A row of the TsCheck query: run_id, count(*), then per column 7 values (count of *_ts, mismatches to the millisecond,
    mismatches to the second, min, max, min text, max text)."""
    if int(row[1]) != rows_expected or len(row) != 2 + 7 * columns:
        return False
    for i in range(columns):
        group = row[2 + 7 * i: 9 + 7 * i]
        if int(group[0]) != rows_expected or int(group[1]) or int(group[2]):
            return False
    return True


def project_stack(stats_csv: str) -> dict:
    """Peak of the containers of this project (names starting with seismic-) and of everything on the daemon."""
    by_ts = defaultdict(dict)
    with open(stats_csv, encoding="utf-8-sig") as f:
        for line in f:
            parts = line.strip().split(",", 2)
            if len(parts) < 3 or " / " not in parts[2] or not parts[2][:1].isdigit():
                continue
            ts, name, usage = parts
            m = re.match(r"([\d.]+)\s*([A-Za-z]+)", usage.split(" / ")[0])
            by_ts[ts][name] = float(m.group(1)) * UNITS[m.group(2)]
    gib = lambda v: round(v / 1024 ** 3, 2)
    mine = {ts: sum(v for n, v in c.items() if n.startswith("seismic-")) for ts, c in by_ts.items()}
    every = {ts: sum(c.values()) for ts, c in by_ts.items()}
    best = max(mine, key=mine.get)
    peak = defaultdict(float)
    for c in by_ts.values():
        for n, v in c.items():
            peak[n] = max(peak[n], v)
    return {"samples": len(mine), "project_peak_gib": gib(mine[best]), "at": best, "daemon_peak_gib": gib(max(every.values())),
            "containers_at_the_project_peak_mib": {n: round(v / 1024 ** 2) for n, v in sorted(by_ts[best].items())},
            "peak_per_container_mib": {n: round(v / 1024 ** 2) for n, v in sorted(peak.items())}}


def namenode_report(path: str) -> dict:
    """Five-per-second cgroup samples from inside the NameNode: peak as docker stats shows it (memory.current - inactive_file)."""
    with open(path, encoding="ascii") as f:
        samples = [tuple(map(int, line.split())) for line in f if len(line.split()) == 3]
    return {"samples": len(samples), "seconds": samples[-1][0] - samples[0][0] if samples else 0,
            "peak_usage_mib": round(max(c - i for _, c, i in samples) / 1024 ** 2) if samples else None,
            "peak_memory_current_mib": round(max(c for _, c, _ in samples) / 1024 ** 2) if samples else None}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--tag", required=True)
    ap.add_argument("--commit", required=True)
    ap.add_argument("--export", required=True)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    log = lambda suffix: os.path.join(ROOT, "out", "logs", f"p4g_{a.tag}_{suffix}")
    results = lambda name: os.path.join(ROOT, "docs", "results", name)
    live, bounded = f"p4-live-dev-{a.tag}", f"p4-bounded-dev-{a.tag}"
    checks = {}

    def check(name, ok, detail):
        checks[name] = {"ok": bool(ok), "detail": detail}

    def hive(name):
        return rows_of(log(f"hive_{name}.tsv"))

    # ---- the rows of the two runs (day check on the export)
    day = json.load(open(log("day_check.json"), encoding="utf-8"))
    for kind, run in (("live", live), ("bounded", bounded)):
        r = day["runs"][run]
        got = {"triggers": r["rows"]["triggers_avro"], "health": r["rows"]["station_health_avro"],
               "candidate_rows": r["rows"]["candidates_avro"], "candidates_confirmed_matched": r["candidates_confirmed_matched"]}
        want = {"triggers": EXPECT["triggers"], "health": EXPECT["health"], "candidate_rows": EXPECT["candidate_rows"],
                "candidates_confirmed_matched": [EXPECT["candidates"], EXPECT["confirmed"], EXPECT["matched"]]}
        check(f"{kind}: 11,454 triggers, 7,195 health rows, 4,324 candidate rows; 986 candidates, 709 confirmed, 637 matched",
              got == want and r["ok"], {"got": got, "repeated_rows": r["repeated_rows"], "late": r["late_trigger_rows"],
                                        "schema_is_contract": r["candidate_files_schema_is_contract"]})
    check("UC1 rows of both runs equal the Phase 2 reference run", all(
        v["rows"] and not v["differing"] for t in day["uc1_equals_reference"].values() for v in t.values()), day["uc1_equals_reference"])

    # ---- scores against Phase 3e
    for kind, run in (("live", live), ("bounded", bounded)):
        new = json.load(open(results(f"{run}.json"), encoding="utf-8"))
        old = json.load(open(results(f"p3-{kind}-dev-a.json"), encoding="utf-8"))
        check(f"scorer output of {run} equals docs/results/p3-{kind}-dev-a.json (except run id and provenance rows)",
              new["run_id"] == run and comparable(new) == comparable(old),
              {"matched_rate": new["uc2"]["matched_rate"], "false_candidates_per_day": new["uc2"]["false_candidates_per_day"],
               "differing_keys": sorted(k for k in comparable(new) if comparable(new)[k] != comparable(old).get(k))})

    # ---- live against bounded
    rec = json.load(open(results(f"reconcile-p4-dev-{a.tag}.json"), encoding="utf-8"))
    check("reconcile report is empty (live and bounded equal by key)", rec["equal"] and rec["differences"] == 0
          and rec["live_run_id"] == live and rec["bounded_run_id"] == bounded,
          {t: [v["live"], v["bounded"]] for t, v in rec["tables"].items()})

    # ---- provenance
    runs = [r for r in load(a.export, "experiment_runs") if r["run_id"] in (live, bounded)]
    segments = [r for r in load(a.export, "experiment_run_segments") if r["run_id"] in (live, bounded)]
    check("exactly one experiment_runs row per p4 run, with the clean commit", Counter(r["run_id"] for r in runs) == {live: 1, bounded: 1}
          and all(r["code_commit"] == a.commit and "dirty" not in r["code_commit"] for r in runs)
          and Counter(r["run_id"] for r in segments) == {live: 2, bounded: 2} and all(r["code_commit"] == a.commit for r in segments),
          {"commit": a.commit, "rows": sorted((r["run_id"], r["run_kind"], r["code_commit"]) for r in runs),
           "segments": Counter(r["run_id"] for r in segments)})

    # ---- TIMESTAMP twins in the files and in Hive
    ts = json.load(open(log("timestamps.json"), encoding="utf-8"))
    check("*_ts equal *_ms in every bounded row (files) and the live Avro files carry none", ts["ok"],
          {"bounded_rows": {t: v["rows"] for t, v in ts["bounded_parquet"].items()}, "problems": ts["problems"]})
    check("every Hive session runs with hive.local.time.zone=UTC", hive("session_zone") == [["hive.local.time.zone=UTC"]], hive("session_zone"))
    ts_hive = {}
    for name, columns, want in (("ts_triggers", 2, EXPECT["triggers"]), ("ts_health", 1, EXPECT["health"]),
                                ("ts_candidates", 1, EXPECT["candidate_rows"])):
        rows = hive(name)
        ts_hive[name] = {"rows": rows[0][1] if rows else None, "ok": len(rows) == 1 and ts_row_ok(rows[0], columns, want)}
    check("Hive reads the *_ts of the bounded run equal to *_ms (to the millisecond and unix_timestamp)",
          all(v["ok"] for v in ts_hive.values()), ts_hive)
    control = hive("control_zone")
    check("control: in a session set to America/Los_Angeles the unix_timestamp() check fails for every row",
          len(control) == 1 and int(control[0][2]) == int(control[0][1]) == EXPECT["triggers"], control)

    # ---- Hive counts and partitions
    counts = {t: per_run(hive(f"count_{t}")) for t in ("triggers_avro", "station_health_avro", "candidates_avro", "triggers_pq",
                                                      "station_health_pq", "candidates_pq", "candidate_transitions_avro")}
    want = {"triggers_avro": {live: EXPECT["triggers"]}, "station_health_avro": {live: EXPECT["health"]},
            "candidates_avro": {live: EXPECT["candidate_rows"]}, "triggers_pq": {bounded: EXPECT["triggers"]},
            "station_health_pq": {bounded: EXPECT["health"]}, "candidates_pq": {bounded: EXPECT["candidate_rows"]},
            "candidate_transitions_avro": {live: EXPECT["candidate_rows"], bounded: EXPECT["candidate_rows"]}}
    got = {t: {r: n for r, n in counts[t].items() if r in (live, bounded)} for t in counts}
    distinct = per_run(hive("candidates_distinct"))
    runs_in_hive = per_run(hive("count_experiment_runs"))
    check("Hive counts of the p4 runs equal the files; 986 candidates; one experiment_runs row per p4 run",
          got == want and distinct.get(live) == EXPECT["candidates"] and runs_in_hive.get(live) == runs_in_hive.get(bounded) == 1,
          {"counts": got, "distinct_candidates": {r: n for r, n in distinct.items() if r == live},
           "experiment_runs": {r: n for r, n in runs_in_hive.items() if r.startswith("p4-")}})
    by_run = hive("runs_by_run")
    check("experiment_runs_by_run shows both p4 runs", sorted(r[0] for r in by_run) == sorted([live, bounded]), [r[:3] for r in by_run])
    check("predictions_avro and region_profiles_pq are still empty",
          hive("count_predictions_avro") == [["0"]] and hive("count_region_profiles_pq") == [["0"]], "")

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
        leaves = {d[len(root):] for d in dirs_after if d.startswith(root) and not any(o.startswith(d + "/") for o in dirs_after)}
        got_p = {r[0] for r in hive(f"partitions_{table}")}
        partitions[table] = {"hive": len(got_p), "hdfs_leaves": len(leaves), "ok": got_p == leaves}
    check("SHOW PARTITIONS equals the HDFS leaf folders (9 partitioned tables)",
          sorted(partitions) == sorted(PARTITIONED) and all(p["ok"] for p in partitions.values()), partitions)

    # ---- /seismic: append only, new files only from the p4 run ids, files per folder
    seis = day["seismic_append_only"]
    check("the 312 old files are unchanged and nothing was removed", len(before) == OLD_FILES and not seis["removed"]
          and not seis["changed"] and not seis["directories_removed"], {"before": len(before), "after": len(after)})
    check("new files come only from the p4 run ids", not seis["new_files_not_of_these_runs"] and len(after) > len(before),
          {"new_files": len(after) - len(before), "not_of_these_runs": seis["new_files_not_of_these_runs"]})
    leaf = leaf_file_counts(after, dirs_after)
    own = {run: run_file_counts({p: v for p, v in after.items() if p not in before}, run) for run in (live, bounded)}
    biggest = sorted(leaf.items(), key=lambda kv: -kv[1])[:5]
    check("files per folder recorded", bool(leaf), {
        "max_files_in_one_leaf_folder": max(leaf.values()), "five_largest_folders": biggest,
        "max_files_of_one_p4_run_in_one_folder": {run: max(c.values()) for run, c in own.items()},
        "new_files_per_run": {run: sum(c.values()) for run, c in own.items()}})
    topics = [open(log(f"seis_topics_{s}.txt"), encoding="utf-8-sig").read().split() for s in ("before", "after")]
    check("no topic seis.* written (none existed)", topics[0][:3] == topics[1][:3] == ["seis", "topics:", "0"], topics)

    # ---- memory
    stack = project_stack(log("stats.csv"))
    hs2 = memory_report(log("hs2_memory.log"), log("cgroup_hs2_end.txt"))
    meta = memory_report(log("meta_memory.log"), log("cgroup_meta_end.txt"))
    nn = namenode_report(log("namenode_cgroup.txt"))
    nn_end = memory_report(log("namenode_cgroup.txt"), log("cgroup_namenode_end.txt"))
    check(f"project peak <= {STACK_GATE_GIB} GiB", stack["project_peak_gib"] <= STACK_GATE_GIB, stack)
    check(f"HiveServer2 peak <= {HS2_LIMIT_MIB} MiB (five samples a second)", hs2["samples"] > 100 and hs2["peak_usage_mib"] <= HS2_LIMIT_MIB, hs2)
    check(f"NameNode peak < {NAMENODE_LIMIT_MIB} MiB (five samples a second, from inside)",
          nn["samples"] > 500 and nn["peak_usage_mib"] < NAMENODE_LIMIT_MIB, {**nn, "memory.events": nn_end["memory.events"]})
    oom = open(log("oom.txt"), encoding="ascii").read().splitlines()
    # an empty list into Set-Content creates no file: a missing file means no OOM event
    spark_oom = ([l for l in open(log("oom_spark.txt"), encoding="ascii", errors="replace").read().splitlines() if l.strip()]
                 if os.path.exists(log("oom_spark.txt")) else [])
    check("no OOM kill (docker events, container state, cgroup counters)",
          oom[0] == "oom events: 0" and not spark_oom and all("oom_killed=false restarts=0" in l for l in oom[1:4])
          and all(m["memory.events"]["oom"] == m["memory.events"]["oom_kill"] == 0 for m in (hs2, meta, nn_end)),
          {"docker": oom, "namenode_events": nn_end["memory.events"], "hs2_events": hs2["memory.events"],
           "metastore_events": meta["memory.events"]})
    volumes = sorted(open(log("volumes_after.txt"), encoding="utf-8-sig").read().split())
    left = open(log("client_after.txt"), encoding="utf-8-sig").read().strip()
    check(f"still {VOLUMES} volumes, no client container left behind", len(volumes) == VOLUMES and left == "0", {"volumes": volumes, "clients": left})
    foreign = {s: open(log(f"foreign_{s}.txt"), encoding="utf-8-sig").read().strip() for s in ("start", "after_live", "end_spark", "end_hive")}

    result = {"ok": all(c["ok"] for c in checks.values()), "failed": [n for n, c in checks.items() if not c["ok"]],
              "foreign_containers": foreign, "checks": checks}
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        f.write(json.dumps(result, indent=1, default=str) + "\n")
    for name, c in checks.items():
        print(f"{'PASS' if c['ok'] else 'FAIL'}  {name}")
    print("project peak:", stack["project_peak_gib"], "GiB; daemon peak:", stack["daemon_peak_gib"], "GiB; HiveServer2:",
          hs2["peak_usage_mib"], "MiB; NameNode:", nn["peak_usage_mib"], "MiB")
    print("OK" if result["ok"] else "FAILED: " + "; ".join(result["failed"]))
    sys.exit(0 if result["ok"] else 1)


if __name__ == "__main__":
    main()
