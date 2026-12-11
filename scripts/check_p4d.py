"""Verdict on Phase 4d: the Dev hour run by p4-hour.ps1 (live and bounded) and read by p4-hive.ps1. Runs on the host.

  check_p4d.py --tag a --export out/export/p4d-hour-a --out out/logs/p4d_a_verdict.json

Reads out/logs/p4d_<tag>_* (the listings before and after, the job logs, the reports of reconcile.py and check_timestamps.py,
the Hive results and the memory samples) and the export of the run's folder. Exit code 0 only if every check passes."""
import argparse
import json
import os
import re
import statistics
import sys
from collections import Counter, defaultdict
from datetime import datetime, timedelta

sys.dont_write_bytecode = True  # the course package is read-only
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for sub in ("src", os.path.join("src", "replay"), "scripts", "tests"):
    sys.path.insert(0, os.path.join(ROOT, sub))
from check_serving import UNITS, memory_report, rows_of, utc  # noqa: E402
from compare_uc1 import load  # noqa: E402
from seismic import segments  # noqa: E402

EXPECT = {"triggers": 476, "health": 295, "candidate_rows": 182, "candidates": 41}
HS2_LIMIT_MIB, STACK_GATE_GIB = 1450, 6.0


def text(path: str) -> str:
    """A log written by PowerShell redirection (UTF-16) or by a process (UTF-8)."""
    with open(path, "rb") as f:
        raw = f.read()
    if raw[:2] in (b"\xff\xfe", b"\xfe\xff"):
        return raw.decode("utf-16")
    return raw.decode("utf-8-sig", errors="replace").replace("\x00", "")


def tagged(path: str, prefix: str) -> list:
    return [json.loads(line[len(prefix):]) for line in text(path).splitlines() if line.startswith(prefix)]


def seis_topics(path: str) -> list:
    """The seis.* topics a harness listed. A run of p4-hour.ps1 before the explicit count line wrote no file at all when
    there were none (an empty list into Set-Content creates nothing), so a missing file means none."""
    if not os.path.exists(path):
        return []
    return [line.strip() for line in text(path).splitlines() if line.strip().startswith("seis.")]


def batch_gaps(path: str) -> list:
    stamps = [datetime.fromisoformat(b["ts"].replace("Z", "+00:00")) for b in tagged(path, "BATCH ") if b["rows"]]
    return [(b - a).total_seconds() for a, b in zip(stamps, stamps[1:])]


def grid_report(path: str, interval: int) -> dict:
    """Spark's processing-time trigger fires on multiples of the interval. A batch that overruns it is followed at once by
    the next ones, which catch up, so the first gaps can be shorter; from the first batch that starts on the grid every gap is
    at least the interval."""
    stamps = [datetime.fromisoformat(b["ts"].replace("Z", "+00:00")).timestamp() for b in tagged(path, "BATCH ") if b["rows"]]
    on_grid = [i for i, t in enumerate(stamps) if min(t % interval, interval - t % interval) <= 1.0]
    first = on_grid[0] if on_grid else len(stamps)
    gaps = [b - a for a, b in zip(stamps[first:], stamps[first + 1:])]
    all_gaps = [b - a for a, b in zip(stamps, stamps[1:])]
    return {"interval_s": interval, "batches": len(stamps), "first_batch_on_the_grid": first,
            "gaps_after_that_min_s": round(min(gaps), 2) if gaps else None, "median_gap_s": round(statistics.median(all_gaps), 2),
            "ok": len(gaps) >= 6 and min(gaps) >= interval - 1.0 and abs(statistics.median(all_gaps) - interval) <= 0.5}


def foreign_names(tag: str) -> set:
    """Containers of other sessions, as the harnesses saw them (docker ps without the seismic- prefix, at start and end).
    The replay container has a random name too, and is ours; it is in none of these files."""
    names = set()
    logs = os.path.join(ROOT, "out", "logs")
    for name in sorted(os.listdir(logs)):
        if re.fullmatch(rf"p4d_{re.escape(tag)}_(hive_)?foreign_\w+\.txt", name):
            names |= {line.split()[0] for line in text(os.path.join(logs, name)).splitlines()[1:] if line.strip()}
    return names


def stack(stats_csv: str, foreign: set) -> dict:
    by_ts, per = defaultdict(dict), defaultdict(float)
    with open(stats_csv, encoding="utf-8-sig") as f:
        for line in f:
            parts = line.strip().split(",", 2)
            if len(parts) < 3 or " / " not in parts[2] or not parts[2][:1].isdigit():
                continue
            ts, name, usage = parts
            m = re.match(r"([\d.]+)\s*([A-Za-z]+)", usage.split(" / ")[0])
            used = float(m.group(1)) * UNITS[m.group(2)]
            by_ts[ts][name] = used
            per[name] = max(per[name], used)
    gib = lambda v: round(v / 1024 ** 3, 2)
    project = lambda d: sum(v for k, v in d.items() if k not in foreign)
    best_all, best_project = max(by_ts, key=lambda t: sum(by_ts[t].values())), max(by_ts, key=lambda t: project(by_ts[t]))
    return {"samples": len(by_ts), "project_peak_gib": gib(project(by_ts[best_project])), "project_peak_at": best_project,
            "all_containers_peak_gib": gib(sum(by_ts[best_all].values())), "all_peak_at": best_all,
            "foreign_at_all_peak_mib": {k: round(v / 1024 ** 2) for k, v in by_ts[best_all].items() if k in foreign},
            "foreign_seen": sorted(foreign),
            "not_seismic_named_but_ours": sorted(k for k in per if not k.startswith("seismic-") and k not in foreign),
            "peak_per_container_mib": {k: round(v / 1024 ** 2) for k, v in sorted(per.items())}}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    for name in ("--tag", "--export", "--out"):
        ap.add_argument(name, required=True)
    a = ap.parse_args()
    log = lambda suffix: os.path.join(ROOT, "out", "logs", f"p4d_{a.tag}_{suffix}")
    live, bounded = f"p4d-live-{a.tag}", f"p4d-bounded-{a.tag}"
    checks = {}

    def check(name, ok, detail):
        checks[name] = {"ok": bool(ok), "detail": detail}

    tables = {t: load(a.export, t) for t in ("triggers_avro", "station_health_avro", "candidates_avro",
                                             "candidate_transitions_avro", "experiment_runs", "experiment_run_segments")}
    of = lambda t, run: [r for r in tables[t] if r["run_id"] == run]

    # rows of both modes
    counts = {}
    for kind, run in (("live", live), ("bounded", bounded)):
        counts[kind] = {"triggers": len(of("triggers_avro", run)), "health": len(of("station_health_avro", run)),
                        "candidate_rows": len(of("candidates_avro", run)),
                        "candidates": len({r["candidate_id"] for r in of("candidates_avro", run)}),
                        "history_rows": len(of("candidate_transitions_avro", run))}
    check("both modes hold 476 triggers, 295 health rows, 182 candidate rows of 41 candidates",
          all({k: c[k] for k in EXPECT} == EXPECT and c["history_rows"] == 182 for c in counts.values()), counts)
    for name in ("live_check", "bounded_check"):
        report = json.load(open(log(f"{name}.json"), encoding="utf-8"))
        check(f"rows equal the offline core ({name.split('_')[0]})", report["ok"], {"candidates": report["candidates"]})
    reconcile = json.load(open(log("reconcile.json"), encoding="utf-8"))
    check("reconcile report live against bounded is empty", reconcile["equal"] and reconcile["differences"] == 0,
          {n: [t["live"], t["bounded"]] for n, t in reconcile["tables"].items()})
    timestamps = json.load(open(log("timestamps.json"), encoding="utf-8"))
    check("every new bounded row has its TIMESTAMP twins equal to the _ms columns; the Avro tables are the contract's",
          timestamps["ok"], {"bounded_rows": {t: v["rows"] for t, v in timestamps["bounded_parquet"].items()},
                             "live_avro_files": {t: v["files"] for t, v in timestamps["live_avro"].items()},
                             "problems": timestamps["problems"]})

    # one experiment_runs row per run, from the segments; a second finalize changes nothing
    merged_ok, detail = True, {}
    for run in (live, bounded):
        rows, segs = of("experiment_runs", run), of("experiment_run_segments", run)
        want = segments.merge(run, segs) if segs else None
        same = len(rows) == 1 and want is not None and {k: rows[0][k] for k in want} == want
        first = tagged(log(f"finalize_{run}_out.txt"), "FINALIZE ")
        again = tagged(log(f"finalize_again_{run}_out.txt"), "FINALIZE ")
        detail[run] = {"rows": len(rows), "segments": len(segs), "row_equals_merge_of_segments": same,
                       "first_finalize_files": first[0]["files_written"] if first else None,
                       "second_finalize_files": again[0]["files_written"] if again else None,
                       "commits": sorted({r["code_commit"] for r in segs}), "segments_start": sorted(str(r["start_time"]) for r in segs)}
        merged_ok &= (same and len(segs) == 2 and detail[run]["first_finalize_files"] == 1
                      and detail[run]["second_finalize_files"] == 0)
    first_listing, second_listing = text(log("runs_after_first_finalize.txt")), text(log("runs_after_second_finalize.txt"))
    check("one experiment_runs row per new run (the merge of its two segments); a second finalize changes nothing",
          merged_ok and first_listing == second_listing and first_listing.count("part-p4d") == 2 * 2,
          {**detail, "folder_listing_and_checksums_identical": first_listing == second_listing})

    # reconcile_sink, list-only, on the sink folders of Phase 1
    reports = tagged(log("sink_report_out.txt"), "SINK_REPORT ")
    done = tagged(log("sink_report_out.txt"), "SINK_REPORT_DONE ")
    before, after = text(log("phase1_before.txt")), text(log("phase1_after.txt"))
    check("list-only reconcile_sink deletes nothing: reported on every Phase 1 folder, listing and checksums unchanged",
          bool(reports) and done and done[0]["folders"] == len(reports) and all(r.get("orphans_deleted", 0) == 0 for r in reports)
          and before == after and "== checksums" in before,
          {"folders": len(reports), "refused": {r["folder"]: r["refused"][:140] for r in reports if "refused" in r},
           "with_orphans": {r["folder"]: r["orphans_found"] for r in reports if r.get("orphans_found")},
           "clean": sum(1 for r in reports if "refused" not in r and not r.get("orphans_found"))})

    # nothing under /seismic, no seis.* topic
    seismic_before, seismic_after = text(log("seismic_before.txt")), text(log("seismic_after.txt"))
    totals = re.findall(r"^\s*(\d+)\s+(\d+)\s+(\d+)\s+/seismic\s*$", seismic_after, re.M)
    check("/seismic listing and checksums unchanged (312 files); no topic seis.*",
          seismic_before == seismic_after and totals and totals[0][1] == "312"
          and seis_topics(log("seis_topics_before.txt")) == seis_topics(log("seis_topics_after.txt")) == [],
          {"directories_files_bytes": totals[0] if totals else None})

    # the trigger interval option
    uc1_grid, uc2_grid = grid_report(log("live_uc1_out.txt"), 15), grid_report(log("live_uc2_out.txt"), 10)
    check("--live-trigger-seconds 15 puts the batches of live UC1 on a 15 s grid, live UC2 without the option on the default 10 s one",
          uc1_grid["ok"] and uc2_grid["ok"], {"uc1": uc1_grid, "uc2": uc2_grid})

    # memory: the Spark stage and the Hive stage
    foreign = foreign_names(a.tag)
    stage = stack(log("stats.csv"), foreign)
    oom = text(log("oom.txt")).strip()
    check(f"project peak <= {STACK_GATE_GIB} GiB (and with the containers of other sessions), no OOM",
          stage["project_peak_gib"] <= STACK_GATE_GIB and stage["all_containers_peak_gib"] <= STACK_GATE_GIB and oom == "oom events: 0",
          {"spark_stage": stage, "oom": oom})

    # Hive, in a UTC session
    h = lambda name: os.path.join(ROOT, "out", "logs", f"p4d_{a.tag}_hive_{name}")
    zone = rows_of(h("session_zone.tsv"))
    check("Hive session runs in UTC", zone == [["hive.local.time.zone=UTC"]], zone)
    want_counts = {"bounded_triggers": 476, "bounded_health": 295, "bounded_candidates": 182, "live_triggers": 476,
                   "live_health": 295, "live_candidates": 182, "transitions": 182}
    got_counts = {}
    for name, n in want_counts.items():
        rows = {r[0]: int(r[1]) for r in rows_of(h(f"count_{name}.tsv"))}
        got_counts[name] = rows
    check("Hive counts equal the files, per run id",
          all(set(rows) == {live if name.startswith(("live", "trans")) and name != "transitions" else bounded}
              or (name == "transitions" and set(rows) == {live, bounded}) for name, rows in got_counts.items())
          and all(n == want_counts[name] for name, rows in got_counts.items() for n in rows.values()), got_counts)
    distinct = {r[0]: int(r[1]) for r in rows_of(h("candidates_distinct.tsv"))}
    check("41 candidates in Hive", distinct == {bounded: 41}, distinct)
    ts_ok, ts_detail = True, {}
    for name, table, columns in (("ts_triggers", "triggers_avro", ["trigger_event_ms", "emitted_wall_ms"]),
                                 ("ts_health", "station_health_avro", ["minute_event_ms"]),
                                 ("ts_candidates", "candidates_avro", ["first_trigger_event_ms"])):
        rows = of(table, bounded)
        want = [str(len(rows))]
        for c in columns:
            lo, hi = min(r[c] for r in rows), max(r[c] for r in rows)
            want += [str(len(rows)), "0", "0", str(lo), str(hi), utc(lo), utc(hi)]
        got = rows_of(h(f"{name}.tsv"))
        ts_detail[name] = got
        ts_ok &= got == [[bounded] + want]
    sample = rows_of(h("ts_sample.tsv"))
    control = rows_of(h("control_zone.tsv"))
    check("in Hive under UTC the physical *_ts equal *_ms in every new bounded row (round trip, unix_timestamp = ms DIV 1000), "
          "and a non-UTC session fails that check for every row",
          ts_ok and len(sample) == 20 and all(r[2] == utc(int(r[1])) and r[4] == utc(int(r[3])) and r[5] == r[6] for r in sample)
          and len(control) == 1 and control[0][1] == control[0][2] == "476", {"views": ts_detail, "control": control})
    runs, segs = rows_of(h("runs.tsv")), rows_of(h("segments.tsv"))
    check("Hive: one experiment_runs row per new run, two segment rows each",
          [r[0] for r in runs] == [bounded, live] and Counter(r[0] for r in segs) == {live: 2, bounded: 2},
          {"runs": [r[:7] for r in runs], "segments": len(segs)})
    hs2 = memory_report(h("hs2_memory.log"), h("cgroup_hs2_end.txt"))
    meta = memory_report(h("meta_memory.log"), h("cgroup_meta_end.txt"))
    hive_stage = stack(h("stats.csv"), foreign)
    check(f"Hive stage: HiveServer2 peak <= {HS2_LIMIT_MIB} MiB, no OOM kill, stack <= {STACK_GATE_GIB} GiB",
          hs2["peak_usage_mib"] <= HS2_LIMIT_MIB and hs2["memory.events"]["oom_kill"] == meta["memory.events"]["oom_kill"] == 0
          and hive_stage["all_containers_peak_gib"] <= STACK_GATE_GIB, {"hs2": hs2, "metastore_peak_mib": meta["peak_usage_mib"],
                                                                         "stack": hive_stage})

    result = {"ok": all(c["ok"] for c in checks.values()), "failed": [n for n, c in checks.items() if not c["ok"]], "checks": checks}
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        f.write(json.dumps(result, indent=1, default=str) + "\n")
    for name, c in checks.items():
        print(f"{'PASS' if c['ok'] else 'FAIL'}  {name}")
    sys.exit(0 if result["ok"] else 1)


if __name__ == "__main__":
    main()
