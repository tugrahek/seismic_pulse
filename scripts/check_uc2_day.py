"""Checks of the full-day run in the contract tables, on an export of /seismic. Runs on the host.

  check_uc2_day.py --export out/export/<name> --live RUN --bounded RUN --uc1-reference RUN --commit HASH \\
      --expect CANDIDATES CONFIRMED MATCHED --before <listing> --after <listing> --out <json>

For the live and the bounded run: the expected counts, no repeated row in any table, no late trigger, no catalog event
held by two candidates, the candidate files carry exactly the contract schema (bounded Parquet files also its TIMESTAMP
twin), the run's provenance: the two rows of the jobs in experiment_runs (runs before Phase 4d), or one finalized row and the
two segment rows of the jobs in side/experiment_run_segments, each with the commit. UC1 rows of both runs equal those of the reference run. The listings (ls and checksums of /seismic before and
after) show that nothing which existed before was changed or removed. A listing is the output of
'hdfs dfs -ls -R /seismic' (columns permissions, size, date, time, path) under a line '== listing', followed by
'hdfs dfs -checksum' of every file under '== checksums'; scripts/list-seismic.sh writes it (run by scripts/hdfs-client.ps1)."""
import argparse
import glob
import json
import os
import sys
from collections import Counter

sys.dont_write_bytecode = True  # the course package is read-only
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src", "replay"))
from compare_uc1 import ASSETS, canon, load  # noqa: E402

CONTRACT = ("run_id", "candidate_id", "state", "first_trigger_event_ms", "stations", "catalog_event_id", "catalog_version")
HISTORY = ("run_id", "candidate_id", "state", "state_event_ms", "catalog_event_id", "catalog_version")
RANK = {"PRELIMINARY": 0, "CONFIRMED": 1, "PENDING_VALIDATION": 2, "UNMATCHED": 3, "MATCHED": 4, "REVISED": 5, "DISCARDED": 6}


def repeats(rows, columns):
    return sum(n - 1 for n in Counter(json.dumps([r[c] for c in columns]) for r in rows).values() if n > 1)


def listing(path):
    """files: path -> (size, date, time, checksum); directories: set of paths."""
    files, dirs, sums, section = {}, set(), {}, None
    for line in open(path, encoding="utf-8"):
        if line.startswith("== "):
            section = line.split()[1]
            continue
        f = line.split()
        if section == "listing" and len(f) == 5:
            if f[0].startswith("d"):
                dirs.add(f[4])
            else:
                files[f[4]] = tuple(f[1:4])
        elif section == "checksums" and len(f) == 3:
            sums[f[0]] = f[2]
    return {p: v + (sums[p],) for p, v in files.items()}, dirs


def schemas(export, run):
    """Distinct field lists of the candidate files of a run (Avro writer schema or Parquet columns)."""
    import fastavro
    import pyarrow.parquet as pq
    found = set()
    for path in glob.glob(os.path.join(export, "**", "candidates_avro", "**", f"part-{run}-b*"), recursive=True):
        if path.endswith(".avro"):
            with open(path, "rb") as f:
                fields = fastavro.reader(f).writer_schema["fields"]
            found.add(json.dumps([[x["name"], x["type"]] for x in fields]))
        else:
            found.add(json.dumps(pq.ParquetFile(path).schema_arrow.names))
    return [json.loads(x) for x in found]


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    for name in ("--export", "--live", "--bounded", "--uc1-reference", "--commit", "--before", "--after", "--out"):
        ap.add_argument(name, required=True)
    ap.add_argument("--expect", type=int, nargs=3, required=True)
    a = ap.parse_args()
    with open(os.path.join(ASSETS, "contract", "avro", "candidates_avro.avsc"), encoding="utf-8") as f:
        avsc = json.load(f)["fields"]
    contract_avro = [[x["name"], x["type"]] for x in avsc]
    tables = {t: load(a.export, t) for t in ("triggers_avro", "station_health_avro", "candidates_avro",
                                             "candidate_transitions_avro", "late_triggers", "experiment_runs",
                                             "experiment_run_segments")}
    of = lambda t, run: [r for r in tables[t] if r["run_id"] == run]
    result, ok = {"runs": {}}, True
    for kind, run in (("live", a.live), ("bounded", a.bounded)):
        cands, history = of("candidates_avro", run), of("candidate_transitions_avro", run)
        latest = {}
        for r in sorted(history, key=lambda r: (r["state_event_ms"], RANK[r["state"]])):
            latest[r["candidate_id"]] = r
        counts = [len(latest), len({r["candidate_id"] for r in history if r["state"] == "CONFIRMED"}),
                  sum(bool(r["catalog_event_id"]) for r in latest.values())]
        held = Counter(r["catalog_event_id"] for r in latest.values() if r["catalog_event_id"])
        found = schemas(a.export, run)
        plain = [n for n, _ in contract_avro]
        wanted = [contract_avro] if kind == "live" else [plain, plain + ["first_trigger_event_ts"]]
        jobs = of("experiment_runs", run)
        segments = of("experiment_run_segments", run)
        entry = {
            "rows": {"candidates_avro": len(cands), "history": len(history), "triggers_avro": len(of("triggers_avro", run)),
                     "station_health_avro": len(of("station_health_avro", run))},
            "candidates_confirmed_matched": counts,
            "repeated_rows": {"candidates_avro": repeats(cands, CONTRACT), "history": repeats(history, HISTORY),
                              "triggers_avro": repeats(of("triggers_avro", run), ("trigger_id",)),
                              "station_health_avro": repeats(of("station_health_avro", run), ("seed_id", "minute_event_ms"))},
            "late_trigger_rows": len(of("late_triggers", run)),
            "events_held_by_two_candidates": sum(n > 1 for n in held.values()),
            "candidate_files_schema_is_contract": len(found) == 1 and found[0] in wanted,
            "experiment_runs_commits": sorted(r["code_commit"] for r in jobs),
            "segment_commits": sorted(r["code_commit"] for r in segments),
        }
        runs_ok = (entry["experiment_runs_commits"] == [a.commit, a.commit] and not segments) or (
            entry["experiment_runs_commits"] == [a.commit] and entry["segment_commits"] == [a.commit, a.commit])
        entry["ok"] = (counts == a.expect and not any(entry["repeated_rows"].values()) and not entry["late_trigger_rows"]
                       and not entry["events_held_by_two_candidates"] and entry["candidate_files_schema_is_contract"]
                       and runs_ok)
        result["runs"][run] = entry
        ok &= entry["ok"]
    uc1 = {}
    for t in ("triggers_avro", "station_health_avro"):
        ref = Counter(canon(of(t, a.uc1_reference)))
        uc1[t] = {run: {"rows": len(of(t, run)), "reference_rows": sum(ref.values()),
                        "differing": sum((Counter(canon(of(t, run))) - ref).values()) + sum((ref - Counter(canon(of(t, run)))).values())}
                  for run in (a.live, a.bounded)}
        ok &= all(v["rows"] and not v["differing"] for v in uc1[t].values())
    result["uc1_equals_reference"] = uc1
    (before, dirs_before), (after, dirs_after) = listing(a.before), listing(a.after)
    result["seismic_append_only"] = {
        "files_before": len(before), "files_after": len(after), "removed": sorted(set(before) - set(after)),
        "changed": sorted(p for p in set(before) & set(after) if before[p] != after[p]),
        "directories_removed": sorted(dirs_before - dirs_after),
        "new_files_not_of_these_runs": sorted(p for p in set(after) - set(before)
                                              if not any(f"part-{r}-" in p or f"part-{r}." in p for r in (a.live, a.bounded))),
    }
    s = result["seismic_append_only"]
    ok &= bool(before) and not (s["removed"] or s["changed"] or s["directories_removed"] or s["new_files_not_of_these_runs"])
    result["ok"] = bool(ok)
    text = json.dumps(result, indent=1)
    print(text)
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        f.write(text + "\n")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
