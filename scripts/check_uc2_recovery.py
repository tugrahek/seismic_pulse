"""Compares interrupted UC2 runs with what an uninterrupted run must produce. Runs on the host.

  check_uc2_recovery.py --export out/export/<name> --runs RUN... --triggers out/p3/<dir>/clean.jsonl \\
      --catalog out/replay/p3_catalog_dryrun.jsonl --out out/logs/<name>.json
      [--dup-run RUN --dup-triggers out/p3/<dir>/dup.jsonl --uc1-export out/export/<name> --uc1-run RUN]

The expected rows are the core run on the clean trigger topic (a dump of it) and the catalog dry run. Each run must hold
exactly those candidate and history rows: nothing missing, extra or repeated. With --dup-*, the trigger topic UC2 read for
that run must hold repeated messages (a killed UC1 published a batch twice) and, without them, the clean triggers; and the
killed UC1 run's tables must equal those of an uninterrupted UC1 run."""
import argparse
import json
import os
import sys
from collections import Counter

sys.dont_write_bytecode = True  # the course package is read-only
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src", "replay"))
from compare_uc1 import ASSETS, canon, load  # noqa: E402
from check_uc2 import CANDIDATE, TRANSITION, difference, of_run, read_jsonl  # noqa: E402
import reference_uc2  # noqa: E402
from seismic import config as cfgmod  # noqa: E402
from seismic import uc2  # noqa: E402


def messages(dump: str) -> list:
    return [m["value"] for m in sorted(read_jsonl(dump), key=lambda m: (m["partition"], m["offset"]))]


def trigger_keys(msgs: list) -> Counter:
    return Counter((m["seed_id"], m["kind"], m["trigger_event_ms"]) for m in msgs if m["type"] == "trigger")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--export", required=True)
    ap.add_argument("--runs", nargs="+", required=True)
    ap.add_argument("--triggers", required=True)
    ap.add_argument("--catalog", required=True)
    ap.add_argument("--partitions", type=int, default=12)
    ap.add_argument("--dup-run")
    ap.add_argument("--dup-triggers")
    ap.add_argument("--uc1-export")
    ap.add_argument("--uc1-run")
    ap.add_argument("--out", required=True)
    a = ap.parse_args()

    clean = messages(a.triggers)
    core = uc2.Uc2(uc2.Params.from_rules(cfgmod.load(os.path.join(ROOT, "conf", "rules.v1.json")).raw),
                   uc2.load_stations(os.path.join(ASSETS, "data", "stations.csv")), a.partitions)
    out, _ = reference_uc2.replay(core, read_jsonl(a.catalog) + clean, sample_every=1 << 30)
    expected = [r for r in out if r["record_type"] == uc2.CANDIDATE]
    result = {"expected_rows": len(expected), "runs": {}, "ok": bool(expected)}
    for run in a.runs:
        entry = {name: difference(of_run(a.export, table, run), expected, columns) for name, table, columns in (
            ("candidates_avro", "candidates_avro", CANDIDATE),
            ("candidate_transitions_avro", "candidate_transitions_avro", TRANSITION))}
        entry["late_rows"] = len(of_run(a.export, "late_triggers", run))
        entry["ok"] = not entry["late_rows"] and all(
            d["rows"] and not d["only_here"] and not d["only_other"] for d in entry.values() if isinstance(d, dict))
        result["runs"][run] = entry
        result["ok"] &= entry["ok"]

    if a.dup_run:
        dup, once = trigger_keys(messages(a.dup_triggers)), trigger_keys(clean)
        tables = {}
        for table in ("triggers_avro", "station_health_avro"):
            left = [r for r in load(a.export, table) if r["run_id"] == a.dup_run]
            right = [r for r in load(a.uc1_export, table) if r["run_id"] == a.uc1_run]
            x, y = Counter(canon(left)), Counter(canon(right))
            tables[table] = {"rows": len(left), "uninterrupted_rows": len(right),
                             "only_here": sum((x - y).values()), "only_other": sum((y - x).values())}
        result["uc1_killed"] = {
            "run": a.dup_run, "trigger_messages": sum(dup.values()), "distinct_triggers": len(dup),
            "repeated_messages": sum(dup.values()) - len(dup), "distinct_equal_clean": set(dup) == set(once),
            "tables": tables}
        result["uc1_killed"]["ok"] = (result["uc1_killed"]["repeated_messages"] > 0 and set(dup) == set(once) and all(
            t["rows"] and not t["only_here"] and not t["only_other"] for t in tables.values()))
        result["ok"] &= result["uc1_killed"]["ok"]

    text = json.dumps(result, indent=1)
    print(text)
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        f.write(text + "\n")
    sys.exit(0 if result["ok"] else 1)


if __name__ == "__main__":
    main()
