"""Compares the UC2 rows of a Spark run with the core run offline on the same input. Runs on the host.

  check_uc2.py --export out/export/<name> --run RUN --catalog out/replay/p3_catalog_dryrun.jsonl --uc1-run RUN
        the offline core gets the triggers of a UC1 run from the export
  check_uc2.py --export out/export/<name> --run RUN --catalog <case>/catalog.jsonl --triggers <case>/triggers.jsonl \\
      --partitions 1 [--expected <case>/expected.json]
        the offline core gets the messages that were fed into the topics

candidates_avro (the contract columns; bounded Parquet files also hold the *_ts twins, which are not compared) and
side/candidate_transitions_avro must hold the same rows as the core (compared as multisets, run_id apart), each candidate
in the partition of its first trigger, and the late side output the same triggers. --other RUN also compares two Spark runs with each other. --expected gives the rows of each candidate."""
import argparse
import json
import os
import sys
from collections import Counter
from datetime import datetime, timezone

sys.dont_write_bytecode = True  # the course package is read-only
from compare_uc1 import ASSETS, ROOT, load  # noqa: E402
import reference_uc2  # noqa: E402  (also puts the course helpers and src on the path)
from seismic import config as cfgmod  # noqa: E402
from seismic import uc2  # noqa: E402

CANDIDATE = ("candidate_id", "state", "first_trigger_event_ms", "stations", "catalog_event_id", "catalog_version")
TRANSITION = ("candidate_id", "state", "state_event_ms", "catalog_event_id", "catalog_version")
LATE = ("seed_id", "trigger_event_ms")


def multiset(rows: list, columns: tuple) -> Counter:
    return Counter(json.dumps([r[k] for k in columns]) for r in rows)


def difference(spark: list, other: list, columns: tuple) -> dict:
    x, y = multiset(spark, columns), multiset(other, columns)
    return {"rows": len(spark), "other_rows": len(other), "only_here": sum((x - y).values()),
            "only_other": sum((y - x).values())}


def of_run(export: str, table: str, run: str) -> list:
    return [r for r in load(export, table) if r["run_id"] == run]


def read_jsonl(path: str) -> list:
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f]


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--export", required=True)
    ap.add_argument("--run", required=True)
    ap.add_argument("--catalog", required=True)
    source = ap.add_mutually_exclusive_group(required=True)
    source.add_argument("--uc1-run")
    source.add_argument("--triggers")
    ap.add_argument("--partitions", type=int, default=1)
    ap.add_argument("--expected")
    ap.add_argument("--other")
    ap.add_argument("--out", required=True)
    a = ap.parse_args()

    catalog = read_jsonl(a.catalog)
    if a.uc1_run:
        triggers = of_run(a.export, "triggers_avro", a.uc1_run)
        if not triggers:
            raise SystemExit(f"{a.uc1_run}: no triggers in {a.export}")
        messages = list(reference_uc2.trigger_topic(triggers))
    else:
        messages = read_jsonl(a.triggers)
    core = uc2.Uc2(uc2.Params.from_rules(cfgmod.load(os.path.join(ROOT, "conf", "rules.v1.json")).raw),
                   uc2.load_stations(os.path.join(ASSETS, "data", "stations.csv")), a.partitions)
    out, _ = reference_uc2.replay(core, catalog + messages, sample_every=1 << 30)
    expected_rows = [r for r in out if r["record_type"] == uc2.CANDIDATE]
    expected_late = [r for r in out if r["record_type"] == uc2.LATE_TRIGGER]

    candidates = of_run(a.export, "candidates_avro", a.run)
    transitions = of_run(a.export, "candidate_transitions_avro", a.run)
    late = of_run(a.export, "late_triggers", a.run)
    wrong_partition = sum(
        r["rule_version"] != "v1" or r["dt"] != datetime.fromtimestamp(
            r["first_trigger_event_ms"] / 1000, tz=timezone.utc).date().isoformat() for r in candidates)
    result = {
        "run": a.run,
        "candidates_avro": difference(candidates, expected_rows, CANDIDATE),
        "candidate_transitions_avro": difference(transitions, expected_rows, TRANSITION),
        "late_triggers": difference(late, expected_late, LATE),
        "candidates": len({r["candidate_id"] for r in candidates}),
        "states": dict(sorted(Counter(r["state"] for r in transitions).items())),
        "rows_in_wrong_partition": wrong_partition,
        "contract_columns": sorted(c for c in set().union(*(r.keys() for r in candidates)) - {"rule_version", "dt"}
                                   if not c.endswith("_ts")),
    }
    ok = bool(candidates) and not wrong_partition and all(
        not result[t]["only_here"] and not result[t]["only_other"]
        for t in ("candidates_avro", "candidate_transitions_avro", "late_triggers"))
    ok &= result["contract_columns"] == sorted(("run_id",) + CANDIDATE)
    if a.other:
        result["against_other_run"] = {
            "other": a.other,
            "candidates_avro": difference(candidates, of_run(a.export, "candidates_avro", a.other), CANDIDATE),
            "candidate_transitions_avro": difference(
                transitions, of_run(a.export, "candidate_transitions_avro", a.other), TRANSITION),
        }
        ok &= not any(d["only_here"] or d["only_other"] for k, d in result["against_other_run"].items() if k != "other")
    if a.expected:
        with open(a.expected, encoding="utf-8") as f:
            want = json.load(f)
        first = {r["candidate_id"]: r["first_trigger_event_ms"] for r in candidates}
        got = {}
        for r in sorted(transitions, key=lambda r: r["state_event_ms"]):
            if r["state"] not in (uc2.PRELIMINARY, uc2.CONFIRMED):
                got.setdefault(str(first[r["candidate_id"]]), []).append(
                    [r["state"], r["catalog_event_id"], r["catalog_version"]])
        result["expected_rows_per_candidate"] = got == want
        if got != want:
            result["got"] = got
        ok &= got == want
    result["ok"] = bool(ok)
    text = json.dumps(result, indent=1)
    print(text)
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        f.write(text + "\n")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
