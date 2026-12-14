"""Host checks of the Phase 6d Dev-day acceptance run (no Spark).

  check_p6d.py --export out/export/p6dacc-<tag> --live p6-live-dev-<tag> --bounded p6-bounded-dev-<tag> \\
      --before <listing> --after <listing> --hive-dir out/logs --hive-prefix out/logs/p6dacc_<tag>_hive_ --out docs/results/F.json

The export directory holds /seismic (as seismic/) and the bounded scratch run (as bounded/<name>/), so that one reconcile reads both runs.

reconcile   the live run (in /seismic) against the bounded run (scratch in /spike): triggers, station health, candidates, matches, predictions,
            the UC4 feature rows and the unscored rows, 0 differences (reconcile.py --uc4; wall-clock columns are not compared)
append_only the listing of /seismic before and after: no file removed or changed (size, time, checksum), no directory removed, and every new
            file belongs to the live run (contract tables, side tables, experiment_runs)
runs        one experiment_runs row for each run, model_versions eew_magnitude:v1, the commit label the run recorded
hive        the Hive counts of the live run (out/logs/p6dacc_<tag>_hive_*.tsv) equal the rows of the files, and SHOW PARTITIONS of every table equals
            the leaf folders of /seismic in the listing"""
import argparse
import json
import os
import re
import sys
from collections import Counter

sys.dont_write_bytecode = True
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src", "replay"))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from check_uc2_day import listing  # noqa: E402
from compare_uc1 import load  # noqa: E402
import reconcile  # noqa: E402


def tsv(path):
    with open(path, encoding="utf-8", errors="replace") as f:
        lines = [line.rstrip("\r\n") for line in f]
    # the first line is the query, the second the column names
    return [line.split("\t") for line in lines[2:] if line and not line.startswith(("Picked up", "SLF4J"))]


def leaf_partitions(files, table):
    """The partition folders (k=v/k=v) of a table in a /seismic listing: the folders that hold files, below the table folder."""
    out = set()
    for path in files:
        m = re.search(rf"/{table}/((?:[^/]+=[^/]+/)+)[^/]+$", path)
        if m:
            out.add(m.group(1).rstrip("/"))
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--export", required=True)
    ap.add_argument("--live", required=True)
    ap.add_argument("--bounded", required=True)
    ap.add_argument("--before", required=True)
    ap.add_argument("--after", required=True)
    ap.add_argument("--hive-dir")
    ap.add_argument("--hive-prefix")
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    if os.path.exists(a.out):
        raise SystemExit(f"{a.out} exists: a result is not overwritten")
    result, ok = {"live": a.live, "bounded": a.bounded}, True

    rep = reconcile.reconcile(a.export, a.live, a.bounded, uc4=True)
    result["reconcile"] = {"differences": rep["differences"], "equal": rep["equal"],
                           "rows_live_bounded": {k: [v["live"], v["bounded"]] for k, v in rep["tables"].items()}}
    ok &= rep["equal"]

    (before, dirs_before), (after, dirs_after) = listing(a.before), listing(a.after)
    new = sorted(set(after) - set(before))
    mine = lambda p: a.live in p
    result["append_only"] = {"files_before": len(before), "files_after": len(after), "removed": sorted(set(before) - set(after)),
                             "changed": sorted(p for p in set(before) & set(after) if before[p] != after[p]),
                             "directories_removed": sorted(dirs_before - dirs_after), "new_files": len(new),
                             "new_files_not_of_the_live_run": [p for p in new if not mine(p)][:20],
                             "new_files_by_table": dict(sorted(Counter(re.sub(r".*/seismic/", "", p).split("/")[0] if "/side/" not in p else "side/" + p.split("/side/")[1].split("/")[0]
                                                                       for p in new).items()))}
    s = result["append_only"]
    ok &= bool(before) and not (s["removed"] or s["changed"] or s["directories_removed"] or s["new_files_not_of_the_live_run"])

    runs = {r: [x for x in load(a.export, "experiment_runs") if x["run_id"] == r] for r in (a.live, a.bounded)}
    result["experiment_runs"] = {r: [{k: str(x.get(k)) for k in ("run_kind", "code_commit", "rule_version", "feature_version", "model_versions", "replay_speed")}
                                     for x in rows] for r, rows in runs.items()}
    ok &= all(len(rows) == 1 and rows[0]["model_versions"] == "eew_magnitude:v1" for rows in runs.values())

    preds = [r for r in load(a.export, "predictions_avro") if r["run_id"] == a.live]
    result["predictions_live"] = {"rows": len(preds), "distinct_candidates": len({r["entity_id"] for r in preds}),
                                  "model_versions": dict(Counter((r["model_name"], r["model_version"]) .__str__() for r in preds)),
                                  "alerted": sum(bool(r["alerted"]) for r in preds)}

    if a.hive_prefix:
        hive = {}
        counted = {"candidates_avro": "candidates_avro", "triggers_avro": "triggers_avro", "station_health_avro": "station_health_avro",
                   "candidate_transitions_avro": "candidate_transitions_avro"}
        for table in counted:
            rows = {r[0]: int(r[1]) for r in tsv(f"{a.hive_prefix}count_{table}.tsv")}
            files = len([r for r in load(a.export, table) if r["run_id"] == a.live])
            hive[table] = {"hive": rows.get(a.live), "files": files, "equal": rows.get(a.live) == files}
        pr = [r for r in tsv(f"{a.hive_prefix}count_predictions_avro.tsv") if r[0] == a.live]
        hive["predictions_avro"] = {"hive": int(pr[0][3]) if pr else None, "distinct": int(pr[0][4]) if pr else None, "files": len(preds),
                                    "equal": bool(pr) and int(pr[0][3]) == len(preds) == int(pr[0][4]), "alerted_hive": int(pr[0][5]) if pr else None}
        joined = tsv(f"{a.hive_prefix}joined.tsv")
        hive["predictions_joined_to_preliminary_candidates"] = int(joined[0][0]) if joined else None
        order = tsv(f"{a.hive_prefix}order_wall.tsv")
        hive["wall_order_violations"] = int(order[0][1]) if order else None
        parts = {}
        for table in ("predictions_avro", "candidates_avro", "triggers_avro", "station_health_avro", "candidate_transitions_avro"):
            shown = {r[0] for r in tsv(f"{a.hive_prefix}partitions_{table}.tsv") if r and r[0]}
            leaves = leaf_partitions(after, table)
            parts[table] = {"hive": len(shown), "hdfs_leaf_folders": len(leaves), "equal": shown == leaves,
                            "only_hive": sorted(shown - leaves)[:5], "only_hdfs": sorted(leaves - shown)[:5]}
        hive["partitions"] = parts
        result["hive"] = hive
        ok &= (all(v["equal"] for k, v in hive.items() if isinstance(v, dict) and "equal" in v) and all(p["equal"] for p in parts.values())
               and hive["predictions_joined_to_preliminary_candidates"] == len(preds) and not hive["wall_order_violations"])
    result["ok"] = bool(ok)
    text = json.dumps(result, indent=1, default=str)
    print(text)
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        f.write(text + "\n")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
