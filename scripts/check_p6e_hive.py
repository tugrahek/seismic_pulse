"""Phase 6e: the Hive evidence of one latency run against the files (host, reads the tsv files of `p6e.ps1 -Stage hive` and an export).

  check_p6e_hive.py --export out/export/p6e-a-m71 --run p6-lat-m71-a --prefix out/logs/p6e_a_m71_hive_ --listing out/logs/p6e_a_m64_seismic_after.txt --out F

The counts of the run in every table equal the rows of its files, the predictions are distinct per candidate, every prediction joins a
PRELIMINARY candidate, the wall-clock order third <= ready <= emitted has 0 violations, and SHOW PARTITIONS of every table equals the leaf
folders in the given listing of /seismic (the one taken after the last run: Hive sees every run)."""
import argparse
import json
import os
import sys

sys.dont_write_bytecode = True
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src", "replay"))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from check_uc2_day import listing  # noqa: E402
from compare_uc1 import load  # noqa: E402
from check_p6d import leaf_partitions, tsv  # noqa: E402

TABLES = ("candidates_avro", "triggers_avro", "station_health_avro", "candidate_transitions_avro")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--export", required=True)
    ap.add_argument("--run", required=True)
    ap.add_argument("--prefix", required=True)
    ap.add_argument("--listing", required=True)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    if os.path.exists(a.out):
        raise SystemExit(f"{a.out} exists: a result is not overwritten")
    hive, ok = {}, True
    for t in TABLES:
        rows = {r[0]: int(r[1]) for r in tsv(f"{a.prefix}count_{t}.tsv")}
        files = len([r for r in load(a.export, t) if r["run_id"] == a.run])
        hive[t] = {"hive": rows.get(a.run), "files": files, "equal": rows.get(a.run) == files}
    preds = [r for r in load(a.export, "predictions_avro") if r["run_id"] == a.run]
    pr = [r for r in tsv(f"{a.prefix}count_predictions_avro.tsv") if r[0] == a.run]
    hive["predictions_avro"] = {"hive": int(pr[0][3]) if pr else None, "distinct": int(pr[0][4]) if pr else None, "files": len(preds),
                                "equal": bool(pr) and int(pr[0][3]) == len(preds) == int(pr[0][4]), "alerted_hive": int(pr[0][5]) if pr else None,
                                "alerted_files": sum(bool(r["alerted"]) for r in preds)}
    joined, order = tsv(f"{a.prefix}joined.tsv"), tsv(f"{a.prefix}order_wall.tsv")
    result = {"run": a.run, "tables": hive, "predictions_joined_to_preliminary_candidates": int(joined[0][0]) if joined else None,
              "wall_order_violations": int(order[0][1]) if order else None}
    after, _ = listing(a.listing)
    parts = {}
    for t in ("predictions_avro",) + TABLES:
        shown = {r[0] for r in tsv(f"{a.prefix}partitions_{t}.tsv") if r and r[0]}
        leaves = leaf_partitions(after, t)
        parts[t] = {"hive": len(shown), "hdfs_leaf_folders": len(leaves), "equal": shown == leaves, "only_hive": sorted(shown - leaves)[:5], "only_hdfs": sorted(leaves - shown)[:5]}
    result["partitions"] = parts
    ok = (all(v["equal"] for v in hive.values()) and all(p["equal"] for p in parts.values())
          and result["predictions_joined_to_preliminary_candidates"] == len(preds) and result["wall_order_violations"] == 0)
    result["ok"] = bool(ok)
    text = json.dumps(result, indent=1)
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        f.write(text + "\n")
    print(text)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
