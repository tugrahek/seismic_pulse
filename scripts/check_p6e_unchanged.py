"""Earlier runs are unchanged after Phase 6e (host, reads two exports of /seismic).

  check_p6e_unchanged.py --old out/export/p6dacc-a --new out/export/p6e-<tag>-<last window> --new-runs p6-lat-m71-a p6-lat-m64-a \\
      --scorer-run p6-live-dev-a --scorer-saved docs/results/p6d-scorer-uc4-p6-live-dev-a.json --out F

files     every file of the old export (the whole of /seismic as it was after 6d: Phase 3 to 6d runs and the side tables) is in the new export with
          the same size and SHA-256; every new file belongs to a new run id
rows      rows per (table, run id) of /seismic in the old export equal those of the new export for every run id that is not new
scorer    the course scorer on the new export for one earlier run (same arguments as its saved result) gives the saved JSON again"""
import argparse
import hashlib
import json
import os
import subprocess
import sys
from collections import Counter

sys.dont_write_bytecode = True
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src", "replay"))
from compare_uc1 import load  # noqa: E402

TABLES = ("triggers_avro", "station_health_avro", "candidates_avro", "predictions_avro", "region_profiles_pq", "experiment_runs",
          "candidate_transitions_avro", "uc4_features", "uc4_unscored", "late_triggers", "late_chunks", "uc3_evaluation", "uc3_labels",
          "experiment_run_segments")


def files(root: str) -> dict:
    out = {}
    for base, _, names in os.walk(root):
        for n in names:
            path = os.path.join(base, n)
            rel = os.path.relpath(path, root).replace(os.sep, "/")
            with open(path, "rb") as f:
                out[rel] = (os.path.getsize(path), hashlib.sha256(f.read()).hexdigest())
    return out


def counts(root: str) -> Counter:
    c = Counter()
    for t in TABLES:
        for r in load(os.path.join(root, "seismic"), t):
            if r.get("run_id") is not None:
                c[(t, r["run_id"])] += 1
    return c


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--old", required=True)
    ap.add_argument("--new", required=True)
    ap.add_argument("--new-runs", nargs="+", required=True)
    ap.add_argument("--scorer-run", required=True)
    ap.add_argument("--scorer-saved", required=True)
    ap.add_argument("--scorer-start", default="2019-07-06T00:00:00Z")
    ap.add_argument("--scorer-end", default="2019-07-07T00:00:00Z")
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    if os.path.exists(a.out):
        raise SystemExit(f"{a.out} exists: a result is not overwritten")
    old, new = files(os.path.join(a.old, "seismic")), files(os.path.join(a.new, "seismic"))
    added = sorted(set(new) - set(old))
    result = {"files": {"old": len(old), "new": len(new), "missing_in_new": sorted(set(old) - set(new))[:10], "changed": sorted(p for p in set(old) & set(new) if old[p] != new[p])[:10],
                        "added": len(added), "added_not_of_a_new_run": [p for p in added if not any(r in p for r in a.new_runs)][:10]}}
    result["files"]["equal"] = not (result["files"]["missing_in_new"] or result["files"]["changed"] or result["files"]["added_not_of_a_new_run"])
    co, cn = counts(a.old), counts(a.new)
    kept = {k: v for k, v in cn.items() if k[1] not in a.new_runs}
    result["rows"] = {"old_groups": len(co), "runs": sorted({k[1] for k in co}), "new_groups_of_new_runs": sum(1 for k in cn if k[1] in a.new_runs),
                      "rows_old": sum(co.values()), "rows_new_without_new_runs": sum(kept.values()), "equal": kept == dict(co)}
    cmd = [sys.executable, "-B", os.path.join(ROOT, "course-assets-v1", "scorer", "scorer.py"), "--export", a.new, "--assets", os.path.join(ROOT, "course-assets-v1", "data"),
           "--run-id", a.scorer_run, "--uc", "2,4", "--start", a.scorer_start, "--end", a.scorer_end]
    got = json.loads(subprocess.run(cmd, check=True, capture_output=True, text=True, env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1"}).stdout)
    with open(a.scorer_saved, encoding="utf-8") as f:
        saved = json.load(f)
    result["scorer"] = {"run": a.scorer_run, "equal_to_saved": got == saved, "saved": os.path.basename(a.scorer_saved)}
    result["ok"] = bool(result["files"]["equal"] and result["rows"]["equal"] and result["scorer"]["equal_to_saved"])
    text = json.dumps(result, indent=1)
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        f.write(text + "\n")
    print(text)
    sys.exit(0 if result["ok"] else 1)


if __name__ == "__main__":
    main()
