"""Scores one run with the course scorer (UC1) and writes <out-dir>/<run_id>.json. Runs on the host.

The file holds the scorer's output unchanged, plus 'derived' (F1, which the scorer does not report) and 'run' (the run's
experiment_runs row from the same export).

  score_uc1.py --export out/export/dev-a --run-id RUN --start 2019-07-06T00:00:00Z --end 2019-07-07T00:00:00Z
"""
import argparse
import json
import os
import subprocess
import sys

sys.dont_write_bytecode = True  # the course package is read-only
from compare_uc1 import ASSETS, ROOT, load  # noqa: E402

KEPT = ("run_kind", "code_commit", "assets_version", "rule_version", "reorder_lateness_ms", "replay_speed",
        "replay_offset_ms", "source_offsets", "start_time", "end_time")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--export", required=True)
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--start", required=True)
    ap.add_argument("--end", required=True)
    ap.add_argument("--out-dir", default=os.path.join(ROOT, "docs", "results"))
    a = ap.parse_args()
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    p = subprocess.run([sys.executable, "-B", os.path.join(ASSETS, "scorer", "scorer.py"), "--export", a.export,
                        "--assets", os.path.join(ASSETS, "data"), "--run-id", a.run_id, "--uc", "1",
                        "--start", a.start, "--end", a.end], capture_output=True, text=True, env=env)
    if p.returncode:
        raise SystemExit(f"scorer failed: {p.stderr[-2000:]}")
    result = json.loads(p.stdout)
    u = result["uc1"]
    if not u["triggers"]:
        raise SystemExit(f"{a.run_id}: no triggers in {a.export}")
    result["derived"] = {"f1": 2 * u["matched"] / (u["triggers"] + u["picks"])}
    rows = [r for r in load(a.export, "experiment_runs") if r["run_id"] == a.run_id]
    if len(rows) != 1:
        raise SystemExit(f"{a.run_id}: {len(rows)} experiment_runs rows, expected one uninterrupted run")
    result["run"] = {k: str(rows[0][k]) if k.endswith("_time") else rows[0][k] for k in KEPT}
    os.makedirs(a.out_dir, exist_ok=True)
    path = os.path.join(a.out_dir, f"{a.run_id}.json")
    if os.path.exists(path):
        raise SystemExit(f"{path} exists: a result is not overwritten")
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        json.dump(result, f, indent=1)
        f.write("\n")
    print(f"{a.run_id}: precision {u['precision']:.4f} recall {u['recall']:.4f} f1 {result['derived']['f1']:.4f} "
          f"(matched {u['matched']}, triggers {u['triggers']}, picks {u['picks']}) -> {os.path.relpath(path, ROOT)}")


if __name__ == "__main__":
    main()
