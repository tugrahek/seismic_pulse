"""Shows that a live (Avro) and a bounded (Parquet) copy of the same tables in one export are never counted together:
the course scorer gives the same UC1 result for a run whether or not the other run's twin is in the export. (Host.)

  check_twins.py --export out/export/hour-x/hour --work out/export/hour-x-twins --live RUN --bounded RUN \
                 --start 2019-07-06T03:00:00Z --end 2019-07-06T04:00:00Z

A control repeats the live copy inside the export under the SAME run id: the scorer then counts the triggers twice, so
it does read both folders, and only the run_id filter keeps the twins apart.
"""
import argparse
import json
import os
import shutil
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
ASSETS = os.path.join(ROOT, "course-assets-v1")


def score(export: str, run_id: str, start: str, end: str) -> dict:
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")  # nothing is written into the read-only course package
    p = subprocess.run([sys.executable, "-B", os.path.join(ASSETS, "scorer", "scorer.py"), "--export", export, "--assets",
                        os.path.join(ASSETS, "data"), "--run-id", run_id, "--uc", "1", "--start", start, "--end", end],
                       capture_output=True, text=True, env=env)
    if p.returncode:
        raise SystemExit(f"scorer failed: {p.stderr[-2000:]}")
    r = json.loads(p.stdout)
    return {"uc1": r["uc1"], "station_health": r["station_health"]}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--export", required=True, help="export holding live/ and bounded/")
    ap.add_argument("--work", required=True, help="new directory for the single-twin and control copies")
    ap.add_argument("--live", required=True)
    ap.add_argument("--bounded", required=True)
    ap.add_argument("--start", required=True)
    ap.add_argument("--end", required=True)
    ap.add_argument("--out")
    a = ap.parse_args()
    if os.path.exists(a.work):
        raise SystemExit(f"{a.work} exists: use a new directory")
    both = a.export
    live_only, bounded_only, control = (os.path.join(a.work, n) for n in ("live-only", "bounded-only", "control"))
    shutil.copytree(os.path.join(both, "live"), os.path.join(live_only, "live"))
    shutil.copytree(os.path.join(both, "bounded"), os.path.join(bounded_only, "bounded"))
    shutil.copytree(os.path.join(both, "live"), os.path.join(control, "live"))
    shutil.copytree(os.path.join(both, "live"), os.path.join(control, "bounded"))
    result = {"window": [a.start, a.end]}
    for name, run, single in (("live", a.live, live_only), ("bounded", a.bounded, bounded_only)):
        alone, together = score(single, run, a.start, a.end), score(both, run, a.start, a.end)
        result[name] = {"run_id": run, "single_twin": alone, "both_twins": together, "equal": alone == together}
    doubled = score(control, a.live, a.start, a.end)
    result["control_same_run_id_twice"] = {
        "triggers": doubled["uc1"]["triggers"], "health_rows": doubled["station_health"]["rows"],
        "is_doubled": doubled["uc1"]["triggers"] == 2 * result["live"]["single_twin"]["uc1"]["triggers"]}
    result["ok"] = (result["live"]["equal"] and result["bounded"]["equal"]
                    and result["live"]["single_twin"]["uc1"]["triggers"] > 0
                    and result["control_same_run_id_twice"]["is_doubled"])
    text = json.dumps(result, indent=1)
    print(text)
    if a.out:
        with open(a.out, "w", encoding="utf-8") as f:
            f.write(text + "\n")
    sys.exit(0 if result["ok"] else 1)


if __name__ == "__main__":
    main()
