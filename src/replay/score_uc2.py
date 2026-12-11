"""Scores one pipeline run (UC1 and UC2 under one run id) with the course scorer and writes <out-dir>/<run_id>.json.
Runs on the host.

  score_uc2.py --export out/export/<name> --run-id RUN --start 2019-07-06T00:00:00Z --end 2019-07-07T00:00:00Z

The file holds the scorer's output unchanged, plus 'derived' (F1; candidate counts; time to the first match; retracted
matches; the candidates whose scorer-visible row names another event than their latest one) and 'runs' (the
experiment_runs rows of the run: one per job for runs before Phase 4d, since then the one finalized row).

The scorer keeps the row of a candidate with the highest (state rank, catalog_version), so its time_to_match_s uses the
version of that row; time_to_first_match_s uses the version the candidate was first matched to."""
import argparse
import json
import os
import subprocess
import sys

sys.dont_write_bytecode = True  # the course package is read-only
from compare_uc1 import ASSETS, ROOT, load  # noqa: E402

sys.path.insert(0, os.path.join(ASSETS, "scorer"))
import scorer  # noqa: E402

KEPT = ("run_kind", "code_commit", "assets_version", "rule_version", "reorder_lateness_ms", "replay_speed",
        "replay_offset_ms", "source_offsets", "start_time", "end_time")


def history_of(export: str, run: str) -> dict:
    """candidate_id -> its rows of the history side table in the order they happened."""
    history = {}
    for r in load(export, "candidate_transitions_avro"):
        if r["run_id"] == run:
            history.setdefault(r["candidate_id"], []).append(r)
    for rows in history.values():
        rows.sort(key=lambda r: (r["state_event_ms"], scorer.STATE_RANK[r["state"]]))
    return history


def derived(export: str, run: str, t0: int, t1: int) -> dict:
    scorer.final_catalog(os.path.join(ASSETS, "data"))  # fills VERSIONS: (event_id, version) -> available_at
    history = history_of(export, run)
    first = {c: next((r for r in h if r["catalog_event_id"]), None) for c, h in history.items()}
    ranked = scorer.final_candidates(export, run, t0, t1)
    first_trigger = {c: r["first_trigger_event_ms"] for c, r in ranked.items()}
    delays = [(scorer.VERSIONS[(r["catalog_event_id"], r["catalog_version"])] - first_trigger[c]) / 1000
              for c, r in first.items() if r]
    retracted = [(c, b["catalog_event_id"]) for c, h in history.items() for a, b in zip(h, h[1:])
                 if a["catalog_event_id"] and a["catalog_event_id"] != b["catalog_event_id"]]
    hidden = []
    for c, r in sorted(ranked.items()):
        latest = history[c][-1]
        if r["catalog_event_id"] != latest["catalog_event_id"]:
            hidden.append({"candidate_id": c, "scorer_row": [r["state"], r["catalog_event_id"], r["catalog_version"]],
                           "latest_row": [latest["state"], latest["catalog_event_id"], latest["catalog_version"]]})
    return {
        "candidates": len(history),
        "confirmed": sum(any(r["state"] == "CONFIRMED" for r in h) for h in history.values()),
        "matched": sum(bool(h[-1]["catalog_event_id"]) for h in history.values()),
        "time_to_first_match_s": {"median": scorer.pct(delays, 0.5), "p95": scorer.pct(delays, 0.95), "n": len(delays)},
        "retractions": {"total": len(retracted), "to_another_event": sum(bool(e) for _, e in retracted),
                        "to_none": sum(not e for _, e in retracted), "candidates": len({c for c, _ in retracted})},
        "scorer_shows_another_event": hidden,
    }


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--export", required=True)
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--start", required=True)
    ap.add_argument("--end", required=True)
    ap.add_argument("--out-dir", default=os.path.join(ROOT, "docs", "results"))
    a = ap.parse_args()
    path = os.path.join(a.out_dir, f"{a.run_id}.json")
    if os.path.exists(path):
        raise SystemExit(f"{path} exists: a result is not overwritten")
    p = subprocess.run([sys.executable, "-B", os.path.join(ASSETS, "scorer", "scorer.py"), "--export", a.export,
                        "--assets", os.path.join(ASSETS, "data"), "--run-id", a.run_id, "--uc", "1,2",
                        "--start", a.start, "--end", a.end],
                       capture_output=True, text=True, env=dict(os.environ, PYTHONDONTWRITEBYTECODE="1"))
    if p.returncode:
        raise SystemExit(f"scorer failed: {p.stderr[-2000:]}")
    result = json.loads(p.stdout)
    u = result["uc1"]
    if not u["triggers"] or not result["uc2"]["candidates"]:
        raise SystemExit(f"{a.run_id}: no triggers or no candidates in {a.export}")
    result["derived"] = {"f1": 2 * u["matched"] / (u["triggers"] + u["picks"]),
                         **derived(a.export, a.run_id, scorer.ms(a.start), scorer.ms(a.end))}
    result["runs"] = []
    rows = sorted((r for r in load(a.export, "experiment_runs") if r["run_id"] == a.run_id), key=lambda r: r["start_time"])
    shown = lambda r: {k: str(r[k]) if k.endswith("_time") else r[k] for k in KEPT}
    if len(rows) == 1:  # finalized run: one row for all jobs
        result["runs"].append({"job": "uc1+uc2", **shown(rows[0])})
    else:
        for r in rows:
            job = "uc1" if ".waveform.chunks" in r["source_offsets"] else "uc2"
            result["runs"].append({"job": job, **shown(r)})
        if sorted(r["job"] for r in result["runs"]) != ["uc1", "uc2"]:
            raise SystemExit(f"{a.run_id}: expected one finalized experiment_runs row, or one row of uc1 and one of uc2")
    os.makedirs(a.out_dir, exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        json.dump(result, f, indent=1)
        f.write("\n")
    u2, d = result["uc2"], result["derived"]
    print(f"{a.run_id}: matched rate {u2['matched_rate']:.4f}, false/day {u2['false_candidates_per_day']:.1f}, "
          f"discarded {u2['discarded_share']:.4f}, retractions {d['retractions']['total']} -> {os.path.relpath(path, ROOT)}")


if __name__ == "__main__":
    main()
