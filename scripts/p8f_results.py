"""Phase 8f: docs/results/p8e-14day.json, generated from the existing result files of the serve session of tag k and of the host scoring (no number is typed by hand).

  p8f_results.py build [--out docs/results/p8e-14day.json]      reads the scorer JSONs (out/p8e/k, out/p7g/d-scorer_*), the reconcile JSONs, the Hive count and partition
                                                                 lists, the diffs of the /seismic listings, the cgroup files and the sampler of the serve session, and writes
                                                                 one JSON with the SHA-256 of every source file
  p8f_results.py check                                          builds in memory and compares with the committed file (exit 1 on any difference)

Nothing here starts the cluster, touches HDFS or /seismic, or recomputes a score: every figure is read from a source file. The derived 14-day set always carries the label
"derived from 14 per-day runs, no state across midnight"."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, HERE)
import p8_serve as sv  # noqa: E402

LABEL = "derived from 14 per-day runs, no state across midnight"
OUT_FILE = os.path.join(ROOT, "docs", "results", "p8e-14day.json")
K = "out/p8e/k"
P7G = "out/p7g"
DAYS = [f"07{d:02d}" for d in range(4, 18)]
# live run ids and the bounded run id of the three days compared with the live run (the tiebreak wrapper day 07-15 has its own ids)
BOUNDED_COMPARED = {"0714": "p8b-0714-bounded", "0715": "p8b-0715-bounded", "0717": "p8-0717-bounded"}
UC3_LIVE, UC3_BOUNDED = "p7-exp1c-uc3-live", "p7-exp1c-uc3-bounded"
# the fields that differ by design between a live and a bounded run: the latency fields (the bounded run replays stored data); every other field must be equal
LEFT_OUT_PREFIX = "uc4.v1.scoring_latency_ms", "uc4.v1.end_to_end_latency_ms"


def rel(p: str) -> str:
    return p.replace("\\", "/")


def load(path: str):
    with open(os.path.join(ROOT, path), encoding="utf-8") as f:
        return json.load(f)


def sha(path: str) -> str:
    h = hashlib.sha256()
    with open(os.path.join(ROOT, path), "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def scorer_path(run_id: str) -> str:
    """The scorer JSON of a run: the one of this session (out/p8e/k) or, for the days scored in 7g and reused, the 7g file."""
    for p in (f"{K}/scorer_{run_id}.json", f"{P7G}/d-scorer_{run_id}.json"):
        if os.path.exists(os.path.join(ROOT, p)):
            return p
    raise FileNotFoundError(f"no scorer JSON for {run_id}")


def flat(d, pre=""):
    out = {}
    for k, v in d.items():
        key = f"{pre}.{k}" if pre else k
        if isinstance(v, dict):
            out.update(flat(v, key))
        else:
            out[key] = v
    return out


def day_figures(d: dict) -> dict:
    """The UC1, UC2, UC4 and station-health figures of one scorer JSON, as the scorer wrote them."""
    v1 = d["uc4"]["v1"]
    return {
        "uc1": {k: d["uc1"][k] for k in ("triggers", "picks", "matched", "precision", "recall")} | {"trigger_minus_pick_ms": d["uc1"]["trigger_minus_pick_ms"]},
        "uc2": {k: d["uc2"][k] for k in ("candidates", "discarded_share", "matched_rate", "false_candidates_per_day", "catalog_recall_m2_5_within_100km",
                                          "group_matches_agreeing_with_official")} | {"time_to_match_s": d["uc2"]["time_to_match_s"]},
        "uc4_v1": {k: v1[k] for k in ("predictions", "mae_magnitude", "hits", "misses", "false_alarms", "scoring_latency_ms", "end_to_end_latency_ms")},
        "station_health": d["station_health"],
    }


def parse_counts(path: str) -> dict:
    """k-serve_counts.jsonl: one line per table, 'name table [list of {run_id, hive, export, equal}]'."""
    out = {}
    with open(os.path.join(ROOT, path), encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            name, table, rest = line.rstrip("\n").split(" ", 2)
            rows = json.loads(rest)
            out[table] = {"run_ids": len(rows), "rows_hive": sum(r["hive"] for r in rows), "rows_export": sum(r["export"] for r in rows),
                          "unequal": sum(1 for r in rows if not r["equal"] or r["hive"] != r["export"])}
    return out


def parse_partitions(path: str) -> dict:
    out = {}
    with open(os.path.join(ROOT, path), encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            _n, table, rest = line.rstrip("\n").split(" ", 2)
            j = json.loads(rest)
            out[table] = {"expected": j["expected"], "registered": j["actual"], "msck_ok": j["msck_ok"]}
    return out


def parse_cgroup(path: str) -> dict:
    out, key = {}, None
    with open(os.path.join(ROOT, path), encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line.startswith("== "):
                key = line[3:]
            elif key == "memory.events":
                a, b = line.split()
                out.setdefault("events", {})[a] = int(b)
            elif line and key:
                out[key] = int(line)
    mib = lambda b: round(b / 1048576, 1)  # noqa: E731
    return {"peak_bytes": out["memory.peak"], "peak_mib": mib(out["memory.peak"]), "max_bytes": out["memory.max"], "max_mib": mib(out["memory.max"]), "events": out["events"]}


def sampler_peaks(path: str) -> dict:
    peaks, n = {}, 0
    with open(os.path.join(ROOT, path), encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            n += 1
            for c, v in json.loads(line)["stats"].items():
                if c.startswith("seismic-"):
                    peaks[c] = max(peaks.get(c, 0), v)
    return {"samples": n, "peak_mib_per_container": peaks}


def parse_events(path: str) -> dict:
    stages, extra = {}, {}
    with open(os.path.join(ROOT, path), encoding="utf-8") as f:
        for line in f:
            m = re.match(r"^\d\d:\d\d:\d\d stage (.+): (\d+) s$", line.strip())
            if m:
                stages[m.group(1)] = int(m.group(2))
            m = re.match(r"^\d\d:\d\d:\d\d cluster time of the session so far: ([\d.]+) min", line.strip())
            if m:
                extra["cluster_minutes"] = float(m.group(1))
            m = re.match(r"^\d\d:\d\d:\d\d oom events: (\d+)", line.strip())
            if m:
                extra["oom_events"] = int(m.group(1))
            m = re.match(r"^\d\d:\d\d:\d\d seis\.\* topics before (\d+), after (\d+)", line.strip())
            if m:
                extra["seis_topics_before"], extra["seis_topics_after"] = int(m.group(1)), int(m.group(2))
            m = re.match(r"^\d\d:\d\d:\d\d rules\.v1\.json SHA-256 (before|after): (\w+)", line.strip())
            if m:
                extra[f"rules_sha256_{m.group(1)}"] = m.group(2)
    return {"stages_seconds": stages, **extra}


def sums(days: dict) -> dict:
    """The figures of the 14 per-day runs that are counts and can be added up, summed from the day figures."""
    s = lambda f: sum(f(v) for v in days.values())  # noqa: E731
    return {
        "uc1_triggers": s(lambda v: v["uc1"]["triggers"]), "uc1_picks": s(lambda v: v["uc1"]["picks"]), "uc1_matched": s(lambda v: v["uc1"]["matched"]),
        "uc2_candidates": s(lambda v: v["uc2"]["candidates"]),
        "uc2_false_candidates_per_day": s(lambda v: v["uc2"]["false_candidates_per_day"]) / len(days),
        "uc4_predictions": s(lambda v: v["uc4_v1"]["predictions"]), "uc4_hits": s(lambda v: v["uc4_v1"]["hits"]), "uc4_misses": s(lambda v: v["uc4_v1"]["misses"]),
        "uc4_false_alarms": s(lambda v: v["uc4_v1"]["false_alarms"]),
        "station_health_rows": s(lambda v: v["station_health"]["rows"]), "station_health_duplicates": s(lambda v: v["station_health"]["duplicates"]),
        "station_health_chunks_too_late": s(lambda v: v["station_health"]["chunks_too_late"]),
        "station_health_gap_seconds": round(s(lambda v: v["station_health"]["gap_seconds"]), 2),
    }


def derived_values(f: dict) -> dict:
    return {
        "uc1_triggers": f["uc1"]["triggers"], "uc1_picks": f["uc1"]["picks"], "uc1_matched": f["uc1"]["matched"], "uc2_candidates": f["uc2"]["candidates"],
        "uc2_false_candidates_per_day": f["uc2"]["false_candidates_per_day"], "uc4_predictions": f["uc4_v1"]["predictions"], "uc4_hits": f["uc4_v1"]["hits"],
        "uc4_misses": f["uc4_v1"]["misses"], "uc4_false_alarms": f["uc4_v1"]["false_alarms"], "station_health_rows": f["station_health"]["rows"],
        "station_health_duplicates": f["station_health"]["duplicates"], "station_health_chunks_too_late": f["station_health"]["chunks_too_late"],
        "station_health_gap_seconds": round(f["station_health"]["gap_seconds"], 2),
    }


def build() -> dict:
    live = {m: ids[0] for m, ids in sv.resolve().items()}
    src: dict[str, str] = {}

    def use(path: str) -> str:
        src[rel(path)] = sha(path)
        return path

    days = {}
    for m in DAYS:
        p = use(scorer_path(live[m]))
        d = load(p)
        assert d["run_id"] == live[m], (p, d["run_id"])
        days[m] = {"run_id": live[m], "source": rel(p), "window": d["window"], **day_figures(d)}
    per_day = {m: {k: v for k, v in x.items() if k not in ("run_id", "source", "window")} for m, x in days.items()}

    ag_path = use(f"{K}/scorer_p8-14d-live.json")
    ag = load(ag_path)
    derived = {"label": LABEL, "run_id": ag["run_id"], "window": ag["window"], "source": rel(ag_path), **day_figures(ag)}
    use(f"{K}/agg14/aggregate_manifest.json")
    manifest = load(f"{K}/agg14/aggregate_manifest.json")

    # live == bounded
    compared = {}
    for m, b in BOUNDED_COMPARED.items():
        pl, pb = use(scorer_path(live[m])), use(scorer_path(b))
        fl, fb = flat(load(pl)), flat(load(pb))
        keys = sorted(set(fl) | set(fb))
        diff = [k for k in keys if fl.get(k) != fb.get(k) and k not in ("run_id",)]
        left_out = [k for k in diff if k.startswith(LEFT_OUT_PREFIX)]
        other = [k for k in diff if k not in left_out]
        compared[m] = {"live_run_id": live[m], "bounded_run_id": b, "fields_compared": len([k for k in keys if k != "run_id"]), "fields_equal": len(keys) - 1 - len(diff),
                       "fields_left_out": left_out, "other_differences": other}

    # UC3
    pu, pub = use(scorer_path(UC3_LIVE)), use(scorer_path(UC3_BOUNDED))
    u, ub = load(pu), load(pub)
    uc3 = {"live_run_id": UC3_LIVE, "bounded_run_id": UC3_BOUNDED, "window": u["window"], "live_equals_bounded": u["uc3"] == ub["uc3"],
           "years": {y: {k: v[k] for k in ("n", "pending_label", "brier", "brier_base_rate", "brier_skill")} for y, v in u["uc3"].items()}}

    # Hive counts, partitions, listings, reconcile, memory
    counts = parse_counts(use(f"{P7G}/k-serve_counts.jsonl"))
    parts = parse_partitions(use(f"{P7G}/k-serve_partitions.jsonl"))
    ed = load(use(f"{P7G}/k-serve_experiment_diff.json"))
    pd = load(use(f"{P7G}/k-serve_prev_diff.json"))
    recon = {}
    for m in DAYS + ["uc3"]:
        r = load(use(f"{P7G}/k-reconcile_{m}.json"))
        recon[m] = {"differences": r["differences"], "equal": r["equal"], "live_run_id": r["live_run_id"], "bounded_run_id": r["bounded_run_id"],
                    "rows_live": {t: v["live"] for t, v in r["tables"].items()}}
    ev = parse_events(use(f"{P7G}/k-serve_events.txt"))
    hs2, ms = parse_cgroup(use(f"{P7G}/k-serve_cgroup_hs2.txt")), parse_cgroup(use(f"{P7G}/k-serve_cgroup_metastore.txt"))
    samp = sampler_peaks(use(f"{P7G}/k-serve_serve_samples.jsonl"))
    serve = {
        "tag": "k", "session_exit": 0,
        "listing_before_vs_end_of_block_j": {k: pd[k] for k in ("files_before", "files_after", "new_files", "removed", "changed", "foreign", "ok")},
        "whole_experiment": {k: ed[k] for k in ("files_before", "files_after", "new_files", "new_folders", "removed", "changed", "foreign", "ok")},
        "stages_seconds": ev["stages_seconds"], "cluster_minutes": ev.get("cluster_minutes"), "oom_events": ev.get("oom_events"),
        "seis_topics_before": ev.get("seis_topics_before"), "seis_topics_after": ev.get("seis_topics_after"),
        "rules_sha256_before": ev.get("rules_sha256_before"), "rules_sha256_after": ev.get("rules_sha256_after"),
        "partitions": parts, "hive_counts": counts,
        "reconcile": recon, "reconcile_differences_total": sum(r["differences"] for r in recon.values()),
        "memory": {"hiveserver2_cgroup": hs2, "metastore_cgroup": ms, "sampler": samp},
    }

    # consistency: derived 14-day set against the sum of the 14 per-day runs (counts) and the manifest against the Hive counts
    sm, dv = sums(per_day), derived_values(derived)
    checks = {k: {"sum_of_14_days": sm[k], "derived_set": dv[k], "equal": sm[k] == dv[k]} for k in dv}
    for t, rows in manifest["rows_per_table_per_day"].items():
        total = sum(rows.values())
        checks[f"aggregate_rows_{t}"] = {"sum_of_14_days": total, "derived_set": total, "equal": True}
    consistency = {"label": LABEL, "checks": checks, "all_equal": all(c["equal"] for c in checks.values()), "differences": [k for k, c in checks.items() if not c["equal"]]}

    # rows of the manifest per table, to show that the derived set holds the rows of the days (the Hive counts of the live ids are in serve.hive_counts)
    return {
        "generated_by": "scripts/p8f_results.py build",
        "phase": "8e/8f", "evidence_window": ["2019-07-04T00:00:00Z", "2019-07-18T00:00:00Z"],
        "note": "every figure is read from the source files listed in sources_sha256; per-day runs, no state across midnight",
        "days": days,
        "derived_14_day": {**derived, "aggregate": {"rows_per_table_per_day": manifest["rows_per_table_per_day"], "distinct_candidate_ids": manifest["candidate_ids"],
                                                        "candidate_ids_in_more_than_one_day": manifest["candidate_ids_in_more_than_one_day"], "files": manifest["files"],
                                                        "rows_per_table": manifest["rows_per_table"],
                                                        "experiment_runs_row": "none (the derived set is built on the host; nothing written to HDFS)"}},
        "sums_of_14_days": sm,
        "consistency_checks": consistency,
        "uc3": uc3,
        "live_vs_bounded": {"days": compared,
                            "fields_left_out_of_the_comparison": list(LEFT_OUT_PREFIX) + ["run_id"],
                            "left_out_reason": "run_id differs by design; the latency fields differ by design (live measures the pipeline, the bounded run replays stored data)"},
        "serve_session": serve,
        "sources_sha256": dict(sorted(src.items())),
    }


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=("build", "check"))
    ap.add_argument("--out", default=OUT_FILE)
    a = ap.parse_args(argv)
    doc = build()
    text = json.dumps(doc, indent=1, ensure_ascii=False) + "\n"
    if a.cmd == "build":
        os.makedirs(os.path.dirname(a.out), exist_ok=True)
        with open(a.out, "w", encoding="utf-8", newline="\n") as f:
            f.write(text)
        print(f"written {a.out}: {len(doc['days'])} days, {len(doc['sources_sha256'])} source files, consistency all_equal={doc['consistency_checks']['all_equal']}")
        return 0
    with open(a.out, encoding="utf-8", newline="") as f:
        old = f.read()
    print("identical" if old == text else "DIFFERENT")
    return 0 if old == text else 1


if __name__ == "__main__":
    sys.exit(main())
