"""Phase 7i: late-data sensitivity (jitter 0 and 5 s of the waveform producer against UC1's allowed lateness L of 1 s and 5 s), the figures and the result file from the logs of
scripts/p7i.ps1 and the exports of its outputs (nothing is rerun, nothing is written to /seismic).

  python -B scripts/p7i_report.py --sessions a,b --out docs/results/p7i-late-data.json --figures docs/figures/p7i

Per cell (out/p7i/<tag>-cells_runs.jsonl): chunks and late chunks (the late_chunks side table and the station health rows), triggers, candidates, predictions, the course scorer
(UC1 precision and recall, UC2 catalog recall, UC4 MAE; run here on the export of the session, once per cell and jitter), the UC1 lag (seconds from the nominal end of the chunk
that completes a feature window, at the replay speed, to the ready time of UC1; the jitter of at most 5 s of event time is at most 0.25 s of wall time at speed 20 and is part of
the lag), the peaks of the UC1 and UC2+UC4 containers and of the stack, the host CPU, and the baseline equality (jitter 0, L 1 s against the 7h rows of the same slice: UC1
tables against the live run avro1r1, the UC2+UC4 tables against the chain run parquet1r1-uc4; run id and wall-clock columns left out)."""
from __future__ import annotations

import argparse
import json
import math
import os
import statistics
import subprocess
import sys
from datetime import datetime, timezone

sys.dont_write_bytecode = True
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "scripts"))
sys.path.insert(0, os.path.join(ROOT, "src", "replay"))
import p7h_report as h  # noqa: E402

OUT = os.path.join(ROOT, "out", "p7i")
EXPORT = os.path.join(ROOT, "out", "export")
CHUNK_MS = 2000       # the chunk length of the replay (p7d_report.CHUNK_MS)
WINDOW_MS = 2000      # the feature window of UC1 (p7d_report.WINDOW_MS)
CELL_ORDER = ["j0l1", "j0l5", "j5l1", "j5l5"]
UC4_TABLES = h.UC4_TABLES


def normalized(rows: list) -> list:
    """A map column ('features') is a dict in Avro and a list of (key, value) pairs in Parquet; the rows are compared as dicts (as reconcile.py does)."""
    out = []
    for r in rows:
        if isinstance(r.get("features"), list):
            r = dict(r, features=dict(r["features"]))
        out.append(r)
    return out


_plain_load = h.load_table
h.load_table = lambda export, table: normalized(_plain_load(export, table))      # the comparisons of p7h_report read through the normalisation


def lag_values(triggers: list, wall_zero_ms: int, align_ms: int, speed: float) -> list:
    """Seconds from the nominal send time of the chunk that completes a feature window (the nominal end of the chunk at the replay speed, no jitter) to the ready time of UC1."""
    values = []
    for m in triggers:
        if m.get("type") == "trigger_features" and m.get("status") == "ok" and m.get("ready_wall_ms") is not None:
            window_end = m["trigger_event_ms"] + WINDOW_MS
            chunk_end = -(-window_end // CHUNK_MS) * CHUNK_MS
            send_wall = wall_zero_ms + (chunk_end - align_ms) / speed
            values.append((m["ready_wall_ms"] - send_wall) / 1000)
    return values


def lag_figures(values: list, ready_ms: list) -> dict:
    if not values:
        return {"n": 0}
    third = lambda lo, hi: [v for v, t in zip(values, ready_ms) if lo <= t < hi]
    t0, t1 = min(ready_ms), max(ready_ms) + 1
    cut = [t0 + (t1 - t0) * i / 3 for i in range(4)]
    thirds = [third(cut[i], cut[i + 1]) for i in range(3)]
    return {"n": len(values), "median": round(statistics.median(values), 3), "p95": round(h.percentile(values, 0.95), 3), "max": round(max(values), 3),
            "median_by_third_of_the_run": [round(statistics.median(x), 3) if x else None for x in thirds]}


def iso_ms(text: str) -> int:
    return int(datetime.strptime(text, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc).timestamp() * 1000)


def align_ms(text: str) -> int:
    """'2019-07-06T02:45:00.000Z' or '2019-07-06T02:45:00Z' as epoch milliseconds."""
    return iso_ms(text if "." in text else text.replace("Z", ".000Z"))


def read_triggers(path: str) -> list:
    out = []
    with open(path, encoding="utf-8", errors="replace") as f:
        for line in f:
            if line.strip():
                out.append(json.loads(line))
    return out


def table_figures(export: str, run_id: str) -> dict:
    """Counts of one run from the export of the session."""
    from compare_uc1 import load

    mine = lambda t: [r for r in normalized(load(export, t)) if r.get("run_id") == run_id]
    health, trig, cand, trans, pred = mine("station_health_avro"), mine("triggers_avro"), mine("candidates_avro"), mine("candidate_transitions_avro"), mine("predictions_avro")
    late = mine("late_chunks")
    chunks = sum(r["chunks"] for r in health)
    too_late = sum(r["chunks_too_late"] for r in health)
    return {"chunks_counted_by_station_health": chunks, "chunks_too_late": too_late, "chunks_offered": chunks + too_late,
            "late_share": round(too_late / (chunks + too_late), 6) if chunks + too_late else None, "late_share_of_accepted": round(too_late / chunks, 6) if chunks else None,
            "late_chunks_rows": len(late), "duplicates": sum(r.get("duplicates", 0) for r in health), "gap_seconds": round(sum(r.get("gap_seconds", 0) for r in health), 1),
            "triggers_rows": len(trig), "triggers_on": sum(1 for r in trig if r.get("kind") == "TRIGGER_ON"), "triggers_off": sum(1 for r in trig if r.get("kind") == "TRIGGER_OFF"),
            "station_health_rows": len(health), "mean_delay_ms_mean": round(statistics.mean(r["mean_delay_ms"] for r in health), 1) if health else None, "candidate_rows": len(cand), "candidates_distinct": len({r["candidate_id"] for r in cand}), "transition_rows": len(trans),
            "predictions": len([r for r in pred if r.get("model_name") == "eew_magnitude"])}


def scorer_of(export: str, run_id: str, start: str, end: str, out_path: str) -> dict:
    if not os.path.exists(out_path):
        py = os.path.join(ROOT, ".venv", "Scripts", "python.exe")
        r = subprocess.run([py, "-B", os.path.join(ROOT, "course-assets-v1", "scorer", "scorer.py"), "--export", export, "--assets", os.path.join(ROOT, "course-assets-v1", "data"),
                            "--run-id", run_id, "--uc", "1,2,4", "--start", start, "--end", end], capture_output=True, text=True)
        if r.returncode != 0:
            return {"error": r.stderr[-300:]}
        with open(out_path, "w", encoding="utf-8", newline="\n") as f:
            f.write(r.stdout)
    with open(out_path, encoding="utf-8") as f:
        d = json.load(f)
    v1 = (d.get("uc4") or {}).get("v1") or {}          # no candidate, no UC4 prediction: the scorer then has no v1 block
    uc2 = d.get("uc2") or {}
    return {"uc1_triggers": d["uc1"]["triggers"], "uc1_picks": d["uc1"]["picks"], "uc1_matched": d["uc1"]["matched"], "uc1_precision": round(d["uc1"]["precision"], 4) if d["uc1"].get("precision") is not None else None,
            "uc1_recall": round(d["uc1"]["recall"], 4) if d["uc1"].get("recall") is not None else None, "uc1_trigger_minus_pick_ms": d["uc1"].get("trigger_minus_pick_ms"),
            "scorer_chunks_too_late": d["station_health"]["chunks_too_late"], "uc2_candidates": uc2.get("candidates"),
            "uc2_catalog_recall_m2_5_within_100km": uc2.get("catalog_recall_m2_5_within_100km"), "uc2_group_agreement": uc2.get("group_matches_agreeing_with_official"),
            "uc4_predictions": v1.get("predictions"), "uc4_mae": v1.get("mae_magnitude"), "uc4_hits_misses_false_alarms": [v1.get("hits"), v1.get("misses"), v1.get("false_alarms")] if v1 else None}


def baseline_equality(export: str, run_id: str) -> dict:
    """Jitter 0, L 1 s against the rows of the same slice of 7h (UC1 live run avro1r1, UC2+UC4 chain run parquet1r1-uc4)."""
    mine_run = {"run_id": run_id, "export_dir": os.path.basename(os.path.dirname(export))}
    uc1 = h.uc1_equality(mine_run, {"run_id": "p7h-a-avro1r1", "export_dir": "p7h-a"})
    uc4 = h.uc1_equality({"run_id": run_id, "export_dir": mine_run["export_dir"]}, {"run_id": "p7h-a-parquet1r1-uc4", "export_dir": "p7h-a"}, UC4_TABLES)
    return {"uc1_tables_against_p7h_avro1r1": uc1, "uc2_uc4_tables_against_p7h_parquet1r1_uc4": uc4, "equal": bool(uc1["equal"] and uc4["equal"])}


def diff_against_baseline(export: str, run_id: str, base_export: str, base_run: str, slice_end_ms: int) -> dict:
    """Rows of a cell against the baseline cell of the same session set: counts per table and, for the UC1 triggers and the UC4 predictions, how many seconds before the end of the
    slice the rows that only the baseline has lie (a row held back by L at the end of the stream is within L of the end)."""
    from compare_uc1 import load

    tables = h.UC1_TABLES + UC4_TABLES
    a = {t: normalized(load(base_export, t)) for t in tables}
    b = {t: normalized(load(export, t)) for t in tables}
    res = h.tables_equal(a, base_run, b, run_id)
    tail = {}
    for t, key in (("triggers_avro", "trigger_event_ms"), ("predictions_avro", "event_ms")):
        mine = set(h.canonical(b[t], run_id))
        missing = [r for r in a[t] if r.get("run_id") == base_run and json.dumps({k: v for k, v in r.items() if h_compared(k)}, sort_keys=True, default=str) not in mine]
        if missing:
            secs = sorted((slice_end_ms - r[key]) / 1000 for r in missing)
            tail[t] = {"rows_only_in_baseline": len(missing), "seconds_before_the_end_of_the_slice": {"min": round(secs[0], 1), "max": round(secs[-1], 1)}}
    res["equal"] = all(v["equal"] for v in res.values())
    res["only_in_baseline_by_position"] = tail
    return res


def h_compared(column: str) -> bool:
    return column != "run_id" and not column.endswith(("_wall_ms", "_ts"))


def rows_equal_between(export_a: str, run_a: str, export_b: str, run_b: str) -> dict:
    from compare_uc1 import load

    a = {t: normalized(load(export_a, t)) for t in h.UC1_TABLES + UC4_TABLES}
    b = {t: normalized(load(export_b, t)) for t in h.UC1_TABLES + UC4_TABLES}
    res = h.tables_equal(a, run_a, b, run_b)
    res["equal"] = all(v["equal"] for v in res.values())
    return res


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--sessions", required=True, help="tags in order")
    ap.add_argument("--out", required=True)
    ap.add_argument("--figures")
    ap.add_argument("--no-scorer", action="store_true")
    ap.add_argument("--no-equality", action="store_true")
    a = ap.parse_args(argv)
    result: dict = {"experiment": "late-data sensitivity (ROADMAP Experiment 2; run as step 7i)", "sessions": {}, "cells": {}}
    runs = []
    for tag in a.sessions.split(","):
        result["sessions"][tag] = session_meta(tag)
        base = os.path.join(OUT, f"{tag}-cells")
        samples = h.read_jsonl(base + "_session_samples.jsonl")
        vm = h.read_jsonl(base + "_vm_samples.jsonl")
        for r in h.read_jsonl(base + "_runs.jsonl"):
            w = h.window(samples, r["start"], r["end"])
            row = dict(r, session=tag, export_path=os.path.join(EXPORT, r["export_dir"], "seismic"), **h.cpu_figures(h.window(vm, r["start"], r["end"])))
            m1, m4 = h.memory_figures(w, r["uc1_container"]), h.memory_figures(w, r["uc4_container"])
            row.update(uc1_peak_mib=m1["container_peak_mib"], uc2_uc4_peak_mib=m4["container_peak_mib"], stack_peak_mib=m1["stack_peak_mib"])
            with open(os.path.join(ROOT, "out", "replay", r["wave_log"]), encoding="utf-8") as f:
                log = json.loads(f.readline())
            trig = read_triggers(os.path.join(OUT, f"{tag}-{r['run']}_triggers.jsonl"))
            vals = lag_values(trig, log["wall_zero_ms"], align_ms(log["align_at"]), float(log["speed"]))
            ready = [m["ready_wall_ms"] for m in trig if m.get("type") == "trigger_features" and m.get("status") == "ok" and m.get("ready_wall_ms") is not None]
            row["uc1_lag_s"] = lag_figures(vals, ready)
            row["uc1_batches"] = len(h.batches_of(os.path.join(OUT, f"{tag}-cells_{r['run']}_uc1_out.txt")))
            runs.append(row)
    result["runs"] = runs
    for row in runs:
        row.update(table_figures(row["export_path"], row["run_id"]))
        if row["rep"] == 1 and not a.no_scorer:
            start, end = "2019-07-06T02:45:00Z", "2019-07-06T03:45:00Z"
            row["scorer"] = scorer_of(row["export_path"], row["run_id"], start, end, os.path.join(OUT, f"{row['session']}-scorer_{row['run_id']}.json"))
    base = next((r for r in runs if r["cell"] == "j0l1" and r["rep"] == 1), None)
    if base and not a.no_equality:
        result["baseline_equality"] = baseline_equality(base["export_path"], base["run_id"])
        for r in runs:
            if r["rep"] > 1:
                first = next((x for x in runs if x["cell"] == r["cell"] and x["rep"] == 1), None)
                if first:
                    result.setdefault("repeat_equality", {})[r["run"]] = rows_equal_between(first["export_path"], first["run_id"], r["export_path"], r["run_id"])
    if base:
        end_ms = align_ms("2019-07-06T03:45:00Z")
        result["cells_against_baseline"] = {r["cell"]: diff_against_baseline(r["export_path"], r["run_id"], base["export_path"], base["run_id"], end_ms)
                                            for r in runs if r["rep"] == 1 and r["cell"] != "j0l1"}
    for r in runs:
        r.pop("export_path", None)
    os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True)
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        json.dump(result, f, indent=1, default=str)
        f.write("\n")
    if a.figures:
        result["figure_files"] = [os.path.relpath(p, ROOT).replace("\\", "/") for p in figures(result, a.figures)]
        with open(a.out, "w", encoding="utf-8", newline="\n") as f:
            json.dump(result, f, indent=1, default=str)
            f.write("\n")
    print(json.dumps({"runs": len(runs), "baseline_equal": (result.get("baseline_equality") or {}).get("equal"), "figures": result.get("figure_files")}))
    return 0


def session_meta(tag: str) -> dict:
    import re

    path = os.path.join(OUT, f"{tag}-cells_events.txt")
    if not os.path.exists(path):
        return {"missing": True}
    with open(path, encoding="ascii", errors="replace") as f:
        lines = f.read().splitlines()
    text = "\n".join(lines)
    pick = lambda pat: next((x[9:] for x in lines if re.search(pat, x)), None)
    cpu = [x for x in lines if "host CPU" in x]
    return {"first_line": pick("keep-awake"), "powercfg_ac": pick("powercfg AC"), "tree": pick(r"\btree:"), "foreign_containers": pick("foreign containers"),
            "rules_hash_before_and_after": text.count("83a631c1e2ae6823a228f4bf08264567c45968c11eba6e773eabe88b00586eb3") == 2, "seismic_listing_identical": "/seismic listing identical: True" in text,
            "no_service_restart": "no service restart" in text, "oom_events_zero": "oom events: 0" in text, "cluster_time_line": pick("cluster time of the session"),
            "done": os.path.exists(os.path.join(OUT, f"{tag}-cells_done.txt")), "aborted": next((x[9:] for x in lines if "STOPPED" in x), None), "host_cpu_first": cpu[0][9:] if cpu else None,
            "host_cpu_lines": len(cpu), "streaming_lines": [x[9:] for x in lines if "is streaming" in x]}


# ---------------------------------------------------------------------------------------------------------------------- figures
def figures(result: dict, out_dir: str) -> list:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    os.makedirs(out_dir, exist_ok=True)
    first = {r["cell"]: r for r in result["runs"] if r["rep"] == 1}
    cells = [c for c in CELL_ORDER if c in first]
    label = lambda c: f"jitter {c[1]} s, L {c[3]} s"
    col = {"j0l1": "#777777", "j0l5": "#1f5fa8", "j5l1": "#c4561a", "j5l5": "#2a8a4a"}
    made = []
    # 1 late chunks and what they do to the counts
    fig, axs = plt.subplots(1, 3, figsize=(12, 4))
    axs[0].bar(range(len(cells)), [100 * first[c]["late_share"] for c in cells], color=[col[c] for c in cells])
    axs[0].set_ylabel("late chunks (% of all chunks)")
    axs[0].set_title("Chunks dropped as too late", fontsize=10)
    axs[1].bar(range(len(cells)), [first[c]["triggers_on"] for c in cells], color=[col[c] for c in cells])
    axs[1].set_ylabel("TRIGGER_ON rows")
    axs[1].set_title("UC1 triggers", fontsize=10)
    axs[2].bar(range(len(cells)), [first[c]["candidates_distinct"] for c in cells], color=[col[c] for c in cells])
    axs[2].set_ylabel("distinct candidates")
    axs[2].set_title("UC2 candidates", fontsize=10)
    for ax in axs:
        ax.set_xticks(range(len(cells)))
        ax.set_xticklabels([label(c).replace(", ", "\n") for c in cells], fontsize=8)
    fig.tight_layout()
    p = os.path.join(out_dir, "late_chunks_and_counts.png")
    fig.savefig(p, dpi=130)
    plt.close(fig)
    made.append(p)
    # 2 scorer (a cell without candidates has no UC2 recall and no UC4 MAE: drawn as zero and marked "none")
    if all("scorer" in first[c] and "error" not in first[c]["scorer"] for c in cells):
        fig, axs = plt.subplots(1, 3, figsize=(12, 4))
        w = 0.38
        z = lambda x: 0.0 if x is None else x
        axs[0].bar([i - w / 2 for i in range(len(cells))], [z(first[c]["scorer"]["uc1_precision"]) for c in cells], w, label="UC1 precision", color="#1f5fa8")
        axs[0].bar([i + w / 2 for i in range(len(cells))], [z(first[c]["scorer"]["uc1_recall"]) for c in cells], w, label="UC1 recall", color="#c4561a")
        axs[0].legend(frameon=False, fontsize=8)
        axs[1].bar(range(len(cells)), [z(first[c]["scorer"]["uc2_catalog_recall_m2_5_within_100km"]) for c in cells], color=[col[c] for c in cells])
        axs[1].set_title("UC2 catalog recall (M2.5, 100 km)", fontsize=10)
        axs[2].bar(range(len(cells)), [z(first[c]["scorer"]["uc4_mae"]) for c in cells], color=[col[c] for c in cells])
        axs[2].set_title("UC4 magnitude MAE", fontsize=10)
        axs[0].set_title("UC1 against the picks", fontsize=10)
        for ax, key in ((axs[1], "uc2_catalog_recall_m2_5_within_100km"), (axs[2], "uc4_mae")):
            for i, c in enumerate(cells):
                if first[c]["scorer"][key] is None:
                    ax.text(i, 0.0, "none", ha="center", va="bottom", fontsize=8)
        for ax in axs:
            ax.set_xticks(range(len(cells)))
            ax.set_xticklabels([label(c).replace(", ", "\n") for c in cells], fontsize=8)
        fig.tight_layout()
        p = os.path.join(out_dir, "scorer_by_cell.png")
        fig.savefig(p, dpi=130)
        plt.close(fig)
        made.append(p)
    # 3 lag and memory
    fig, axs = plt.subplots(1, 2, figsize=(11, 4))
    for i, c in enumerate(cells):
        reps = [r for r in result["runs"] if r["cell"] == c]
        axs[0].scatter([i - 0.1] * len(reps), [r["uc1_lag_s"]["median"] for r in reps], color=col[c], marker="o")
        axs[0].scatter([i + 0.1] * len(reps), [r["uc1_lag_s"]["p95"] for r in reps], color=col[c], marker="^")
        axs[1].scatter([i] * len(reps), [r["uc1_peak_mib"] for r in reps], color=col[c])
    axs[0].set_xticks(range(len(cells)))
    axs[0].set_xticklabels([label(c).replace(", ", "\n") for c in cells], fontsize=8)
    axs[0].set_ylabel("UC1 lag (s): circle median, triangle p95")
    axs[0].set_title("Chunk end to UC1 ready, speed 20", fontsize=10)
    axs[1].axhline(1800, color="#777777", ls="--", lw=1)
    axs[1].text(0, 1805, "gate 1,800 MiB", fontsize=8, color="#777777")
    axs[1].set_xticks(range(len(cells)))
    axs[1].set_xticklabels([label(c).replace(", ", "\n") for c in cells], fontsize=8)
    axs[1].set_ylabel("UC1 container peak (MiB)")
    axs[1].set_title("UC1 memory", fontsize=10)
    fig.tight_layout()
    p = os.path.join(out_dir, "lag_and_memory_by_cell.png")
    fig.savefig(p, dpi=130)
    plt.close(fig)
    made.append(p)
    return made


if __name__ == "__main__":
    sys.exit(main())
