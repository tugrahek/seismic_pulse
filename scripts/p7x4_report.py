"""Phase 7i, Experiment 4 (ROADMAP: fault tolerance): the per-case table, the figures and the result file from the logs of scripts/p7x4.ps1 and the exports of its outputs
(nothing is rerun, nothing is written to /seismic).

  python -B scripts/p7x4_report.py --sessions a,b,c --out docs/results/p7x4-fault-tolerance.json --figures docs/figures/p7x4

Per case (out/p7x4/<tag>-cells_runs.jsonl): where the interruption fell (the job's own TRIGGER_ACTIVE and SINK lines, the checkpoint listing taken right after the kill), the proof that
it hit the intended stage, the recovery times, the rows of every table against the uninterrupted run of Experiment 2 (j0, L 1 s, run p7i-a-j0l1r1; run id and wall-clock columns left
out), the reconciliation of the course tool against the same run, the repeated messages on the trigger topic (counted apart: at-least-once by design), the chunk lag of UC1 and the
memory peaks."""
from __future__ import annotations

import argparse
import glob
import json
import os
import re
import shutil
import statistics
import sys

sys.dont_write_bytecode = True
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "scripts"))
sys.path.insert(0, os.path.join(ROOT, "src", "replay"))
import p7h_report as h  # noqa: E402
import p7i_report as i7  # noqa: E402  (also makes p7h_report read a MAP column as a dict in Avro and in Parquet)

OUT = os.path.join(ROOT, "out", "p7x4")
EXPORT = os.path.join(ROOT, "out", "export")
REF_EXPORT = os.path.join(EXPORT, "p7i-a", "seismic")
REF_RUN = "p7i-a-j0l1r1"
REF_UC1_LOG = os.path.join(ROOT, "out", "p7i", "a-cells_j0l1r1_uc1_out.txt")
REF_UC4_LOG = os.path.join(ROOT, "out", "p7i", "a-cells_j0l1r1_uc4_out.txt")
REF_TOPIC = os.path.join(ROOT, "out", "p7i", "a-j0l1r1_triggers.jsonl")
ORIGIN_MS = i7.align_ms("2019-07-06T03:19:53Z")
BURST_LO, BURST_HI = ORIGIN_MS - 10_000, ORIGIN_MS + 67_000      # trigger/candidate event times of the M7.1 burst (the first triggers come before the origin time of the catalog)
ARRIVAL_WINDOW_S = {"uc1": (0.0, 3.4), "uc4": (2.5, 8.0)}      # seconds after the burst start at which the burst reaches the input of the job (UC2+UC4 reads the trigger topic: about 2.5 s later)
BURST_WALL_S = 3.35                                             # the burst (events 03:19:53-03:21:00) arrives in 3.35 s of wall time at speed 20
ALL_TABLES = h.UC1_TABLES + h.UC4_TABLES + ("late_chunks", "late_triggers")
MAY_BE_EMPTY = ("uc4_unscored", "late_chunks", "late_triggers")
EVENT_COLUMN = {"triggers_avro": "trigger_event_ms", "candidates_avro": "first_trigger_event_ms", "candidate_transitions_avro": "state_event_ms", "predictions_avro": "event_ms",
                "uc4_features": "first_trigger_event_ms", "uc4_unscored": "first_trigger_event_ms"}
CASE_ORDER = ["uc1kill9", "uc1kill9r2", "uc4kill9", "uc4kill9r2", "uc1grace", "uc4grace", "uc1killfile", "uc4killfile", "uc1killcommit"]
DEVIATIONS = [
    "session a (tag a) was aborted by the operator after its first case: the kill moment was read from the job's redirect file, which PowerShell delivers in large delayed blocks; not evidence",
    "session b: the kill of uc1kill9 and uc4kill9 could not be placed (a saturated job prints no TRIGGER_ACTIVE start lines; the anchor then also reads the BATCH records); both ran uninterrupted and are kept as two uninterrupted controls; uc1grace of session b is valid",
    "session b: the events file lost lines while a reader held it open (tail -F); the complete log is the console file, copied over the events file",
    "uc1killcommit of session d missed its stage (the kill came after the commit of the previous batch); rerun once in session e with the fixed trigger 'last table file in place'",
    "uc1kill9r2 (repeat) killed a batch that started in the burst but whose files hold no trigger of the burst window: stage not proven; not rerun (the 2-hour cluster limit)",
    "the 2-hour cluster limit: total cluster time of the step about 110 minutes, of which about 35 minutes went to the harness defects above",
    "no Hive query was run in this step: the row comparison is on the HDFS export (as the recovery checks of Phases 1b, 3d and 6b) and the course reconcile tool",
]
GUARANTEE = ("exactly-once in the tables (source offsets and the sink's commit log in the checkpoint, a replayed batch is idempotent: the same file name is rewritten or kept after a compare), "
             "at-least-once on the trigger topic (UC1 publishes a batch to the topic before the batch is committed, so a kill between the two repeats that batch's messages after the restart; "
             "UC2+UC4 absorbs the repeats)")


# ---------------------------------------------------------------------------------------------------------------------- pure helpers
def epoch_ms(ts: str) -> int:
    return int(round(h.epoch(ts) * 1000))


def batch_end_ms(b: dict) -> int:
    """End of a micro-batch: its start (progress timestamp) plus the trigger execution time."""
    return epoch_ms(b["ts"]) + int(b["ms"])


def p95_rows(batches: list):
    rows = [b["rows"] for b in batches if b["rows"] > 0]
    return h.percentile(rows, 0.95)


def recovery_from_batches(seg2: list, restart_ms: int, interruption_ms: int, reference_p95_rows: float) -> dict:
    """The first output and the catch-up of the restarted segment from its BATCH records. The backlog batch is the largest one of the segment; the job is caught up at the end of the first
    batch from it on whose input is at or below the p95 batch size of the uninterrupted run (a batch of 3 s of replay data)."""
    rows = [b for b in seg2 if b["rows"] > 0]
    if not rows:
        return {"batches": 0}
    first = rows[0]
    big = max(range(len(rows)), key=lambda i: rows[i]["rows"])
    caught = next((b for b in rows[big:] if b["rows"] <= reference_p95_rows), None)
    out = {"batches": len(rows), "first_batch": first["batch"], "first_batch_rows": first["rows"], "backlog_batch": rows[big]["batch"], "backlog_rows": rows[big]["rows"],
           "reference_p95_rows": reference_p95_rows, "first_output_s_after_interruption": round((batch_end_ms(first) - interruption_ms) / 1000, 1),
           "first_output_s_after_restart": round((batch_end_ms(first) - restart_ms) / 1000, 1)}
    if caught:
        out.update(caught_up_batch=caught["batch"], caught_up_s_after_restart=round((batch_end_ms(caught) - restart_ms) / 1000, 1),
                   caught_up_s_after_interruption=round((batch_end_ms(caught) - interruption_ms) / 1000, 1))
    else:
        out.update(caught_up_batch=None, caught_up_s_after_restart=None, caught_up_s_after_interruption=None)
    return out


def topic_keys(path: str) -> dict:
    """Occurrences of every message of the trigger topic that stands for a result (a trigger or its features), by (type, seed id, kind, trigger time)."""
    counts: dict = {}
    for m in i7.read_triggers(path):
        if m.get("type") in ("trigger", "trigger_features"):
            k = (m["type"], m.get("seed_id"), m.get("kind"), m.get("trigger_event_ms"))
            counts[k] = counts.get(k, 0) + 1
    return counts


def topic_figures(path: str, reference: dict) -> dict:
    mine = topic_keys(path)
    return {"result_messages": sum(mine.values()), "distinct": len(mine), "repeated_messages": sum(n - 1 for n in mine.values() if n > 1),
            "keys_repeated": sum(1 for n in mine.values() if n > 1), "missing_against_uninterrupted": len(set(reference) - set(mine)), "extra_against_uninterrupted": len(set(mine) - set(reference)),
            "reference_result_messages": sum(reference.values())}


def batch_files(export: str, run: str, batch: int) -> dict:
    """Table -> path of the file of one micro-batch of a run (part-<run>-b<batch>.avro) in the export."""
    found = {}
    for path in glob.glob(os.path.join(export, "**", f"part-{run}-b{batch:06d}.*"), recursive=True):
        table = next((seg for seg in path.replace("\\", "/").split("/") if seg in ALL_TABLES), None)
        if table:
            found[table] = path
    return found


def rows_of_file(path: str) -> list:
    import fastavro

    with open(path, "rb") as f:
        return i7.normalized(list(fastavro.reader(f)))


def burst_rows_of_batch(export: str, run: str, batch: int) -> dict:
    """Rows of the files of one batch whose event time lies in the burst window, per table."""
    out = {}
    for table, path in batch_files(export, run, batch).items():
        rows = rows_of_file(path)
        col = EVENT_COLUMN.get(table)
        out[table] = {"rows": len(rows), "in_burst": sum(1 for r in rows if col and BURST_LO <= r.get(col, -1) <= BURST_HI) if col else None}
    return out


def listing_batches(path: str, run: str) -> dict:
    """Table -> batch numbers of the files that the listing after the kill shows for the run."""
    out: dict = {}
    if not os.path.exists(path):
        return out
    with open(path, encoding="ascii", errors="replace") as f:
        for line in f:
            m = re.search(rf"/({'|'.join(ALL_TABLES)})/.*part-{re.escape(run)}-b(\d+)\.", line)
            if m:
                out.setdefault(m.group(1), []).append(int(m.group(2)))
    return {t: sorted(v) for t, v in out.items()}


def stage_verdict(case: dict, ev: dict, burst: dict, listed: dict, seg2_text: str, topic: dict) -> dict:
    """Did the interruption hit the stage it was meant for? Every reading is from a log, a listing or an exported file."""
    mode, target = ev["mode"], ev["target"]
    n = (ev.get("last_batch_seg1") if ev.get("last_batch_seg1") is not None else -1) + 1
    in_burst = sum((v["in_burst"] or 0) for v in burst.values())
    checks = {"killed_batch": n, "burst_rows_in_the_files_of_that_batch": in_burst}
    if not ev.get("kill_placed"):
        return {"hit": False, "why": "the interruption was not placed", **checks}
    if mode == "grace":
        # the request is what the case sets; the job stops between two batches, later (the stop file is polled), so the burst batches are normally committed before the stop
        lo, hi = ARRIVAL_WINDOW_S[target]
        offset = (ev["stop_request_ms"] - ev["burst_wall_ms"]) / 1000
        checks["stop_request_s_after_the_burst_start"] = round(offset, 2)
        checks["arrival_window_of_the_burst_at_this_job_s"] = [lo, hi]
        checks["stop_request_inside_the_burst_arrival_window"] = lo <= offset <= hi
        checks["clean_exit_and_nothing_open"] = ev["seg1_exit"] == 0 and ev.get("open") == 0
        checks["stop_took_effect_s_after_the_burst_start"] = round((ev["exit_ms"] - ev["burst_wall_ms"]) / 1000, 1)
        ok = checks["clean_exit_and_nothing_open"] and checks["stop_request_inside_the_burst_arrival_window"]
        return {"hit": bool(ok), **checks}
    checks["last_record_of_segment_1_is_a_start_without_an_end"] = bool(ev.get("in_flight"))     # informational: a saturated job prints no start line
    checks["planned_not_committed_after_the_kill"] = ev.get("open", 0) >= 1                      # the proof that a batch was executing: planned in offsets/, not in commits/
    ok = checks["planned_not_committed_after_the_kill"] and in_burst > 0
    if mode == "killfile":
        table = "triggers_avro" if target == "uc1" else "predictions_avro"
        checks["file_of_the_killed_batch_in_place_before_the_restart"] = n in listed.get(table, [])
        if target == "uc1":
            checks["next_table_file_missing_before_the_restart"] = n not in listed.get("station_health_avro", [])
            ok = ok and checks["file_of_the_killed_batch_in_place_before_the_restart"] and checks["next_table_file_missing_before_the_restart"]
        else:
            checks["segment_2_took_the_replay_check_path"] = bool(re.search(r"SINK kept existing .*/predictions_avro/", seg2_text))
            ok = ok and checks["file_of_the_killed_batch_in_place_before_the_restart"] and checks["segment_2_took_the_replay_check_path"]
    if mode == "killcommit":
        checks["files_of_the_killed_batch_in_place_before_the_restart"] = sorted(t for t, v in listed.items() if n in v)
        checks["trigger_topic_messages_repeated"] = topic["repeated_messages"]
        ok = ok and bool(checks["files_of_the_killed_batch_in_place_before_the_restart"]) and topic["repeated_messages"] > 0
    return {"hit": bool(ok), **checks}


def equality(export: str, run: str) -> dict:
    ref = {t: h.load_table(REF_EXPORT, t) for t in ALL_TABLES}
    mine = {t: h.load_table(export, t) for t in ALL_TABLES}
    res = h.tables_equal(ref, REF_RUN, mine, run)
    res["equal"] = all(v["equal"] and (v["baseline"] > 0 or t in MAY_BE_EMPTY) for t, v in res.items())
    res["rows_against_reference"] = {t: [res[t]["baseline"], res[t]["run"]] for t in ALL_TABLES}
    return res


def reconcile_against_reference(session_export: str, run: str, tag: str) -> dict:
    """The course reconciliation tool (UC1+UC2+UC4 sides) with the uninterrupted run as the first run and the interrupted run as the second; the files of both go into one folder."""
    import reconcile

    merged = os.path.join(OUT, f"_merged_{tag}")
    if not os.path.exists(merged):
        shutil.copytree(REF_EXPORT, os.path.join(merged, "ref", "seismic"))
        shutil.copytree(session_export, os.path.join(merged, "ses", "seismic"))
    rep = reconcile.reconcile(merged, REF_RUN, run, uc4=True)
    return {"differences": rep["differences"], "equal": rep["equal"], "keys": {k: [v["live"], v["bounded"]] for k, v in rep["tables"].items()}}


# ---------------------------------------------------------------------------------------------------------------------- one run
def run_row(tag: str, r: dict, ref_topic: dict, ref_p95: dict) -> dict:
    base = os.path.join(OUT, f"{tag}-cells")
    name = r["run"]
    export = os.path.join(EXPORT, r["export_dir"], "seismic")
    row = dict(r, session=tag)
    for k in ("run", "what"):
        row.pop(k, None)
    row["name"] = name
    samples, vm = h.read_jsonl(base + "_session_samples.jsonl"), h.read_jsonl(base + "_vm_samples.jsonl")
    w = h.window(samples, r["start"], r["end"])
    row.update(h.cpu_figures(h.window(vm, r["start"], r["end"])))
    m1, m4 = h.memory_figures(w, r["uc1_container"]), h.memory_figures(w, r["uc4_container"])
    row.update(uc1_peak_mib=m1["container_peak_mib"], uc2_uc4_peak_mib=m4["container_peak_mib"], stack_peak_mib=m1["stack_peak_mib"])
    log_path = os.path.join(ROOT, "out", "replay", r["wave_log"])
    with open(log_path, encoding="utf-8") as f:
        wave = json.loads(f.readline())
    trig_path = os.path.join(OUT, f"{tag}-{name}_triggers.jsonl")
    trig = i7.read_triggers(trig_path)
    vals = i7.lag_values(trig, wave["wall_zero_ms"], i7.align_ms(wave["align_at"]), float(wave["speed"]))
    ready = [m["ready_wall_ms"] for m in trig if m.get("type") == "trigger_features" and m.get("status") == "ok" and m.get("ready_wall_ms") is not None]
    row["uc1_lag_s"] = i7.lag_figures(vals, ready)
    row["lag_series"] = [[round((t - r["wall_zero_ms"]) / 1000, 2), round(v, 3)] for t, v in zip(ready, vals)]
    row["topic"] = topic_figures(trig_path, ref_topic)
    row["equality"] = equality(export, r["run_id"])
    row["reconcile"] = reconcile_against_reference(os.path.join(EXPORT, r["export_dir"], "seismic"), r["run_id"], tag)
    target = r["target"]
    seg1 = os.path.join(OUT, f"{tag}-cells_{name}_{target}_out.txt")
    seg2 = os.path.join(OUT, f"{tag}-cells_{name}_{target}_seg2_out.txt")
    row["segments"] = {"segment_1_batches": len(h.batches_of(seg1)), "segment_2_batches": len(h.batches_of(seg2))}
    placed = bool(r.get("kill_placed"))
    if placed:
        t_int = r.get("kill_ms") or r.get("stop_request_ms")
        n = r["last_batch_seg1"] + 1
        burst = burst_rows_of_batch(export, r["run_id"], n)
        if r["mode"] == "grace":
            for extra in (n - 1,):
                for t, v in burst_rows_of_batch(export, r["run_id"], extra).items():
                    cur = burst.setdefault(t, {"rows": 0, "in_burst": 0})
                    cur["rows"] += v["rows"]
                    cur["in_burst"] = (cur["in_burst"] or 0) + (v["in_burst"] or 0)
        listed = listing_batches(os.path.join(OUT, f"{tag}-cells_{name}_tables_after_stop.txt"), r["run_id"])
        seg2_text = open(seg2, encoding="utf-8", errors="replace").read() if os.path.exists(seg2) else ""
        row["interruption_ms"] = t_int
        row["files_listed_after_the_kill"] = {t: v[-3:] for t, v in listed.items()}
        row["burst_rows_of_the_killed_batch"] = burst
        row["stage"] = stage_verdict(r, r, burst, listed, seg2_text, row["topic"])
        row["recovery"] = recovery_from_batches(h.batches_of(seg2), r["restart_ms"], t_int, ref_p95[target])
        row["recovery"]["harness_first_output_s_after_interruption"] = round((r["first_output_ms"] - t_int) / 1000, 1)
        row["recovery"]["restart_s_after_interruption"] = round((r["restart_ms"] - t_int) / 1000, 1)
        row["recovery"]["segment_2_streaming_s_after_restart"] = round((r["streaming_ms"] - r["restart_ms"]) / 1000, 1)
        row["recovery"]["segment_1_exit"] = r["seg1_exit"]
    else:
        row["stage"] = {"hit": False, "why": "the interruption was not placed"}
    row["case_ok"] = bool(row["equality"]["equal"] and row["reconcile"]["equal"] and row["stage"]["hit"])
    return row


def session_meta(tag: str) -> dict:
    meta = i7.session_meta(tag)
    path = os.path.join(OUT, f"{tag}-cells_events.txt")
    if os.path.exists(path):
        meta["done"] = os.path.exists(os.path.join(OUT, f"{tag}-cells_done.txt"))
    return meta


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--sessions", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--figures")
    a = ap.parse_args(argv)
    i7.OUT = OUT       # session_meta of p7i reads <tag>-cells_events.txt below its OUT
    ref_topic = topic_keys(REF_TOPIC)
    ref_p95 = {"uc1": p95_rows(h.batches_of(REF_UC1_LOG)), "uc4": p95_rows(h.batches_of(REF_UC4_LOG))}
    result: dict = {"experiment": "fault tolerance (ROADMAP Experiment 4; step 7i)", "reference_run": REF_RUN, "guarantee": GUARANTEE, "reference_p95_batch_rows": ref_p95, "sessions": {}, "runs": []}
    for tag in a.sessions.split(","):
        result["sessions"][tag] = session_meta(tag)
        for r in h.read_jsonl(os.path.join(OUT, f"{tag}-cells_runs.jsonl")):
            result["runs"].append(run_row(tag, r, ref_topic, ref_p95))
    result["reference_rows"] = {t: sum(1 for r in h.load_table(REF_EXPORT, t) if r.get("run_id") == REF_RUN) for t in ALL_TABLES}
    names = [r["name"] for r in result["runs"]]
    for r in result["runs"]:        # a case that ran twice (a missed kill rerun, a repeat) keeps both rows: the label carries the session
        r["label"] = r["name"] if names.count(r["name"]) == 1 else f"{r['name']} ({r['session']})"
    result["cases_ok"] = {r["label"]: r["case_ok"] for r in result["runs"]}
    os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True)
    if a.figures:
        result["figure_files"] = [os.path.relpath(p, ROOT).replace("\\", "/") for p in figures(result, a.figures)]
    for r in result["runs"]:
        r.pop("lag_series", None)         # drawn in the figure; not kept in the result file
    result["deviations"] = DEVIATIONS
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        json.dump(result, f, indent=1, default=str)
        f.write("\n")
    print(json.dumps({"runs": len(result["runs"]), "ok": result["cases_ok"], "figures": result.get("figure_files")}))
    return 0


# ---------------------------------------------------------------------------------------------------------------------- figures
def figures(result: dict, out_dir: str) -> list:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    os.makedirs(out_dir, exist_ok=True)
    runs = sorted((r for r in result["runs"] if r.get("kill_placed")), key=lambda r: CASE_ORDER.index(r["name"]) if r["name"] in CASE_ORDER else 99)
    col = {"uc1": "#1f5fa8", "uc4": "#c4561a"}
    made = []
    # 1 recovery times
    fig, axs = plt.subplots(1, 2, figsize=(12, 4.6), sharey=True)
    ys = list(range(len(runs)))
    labels = [r["label"] for r in runs]
    axs[0].barh(ys, [r["recovery"]["first_output_s_after_interruption"] for r in runs], color=[col[r["target"]] for r in runs])
    axs[0].set_title("Interruption to first new output (s)", fontsize=10)
    axs[1].barh(ys, [r["recovery"]["caught_up_s_after_restart"] or 0 for r in runs], color=[col[r["target"]] for r in runs])
    axs[1].set_title("Restart to caught up (s)", fontsize=10)
    for ax in axs:
        ax.set_yticks(ys)
        ax.set_yticklabels(labels, fontsize=8)
        ax.invert_yaxis()
    for i, r in enumerate(runs):
        axs[0].text(r["recovery"]["first_output_s_after_interruption"], i, f" {r['recovery']['first_output_s_after_interruption']}", va="center", fontsize=8)
        v = r["recovery"]["caught_up_s_after_restart"]
        axs[1].text(v or 0, i, f" {v if v is not None else 'none'}", va="center", fontsize=8)
    fig.suptitle("Recovery after the interruption in the M7.1 burst (blue UC1, orange UC2+UC4; speed 20)", fontsize=10)
    fig.tight_layout()
    p = os.path.join(out_dir, "recovery_times.png")
    fig.savefig(p, dpi=130)
    plt.close(fig)
    made.append(p)
    # 2 the UC1 chunk lag around the interruption (the lag of the uninterrupted run in grey)
    uc1 = [r for r in runs if r["target"] == "uc1"]
    if uc1:
        fig, axs = plt.subplots(1, len(uc1), figsize=(3.6 * len(uc1), 3.8), sharey=True, squeeze=False)
        for ax, r in zip(axs[0], uc1):
            ser = r["lag_series"]
            burst_s = (r["burst_wall_ms"] - r["wall_zero_ms"]) / 1000
            ax.scatter([s[0] - burst_s for s in ser], [s[1] for s in ser], s=3, color=col["uc1"])
            ax.axvline((r["interruption_ms"] - r["burst_wall_ms"]) / 1000, color="#c4561a", lw=1)
            ax.set_xlim(-20, 40)
            ax.set_title(r["label"], fontsize=9)
            ax.set_xlabel("ready time, s after the burst start", fontsize=8)
        axs[0][0].set_ylabel("UC1 lag (s)")
        fig.suptitle("UC1 chunk lag around the interruption (orange line)", fontsize=10)
        fig.tight_layout()
        p = os.path.join(out_dir, "uc1_lag_around_the_interruption.png")
        fig.savefig(p, dpi=130)
        plt.close(fig)
        made.append(p)
    # 3 rows against the uninterrupted run and repeated trigger-topic messages
    fig, axs = plt.subplots(1, 2, figsize=(12, 4))
    allr = sorted(result["runs"], key=lambda r: CASE_ORDER.index(r["name"]) if r["name"] in CASE_ORDER else 99)
    diff = [sum(v["only_baseline"] + v["only_run"] for t, v in r["equality"].items() if t in ALL_TABLES) for r in allr]
    axs[0].bar(range(len(allr)), diff, color="#2a8a4a")
    axs[0].set_title("Rows differing from the uninterrupted run (9 tables)", fontsize=10)
    axs[0].set_ylim(0, max(1, max(diff) * 1.2))
    for i, d in enumerate(diff):
        axs[0].text(i, d, str(d), ha="center", va="bottom", fontsize=8)
    axs[1].bar(range(len(allr)), [r["topic"]["repeated_messages"] for r in allr], color="#777777")
    axs[1].set_title("Repeated messages on the trigger topic (at-least-once)", fontsize=10)
    for i, r in enumerate(allr):
        axs[1].text(i, r["topic"]["repeated_messages"], str(r["topic"]["repeated_messages"]), ha="center", va="bottom", fontsize=8)
    for ax in axs:
        ax.set_xticks(range(len(allr)))
        ax.set_xticklabels([r["label"] for r in allr], rotation=40, ha="right", fontsize=8)
    fig.tight_layout()
    p = os.path.join(out_dir, "rows_and_repeats.png")
    fig.savefig(p, dpi=130)
    plt.close(fig)
    made.append(p)
    return made


if __name__ == "__main__":
    sys.exit(main())
