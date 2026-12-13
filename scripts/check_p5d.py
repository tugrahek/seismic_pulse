"""Verdict on Phase 5d: the UC3 backtest written into /seismic by p5d.ps1 (live run p5-backtest-<tag> with the model forecast_m3_7d.v1, bounded
reference run p5d-bounded-<tag> in a scratch folder), read by Hive and scored. Runs on the host; exit code 0 only if every check passes.

  python -B scripts/check_p5d.py --tag d1 --commit <hash> --hashes-before out/p5d/hashes_before.json --out out/logs/p5d_d1_verdict.json

Reads out/logs/p5d_<tag>_* (listings, Hive results, memory samples, run summaries), out/export/p5d-<tag>-{before,after,bounded}, the metrics of
Phase 5c (docs/results/p5c-metrics-lit-p5c-fit-lit-c1.json) and the course scorer (run as a subprocess, its JSON goes to docs/results)."""
import argparse
import glob
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
from collections import Counter, defaultdict

import numpy as np

sys.dont_write_bytecode = True
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if not os.path.isdir(os.path.join(ROOT, "src")):                      # moved to scripts/
    ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for sub in ("src", os.path.join("src", "replay"), "scripts"):
    sys.path.insert(0, os.path.join(ROOT, sub))
from check_serving import cgroup, memory_report  # noqa: E402
from p5c_extrapolate import text  # noqa: E402
from check_uc2_day import listing  # noqa: E402
from seismic import uc3_metrics  # noqa: E402
import reconcile  # noqa: E402

ASSETS = os.path.join(ROOT, "course-assets-v1")
SCORER = os.path.join(ASSETS, "scorer", "scorer.py")
sys.path.insert(0, os.path.join(ASSETS, "scorer"))
import scorer  # noqa: E402

DAY = 86_400_000
SLOT = 6 * 3_600_000
START, END = 1514764800000, 1577836800000            # 2018-01-01, 2020-01-01
CELLS, SLOTS = 140, (END - START) // SLOT
MODEL = ("forecast_m3_7d", "v1")
TOL = 1e-9
HS2_LIMIT_MIB, META_LIMIT_MIB, SPARK_LIMIT_MIB, STACK_LIMIT_GIB = 1450, 950, 2048, 5.125
PATTERN = re.compile(r"^\d\d\.[05]_-1\d\d\.[05]$")


def sha(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def tree_hashes(*roots):
    out = {}
    for root in roots:
        for dirpath, _, names in os.walk(root):
            for n in names:
                p = os.path.join(dirpath, n)
                out[os.path.relpath(p, ROOT).replace("\\", "/")] = sha(p)
    return out


def hive_rows(path):
    with open(path, encoding="utf-8") as f:
        return [line.split("\t") for line in f.read().splitlines()[2:] if line]


def table_counts(export):
    """(table folder below /seismic, run_id) -> rows, for every Avro and Parquet file of an export."""
    import fastavro
    import pyarrow.parquet as pq
    counts = Counter()
    for path in glob.glob(os.path.join(export, "**", "*"), recursive=True):
        if not path.endswith((".avro", ".parquet")):
            continue
        rel = os.path.relpath(path, export).replace("\\", "/").split("/")
        table = "/".join(p for p in rel[1:-1] if "=" not in p)
        if path.endswith(".parquet"):
            runs = pq.read_table(path, columns=["run_id"]).column("run_id").to_pylist()
        else:
            with open(path, "rb") as f:
                runs = [r["run_id"] for r in fastavro.reader(f)]
        for run, n in Counter(runs).items():
            counts[(table, run)] += n
    return counts


def labels_of(rows):
    """label per (entity, event_ms) by the scorer's rule: an event of final M >= 3 with origin in (t, t + 7 d] in that cell."""
    by_cell = scorer.labels(scorer.final_catalog(os.path.join(ASSETS, "data")), None)
    y = np.zeros(len(rows), dtype=np.int64)
    by_entity = defaultdict(list)
    for i, r in enumerate(rows):
        by_entity[r["entity_id"]].append(i)
    for cell, idx in by_entity.items():
        origins = np.sort(np.array(by_cell.get(cell, []), dtype=np.int64))
        if not len(origins):
            continue
        t = np.array([rows[i]["event_ms"] for i in idx], dtype=np.int64)
        first = np.searchsorted(origins, t, side="right")
        y[idx] = ((first < len(origins)) & (origins[np.minimum(first, len(origins) - 1)] <= t + 7 * DAY)).astype(np.int64)
    return y


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--tag", required=True)
    ap.add_argument("--commit", required=True)
    ap.add_argument("--hashes-before", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--hashes-now", help="write the hashes of the read-only and unchanged files here")
    a = ap.parse_args()
    log = lambda s: os.path.join(ROOT, "out", "logs", f"p5d_{a.tag}_{s}")
    export = lambda s: os.path.join(ROOT, "out", "export", f"p5d-{a.tag}-{s}")
    results = lambda n: os.path.join(ROOT, "docs", "results", n)
    live, bounded = f"p5-backtest-{a.tag}", f"p5d-bounded-{a.tag}"
    checks = {}

    def check(name, ok, detail):
        checks[name] = {"ok": bool(ok), "detail": detail}
        print(("PASS " if ok else "FAIL ") + name, flush=True)

    # ---- input
    overlap = json.load(open(log("check_result.json"), encoding="utf-8"))
    check("input: on 2019-06-04..2020-01-15 the history producer's JSON equals the reference producer's JSON (heartbeats left out)",
          overlap["equal"] and overlap["compared"] > 0, {k: overlap[k] for k in ("history_messages", "reference_messages", "reference_heartbeats", "compared", "by_type", "objects_differ", "bytes_differ")})
    topic_events = open(log("topic_events.txt"), encoding="utf-8").read()
    full_summary = json.load(open(log("topic_summary.json"), encoding="utf-8-sig"))
    check("input: the feed topic equals the dry run of the history producer", f"p5.catalog-{a.tag}.feed equals the dry run" in topic_events,
          {"topic": full_summary["full_topic"], "messages": full_summary["full_messages"]})

    # ---- the scorer, with --run-id, on the export after the run
    after = export("after")
    proc = subprocess.run([sys.executable, "-B", SCORER, "--export", after, "--assets", os.path.join(ASSETS, "data"), "--run-id", live, "--uc", "3"],
                          capture_output=True, text=True, cwd=ROOT)
    if proc.returncode != 0:
        print(proc.stderr)
    official = json.loads(proc.stdout)
    with open(results(f"p5d-score-{live}.json"), "w", encoding="utf-8", newline="\n") as f:
        f.write(json.dumps(official, indent=1) + "\n")
    uc3 = official["uc3"]
    check("the scorer (--uc 3 --run-id) reports forecast_m3_7d/v1 for 2018 and 2019 and nothing else", sorted(uc3) == ["v1/2018", "v1/2019"] and proc.returncode == 0,
          {"keys": sorted(uc3), "n": {k: v["n"] for k, v in uc3.items()}, "pending": {k: v["pending_label"] for k, v in uc3.items()}})

    # ---- the rows as Hive and the scorer read them
    rows = [r for r in scorer.load(after, "predictions_avro", live) if True]
    mine = [r for r in rows if r["model_name"] == "forecast_m3_7d" and not r["is_warmup"]]
    keys = Counter((r["entity_id"], r["event_ms"]) for r in rows)
    slots = sorted({r["event_ms"] for r in rows})
    cells = sorted({r["entity_id"] for r in rows})
    check("rows: model_name forecast_m3_7d / v1 only, entity ids like 35.5_-118.0, 140 cells x 2,920 slots 2018-01-01..2019-12-31 18:00, one row per (cell, slot), no warm-up rows",
          len(rows) == CELLS * SLOTS == len(mine) and {(r["model_name"], r["model_version"]) for r in rows} == {MODEL}
          and all(PATTERN.match(c) for c in cells) and len(cells) == CELLS and "35.5_-118.0" in cells
          and slots[0] == START and slots[-1] == END - SLOT and len(slots) == SLOTS and max(keys.values()) == 1
          and all(0.0 < r["prediction"] < 1.0 for r in rows),
          {"rows": len(rows), "expected": CELLS * SLOTS, "cells": len(cells), "slots": len(slots), "first_slot": slots[0], "last_slot": slots[-1],
           "max_rows_per_key": max(keys.values()), "example_entity": cells[0]})

    # ---- the metrics against Phase 5c
    y = labels_of(rows)
    metrics5c = json.load(open(results("p5c-metrics-lit-p5c-fit-lit-c1.json"), encoding="utf-8"))["metrics"]
    year_of = np.array([(r["event_ms"] >= START + 365 * DAY) for r in rows])      # 2018 has 365 days
    measured = {}
    worst = {}
    for year, offline_key, mask in ((2018, "validation_2018", ~year_of), (2019, "test_2019", year_of)):
        sel = np.flatnonzero(mask)
        p = np.array([rows[i]["prediction"] for i in sel])
        b = np.array([rows[i]["baseline"] for i in sel])
        s = uc3_metrics.summary(p, y[sel], b)
        measured[year] = s
        off = metrics5c[offline_key]
        diffs = {k: abs(s[k] - off[k]) for k in ("n", "positives", "positive_rate", "brier", "brier_base_rate", "brier_skill", "log_loss", "log_loss_base_rate", "auc",
                                                  "auc_base_rate", "mean_forecast")}
        diffs["reliability_n"] = max(abs(x["n"] - z["n"]) for x, z in zip(s["reliability"], off["reliability"]))
        diffs["reliability_mean_forecast"] = max(abs(x["mean_forecast"] - z["mean_forecast"]) for x, z in zip(s["reliability"], off["reliability"]) if x["n"])
        diffs["reliability_observed"] = max(abs(x["observed"] - z["observed"]) for x, z in zip(s["reliability"], off["reliability"]) if x["n"])
        worst[year] = diffs
        sc = uc3[f"v1/{year}"]
        scored = {"scorer_brier": sc["brier"], "scorer_brier_base_rate": sc["brier_base_rate"], "scorer_brier_skill": sc["brier_skill"], "scorer_n": sc["n"]}
        gap = {"brier": abs(sc["brier"] - off["brier"]), "brier_base_rate": abs(sc["brier_base_rate"] - off["brier_base_rate"]),
               "brier_skill": abs(sc["brier_skill"] - off["brier_skill"])}
        calibration = max(abs(c["mean_forecast"] - r["mean_forecast"]) for c, r in zip(sc["calibration"], off["reliability"]) if c["n"])
        check(f"{year}: scorer Brier / base-rate Brier / skill and host log loss / AUC equal the Phase 5c offline numbers ({'test' if year == 2019 else 'validation'} year) to 1e-9",
              all(v <= TOL for v in diffs.values()) and all(v <= TOL for v in gap.values()) and sc["n"] == off["n"] and sc["pending_label"] == 0 and calibration <= TOL,
              {"scorer": scored, "host": {k: s[k] for k in ("n", "positives", "brier", "brier_base_rate", "brier_skill", "log_loss", "log_loss_base_rate", "auc", "auc_base_rate")},
               "offline_5c": {k: off[k] for k in ("n", "positives", "brier", "brier_base_rate", "brier_skill", "log_loss", "log_loss_base_rate", "auc", "auc_base_rate")},
               "max_abs_difference_host_vs_5c": max(diffs.values()), "scorer_vs_5c": gap, "scorer_calibration_vs_5c_mean_forecast": calibration})
    with open(results(f"p5d-metrics-{live}.json"), "w", encoding="utf-8", newline="\n") as f:
        f.write(json.dumps({"run_id": live, "model": "forecast_m3_7d.v1", "scorer": {k: {x: v[x] for x in ("n", "pending_label", "brier", "brier_base_rate", "brier_skill")} for k, v in uc3.items()},
                            "host": {str(k): v for k, v in measured.items()}, "max_abs_difference_to_5c": {str(k): max(v.values()) for k, v in worst.items()}}, indent=1) + "\n")

    # ---- Spark's own count against Hive's
    sink = [json.loads(l[5:]) for l in text(log("main_live_out.txt")).splitlines() if l.startswith("SINK {")]
    spark_rows = sum(s.get("predictions_avro", 0) for s in sink)
    h = hive_rows(log("hive_q_predictions_by_run.tsv"))
    hive_run = [r for r in h if r[0] == live]
    hive_count = sum(int(r[4]) for r in hive_run)
    this = hive_rows(log("hive_q_predictions_this_run.tsv"))[0]
    check("Hive reads the predictions of this run id: row count equals Spark's (the SINK lines of the live job) and the rows of the export", hive_count == spark_rows == len(rows),
          {"hive": hive_count, "spark": spark_rows, "export": len(rows), "hive_groups": [r for r in hive_run], "hive_distinct_cells": this[3],
           "entity_ids_off_pattern": this[4], "other_model_rows": this[5], "prediction_outside_(0,1)": this[6]})
    check("Hive: model_name forecast_m3_7d, entity ids of the cell pattern, probabilities in (0, 1), none warm-up",
          this[4] == "0" and this[5] == "0" and this[6] == "0" and all(r[1] == "forecast_m3_7d" and r[2] == "v1" and r[3] == "false" for r in hive_run) and this[3] == str(CELLS),
          {"first_event_ms": this[1], "last_event_ms": this[2]})
    ridge = hive_rows(log("hive_q_ridgecrest_slot.tsv"))
    check("Hive: the cell 35.5_-118.0 at 2018-01-01 and 2019-07-04 is readable with its features", len(ridge) == 2 and all(r[0] == "35.5_-118.0" for r in ridge), {"rows": ridge})

    # ---- experiment_runs
    this_run = hive_rows(log("hive_q_runs_this.tsv"))
    runs = hive_rows(log("hive_q_runs.tsv"))
    check("experiment_runs: one finalized row for this run id, recorded at the commit of the run (not dirty)", len(this_run) == 1 and a.commit in " ".join(this_run[0])
          and "dirty" not in " ".join(this_run[0]), {"row": this_run, "all_run_ids": [r[0] for r in runs]})

    # ---- isolation
    b_dir, a_dir = export("before"), export("after")
    before_counts, after_counts = table_counts(b_dir), table_counts(a_dir)
    others = {k: v for k, v in after_counts.items() if k[1] != live}
    unchanged = {k: before_counts.get(k) for k in others} == others and {k: v for k, v in before_counts.items() if k[1] != live} == others
    new_keys = sorted(k for k in after_counts if k[1] == live)
    table = [{"table": k[0], "run_id": k[1], "before": before_counts.get(k, 0), "after": after_counts.get(k, 0)} for k in sorted(set(before_counts) | set(after_counts))]
    check("run_id isolation: the row counts of all other run ids per table are unchanged and this run id is new", unchanged and not [k for k in before_counts if k[1] == live]
          and any(k[0].endswith("predictions_avro") for k in new_keys), {"table_run_rows": table, "tables_of_the_new_run": [k[0] for k in new_keys]})
    fb, db = listing(log("main_seismic_before.txt"))
    fa, da = listing(log("main_seismic_after.txt"))
    same = {p: v for p, v in fb.items() if fa.get(p) == v}
    new_files = sorted(set(fa) - set(fb))
    check("/seismic listing: every earlier file has the same size, time and checksum; every new file is of this run id; nothing removed",
          len(same) == len(fb) and all(f"part-{live}" in os.path.basename(p) for p in new_files) and db <= da,
          {"files_before": len(fb), "files_after": len(fa), "files_added": len(new_files), "dirs_added": len(da - db), "removed_files": sorted(set(fb) - set(fa)),
           "changed_files": sorted(p for p in fb if fa.get(p) != fb[p]), "added_per_table": dict(Counter("/".join(p.split("/")[2:4]) for p in new_files))})

    # ---- reconcile: the live run in /seismic against the bounded run in the scratch folder
    recon = export("recon")
    if os.path.isdir(recon):
        shutil.rmtree(recon)
    shutil.copytree(os.path.join(a_dir, "seismic", "live", "predictions_avro"), os.path.join(recon, "live", "predictions_avro"))
    shutil.copytree(os.path.join(export("bounded"), "bounded", "predictions_avro"), os.path.join(recon, "bounded", "predictions_avro"))
    report = reconcile.reconcile(recon, live, bounded, uc3=True)
    with open(results(f"reconcile-p5d-{a.tag}.json"), "w", encoding="utf-8", newline="\n") as f:
        f.write(json.dumps(report, indent=1) + "\n")
    check("reconcile (slot features and forecasts), live run in /seismic against the bounded run: 0 differences", report["equal"] and report["differences"] == 0,
          {t: [v["live"], v["bounded"]] for t, v in report["tables"].items()})

    # ---- memory
    mem = open(log("main_memory.txt"), encoding="utf-8").read().splitlines()
    peak_total = float(re.search(r"peak_total=([\d.]+) GiB", mem[0]).group(1))
    per = {m.group(1): int(m.group(2)) for m in (re.match(r"\s*(\S+)\s+peak\s+(\d+) MiB", l) for l in mem[1:]) if m}
    hs2 = memory_report(log("hive_hs2_memory.log"), log("hive_cgroup_hs2_end.txt"))
    meta = memory_report(log("hive_meta_memory.log"), log("hive_cgroup_meta_end.txt"))
    hive_mem = open(log("hive_memory.txt"), encoding="utf-8").read().splitlines()
    hive_peak = float(re.search(r"peak_total=([\d.]+) GiB", hive_mem[0]).group(1))
    mib = lambda v: round(v / 1024 ** 2)
    spark_names = [n for n in per if n.startswith("seismic-p5d-")]
    oom_main = open(log("main_oom.txt"), encoding="ascii").read().splitlines()
    oom_hive = open(log("hive_oom.txt"), encoding="ascii").read().splitlines()
    check("memory: no OOM event; Spark containers within 2 GiB; stack peak within the cluster limits; HiveServer2 usage peak <= 1,450 MiB, metastore <= 950 MiB (docker stats usage, as in 4g)",
          oom_main[0] == "oom events: 0" and oom_hive[0] == "oom events: 0" and all(per[n] <= SPARK_LIMIT_MIB for n in spark_names) and hs2["peak_usage_mib"] <= HS2_LIMIT_MIB
          and meta["peak_usage_mib"] <= META_LIMIT_MIB and hive_peak <= 6.0 and peak_total <= 6.0 and "oom_killed=false" in " ".join(oom_main + oom_hive) and "oom_killed=true" not in " ".join(oom_main + oom_hive),
          {"spark_stage_stack_peak_gib": peak_total, "spark_stage_peak_mib": per, "hive_stage_stack_peak_gib": hive_peak, "hive_stage_lines": hive_mem[1:],
           "hs2": hs2, "metastore": meta,
           "note": "the gates are the usage figure of docker stats (memory.current - inactive_file, five samples a second) as in Phase 4g; memory.current itself, with the page cache, reached the 1,536 MiB limit of HiveServer2 (memory.events max 36, no OOM)"})

    # ---- unchanged files
    before = json.load(open(a.hashes_before, encoding="utf-8"))
    now = tree_hashes(os.path.join(ROOT, "course-assets-v1"))
    for rel in ("conf/rules.v1.json", "src/jobs/uc3_forecast.py", "conf/models/forecast_m3_7d.v1.json", "conf/uc3.v1.json"):
        now[rel] = sha(os.path.join(ROOT, rel))
    if a.hashes_now:
        json.dump(now, open(a.hashes_now, "w"), indent=0)
    changed = sorted(k for k in set(before) | set(now) if before.get(k) != now.get(k))
    status = subprocess.run(["git", "-C", ROOT, "status", "--porcelain"], capture_output=True, text=True).stdout.strip()
    head = subprocess.run(["git", "-C", ROOT, "rev-parse", "--short", "HEAD"], capture_output=True, text=True).stdout.strip()
    check("unchanged: rules.v1.json, the course assets (scorer, contract, reference producer, data), uc3_forecast.py, the model file and conf/uc3.v1.json", not changed
          and now["conf/rules.v1.json"] == "83a631c1e2ae6823a228f4bf08264567c45968c11eba6e773eabe88b00586eb3",
          {"files_compared": len(now), "changed": changed, "rules_v1_sha256": now["conf/rules.v1.json"]})
    check(f"git: HEAD is {a.commit} (no commit made)", head == a.commit, {"head": head, "status_lines_now": len(status.splitlines())})

    ok = all(c["ok"] for c in checks.values())
    out = {"ok": ok, "tag": a.tag, "commit": a.commit, "live_run_id": live, "bounded_run_id": bounded, "checks": checks}
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        f.write(json.dumps(out, indent=1, default=str) + "\n")
    print("OK" if ok else "NOT OK: " + "; ".join(n for n, c in checks.items() if not c["ok"]))
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
