"""Phase 8c: the reuse proof of the 4 days of Experiment 1. The bounded chain of the current code on the topics of p7-exp1b-0706-bounded (scripts/p8c.ps1, scratch output) against that committed run:
the rows of all 9 tables (run id and wall-clock columns left out), the course reconcile tool, the memory peaks and the times of the session.

  python -B scripts/p8c_report.py --tag a --out out/p8c/a-report.json"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sys

sys.dont_write_bytecode = True
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "scripts"))
sys.path.insert(0, os.path.join(ROOT, "src", "replay"))
import p7h_report as h  # noqa: E402
import p7i_report  # noqa: E402,F401  (makes the Parquet MAP column of `features` read as a dict, as in Avro)

OUT = os.path.join(ROOT, "out", "p8c")
BASE_EXPORT = os.path.join(ROOT, "out", "export", "p7g-p7-exp1c", "seismic")
BASE_RUN = "p7-exp1b-0706-bounded"
TABLES = h.UC1_TABLES + h.UC4_TABLES + ("late_chunks", "late_triggers")
MAY_BE_EMPTY = ("uc4_unscored", "late_chunks", "late_triggers")


def compare(base_export: str, base_run: str, export: str, run: str) -> dict:
    ref = {t: h.load_table(base_export, t) for t in TABLES}
    mine = {t: h.load_table(export, t) for t in TABLES}
    res = h.tables_equal(ref, base_run, mine, run)
    res["equal"] = all(v["equal"] and (v["baseline"] > 0 or t in MAY_BE_EMPTY) for t, v in res.items())
    return res


def reconcile_pair(tag: str, export: str, run: str) -> dict:
    import p7g_subset
    import reconcile
    merged = os.path.join(OUT, f"_merged_{tag}")
    if os.path.exists(merged):
        shutil.rmtree(merged)
    p7g_subset.make_subset(BASE_EXPORT, [BASE_RUN], os.path.join(merged, "base", "seismic"))
    p7g_subset.make_subset(export, [run], os.path.join(merged, "run", "seismic"))
    rep = reconcile.reconcile(merged, BASE_RUN, run, uc4=True)
    return {"differences": rep["differences"], "equal": rep["equal"], "keys": {k: [v["live"], v["bounded"]] for k, v in rep["tables"].items()}}


def session(tag: str) -> dict:
    out = {}
    runs = os.path.join(OUT, f"{tag}-runs_runs.jsonl")
    samples_path = os.path.join(OUT, f"{tag}-runs_session_samples.jsonl")
    samples = [json.loads(x) for x in open(samples_path, encoding="utf-8")] if os.path.exists(samples_path) else []
    if os.path.exists(runs):
        r = json.loads(open(runs, encoding="utf-8").readline())
        window = [s for s in samples if r["start"] <= s["t"] <= r["end"]]
        out["run"] = {k: r[k] for k in ("run_id", "seconds", "messages", "catalog_messages") if k in r}
        out["uc1"] = h.memory_figures(window, r["uc1_container"])
        out["uc2_uc4"] = h.memory_figures(window, r["uc4_container"])
    vm_path = os.path.join(OUT, f"{tag}-runs_vm_samples.jsonl")
    if os.path.exists(vm_path):
        vm = [json.loads(x) for x in open(vm_path, encoding="utf-8")]
        out["vm"] = h.cpu_figures(vm)
        avail = [s["meminfo_kb"]["MemAvailable"] for s in vm if s.get("meminfo_kb")]
        out["vm"]["mem_available_min_mib"] = round(min(avail) / 1024) if avail else None
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--tag", default="a")
    ap.add_argument("--out", required=True)
    a = ap.parse_args(argv)
    export = os.path.join(ROOT, "out", "export", f"p8c-{a.tag}", "seismic")
    run = f"p8c-{a.tag}-0706-bounded"
    res = {"baseline_run": BASE_RUN, "run": run, "tables": compare(BASE_EXPORT, BASE_RUN, export, run), "reconcile": reconcile_pair(a.tag, export, run), "session": session(a.tag)}
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        json.dump(res, f, indent=1, default=str)
        f.write("\n")
    t = res["tables"]
    print(json.dumps({"equal": t["equal"], "rows": {k: [v["baseline"], v["run"], v["equal"]] for k, v in t.items() if k != "equal"}, "reconcile": res["reconcile"], "session": res["session"]}, indent=1, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
