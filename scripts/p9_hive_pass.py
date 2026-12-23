"""Phase 9d, Step B: the Hive pass of the evidence pack as a committed result. Host only, reads the local outputs of scripts/report-hive.ps1.

  python -B scripts/p9_hive_pass.py --full out/report/<stamp>_result.json --fix <stamp>_result.json [--fix ...]
        writes docs/results/p9-hive-pass.json: per query the time, the check against the committed results, the screen size, the HiveServer2
        memory (docker stats before the query); the raw cgroup of HiveServer2 after the full pass and after each repeated query (memory.peak
        and the count of memory.events max; the counters are cumulative since the start of HiveServer2, so a difference belongs to what ran
        between two readings); the full rows of exp3-v1-v2, exp3-schema and exp4-duplicates (the comparisons of Experiments 3 and 4)."""
import argparse
import hashlib
import json
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "scripts"))
import report_hive_lib as rl  # noqa: E402

OUT = os.path.join(ROOT, "docs", "results", "p9-hive-pass.json")
SHOWN = ("exp3-v1-v2", "exp3-schema", "exp4-duplicates", "exp2-cells", "uc3-n30d", "ml-registry")


def load(path):
    with open(path, encoding="utf-8-sig") as f:
        return json.load(f)


def sha256(path):
    with open(path, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


def cgroup(text: str) -> dict:
    peak = re.search(r"memory\.peak (\d+)", text or "")
    ev = {k: int(v) for k, v in re.findall(r"\b(low|high|max|oom|oom_kill|oom_group_kill) (\d+)", text or "")}
    return {"memory_peak_bytes": int(peak.group(1)) if peak else None,
            "memory_peak_mib": round(int(peak.group(1)) / 1048576, 1) if peak else None, "events": ev}


def rows_of(path):
    with open(path, encoding="utf-8-sig", errors="replace") as f:
        return rl.parse_output(f.read().splitlines())


def build(full_path, fix_paths):
    full = load(full_path)
    fixes = [load(p) for p in fix_paths]
    final = {q["id"]: (q, os.path.dirname(full_path)) for q in full["queries"]}
    for fx, p in zip(fixes, fix_paths):
        for q in fx["queries"]:
            final[q["id"]] = (q, os.path.dirname(p))
    per_query = []
    for q in full["queries"]:
        per_query.append({"id": q["id"], "seconds": q["seconds"], "exit": q["exit"], "equal_to_committed": q["equal_to_committed"], "rows": q["rows"],
                          "problems": q["problems"], "screen": q["screen"], "hs2_mib_before_docker_stats": q["hs2_mib_before"]})
    repeats = [{"id": q["id"], "seconds": q["seconds"], "exit": q["exit"], "equal_to_committed": q["equal_to_committed"], "rows": q["rows"],
                "screen": q["screen"], "hs2_mib_before_docker_stats": q["hs2_mib_before"], "cgroup_after": cgroup(fx["hiveserver2_cgroup"])}
               for fx in fixes for q in fx["queries"]]
    shown = {}
    for sid in SHOWN:
        q, d = final[sid]
        path = os.path.join(ROOT, q["output"]) if not os.path.isabs(q["output"]) else q["output"]
        shown[sid] = {"output": q["output"].replace("\\", "/"), "rows": rows_of(path), "equal_to_committed": q["equal_to_committed"]}
    ok_final = all(final[i][0]["equal_to_committed"] and final[i][0]["exit"] == 0 for i in final)
    return {
        "what": "the Hive pass of the evidence pack (database report, 16 screenshot queries), run once in full, three queries repeated after SQL fixes",
        "generated_by": "scripts/p9_hive_pass.py", "harness": "scripts/report-hive.ps1",
        "full_pass": {"stamp": full["stamp"], "start_seconds": full.get("start_seconds"), "ddl": full["ddl"], "registry": full.get("registry"),
                      "queries": per_query, "hs2_peak_mib_docker_stats_before_steps": full["hs2_peak_mib"],
                      "cgroup_after": cgroup(full["hiveserver2_cgroup"]), "ok": full["ok"]},
        "repeated_after_fixes": repeats,
        "fix_rounds": [{"round": 1, "queries": ["exp2-cells", "exp3-schema"],
                        "why": "exp2-cells: the cell without candidates showed NULL from the LEFT JOIN (coalesce to 0); exp3-schema: the alias rows is a "
                               "reserved word in Hive 4 and the query failed (alias quoted as `rows`)"},
                       {"round": 2, "queries": ["uc3-n30d"],
                        "why": "the placeholder names three cells; the cell without events had no row (the three cells are listed and the empty one shows 0)"}],
        "final_all_equal_to_committed": ok_final, "final_queries": len(final),
        "cgroup_note": "memory.peak and memory.events are cumulative since HiveServer2 started (demo-start of the pass); they cannot be read per query in "
                       "the full pass. Between the end of the full pass and the end of the exp2-cells repeat, two diagnostic queries also ran (a test of the "
                       "predictions_v2 query and of the alias rows).",
        "shown_rows": shown,
        "sources_sha256": {os.path.relpath(p, ROOT).replace(os.sep, "/"): sha256(p) for p in [full_path] + list(fix_paths)},
    }


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--full", required=True)
    ap.add_argument("--fix", action="append", default=[])
    a = ap.parse_args(argv)
    r = build(a.full, a.fix)
    with open(OUT, "w", encoding="utf-8", newline="\n") as f:
        json.dump(r, f, indent=1)
        f.write("\n")
    print(json.dumps({"final_all_equal_to_committed": r["final_all_equal_to_committed"], "final_queries": r["final_queries"],
                      "cgroup_after_full": r["full_pass"]["cgroup_after"], "repeats": [(x["id"], x["cgroup_after"]["events"].get("max")) for x in r["repeated_after_fixes"]]}))
    return 0 if r["final_all_equal_to_committed"] else 1


if __name__ == "__main__":
    sys.exit(main())
