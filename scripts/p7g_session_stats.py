"""Phase 7g: the figures of one UC1 stage of a session, from its container samples and the stdout of the UC1 job (host).

  p7g_session_stats.py --samples out/p7g/<log>_<label>_samples.jsonl --uc1-out out/p7g/<log>_<label>_out.txt

One JSON line: uc1_peak_mib (docker stats), uc2_uc4_peak_mib, stack_peak_mib (the seismic-* containers together: services and jobs, without the reference
producers, which have other names, and without the monitors), anon_max_mib (JVM heap and native memory of the UC1 container, memory.stat), blockmgr_max_mib
(the largest size of /tmp/spark-local/blockmgr-*, Spark's block and shuffle files, which live in the container's tmpfs), batches, gc_pauses, gc_mixed (G1 pauses of the mixed phase: 'Prepare Mixed' and 'Mixed', the count the 7g diagnostic used, 334 / 334 / 22) and gc_per_batch. Why: in 7g the bounded UC1 behind a live run in one session reached 1,907 MiB because these files were not cleaned (22
mixed collections against 334 in the runs that stayed at 1,758 MiB)."""
from __future__ import annotations

import argparse
import json
import re
import sys

GC = re.compile(r"^\[\d+\.\d+s\] GC\(\d+\) Pause (?P<kind>.*?) \d+M->\d+M\(\d+M\) [\d.]+ms")


def sample_figures(lines) -> dict:
    uc1 = uc4 = stack = anon = block = 0.0
    n = 0
    for line in lines:
        if not line.strip():
            continue
        d = json.loads(line)
        n += 1
        stats = d.get("stats", {})
        uc1 = max([uc1] + [v for k, v in stats.items() if "uc1" in k])
        uc4 = max([uc4] + [v for k, v in stats.items() if "uc4" in k])
        stack = max(stack, sum(v for k, v in stats.items() if k.startswith("seismic-")))
        detail = d.get("detail") or {}
        anon = max(anon, detail.get("stat", {}).get("anon", 0) / 1048576)
        for path, kb in (detail.get("tmp_kb") or {}).items():
            if path.startswith("/tmp/spark-local/blockmgr-") and path.count("/") == 3:
                block = max(block, kb / 1024)
    return {"samples": n, "uc1_peak_mib": round(uc1, 1), "uc2_uc4_peak_mib": round(uc4, 1), "stack_peak_mib": round(stack), "anon_max_mib": round(anon),
            "blockmgr_max_mib": round(block)}


def job_figures(lines) -> dict:
    pauses = mixed = batches = 0
    for line in lines:
        m = GC.match(line)
        if m:
            pauses += 1
            mixed += "Mixed" in m["kind"]        # 'Young (Prepare Mixed)' and 'Young (Mixed)'
        elif line.startswith("BATCH {"):
            batches += 1
    return {"batches": batches, "gc_pauses": pauses, "gc_mixed": mixed, "gc_per_batch": round(pauses / batches, 1) if batches else None}


def periodic_gc_count(lines) -> int:
    """The periodic garbage collections of the cleaner (spark.cleaner.periodicGC.interval): the pauses named 'Pause Full (System.gc())'."""
    return sum(1 for line in lines if GC.match(line) and "System.gc()" in line)


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--samples", required=True)
    ap.add_argument("--uc1-out", required=True)
    a = ap.parse_args(argv[1:])
    with open(a.samples, encoding="utf-8") as f:
        out = sample_figures(f)
    with open(a.uc1_out, encoding="utf-8", errors="replace") as f:
        lines = f.read().splitlines()
    out.update(job_figures(lines))
    out["gc_periodic"] = periodic_gc_count(lines)
    print(json.dumps(out))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
