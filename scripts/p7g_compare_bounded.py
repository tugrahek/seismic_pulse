"""Phase 7g diagnostics: are the bounded UC1 tables of two runs of the same input row-identical?

Compares, per table, the rows of two bounded runs read from two exports (one folder each, <root>/bounded/<table>/..., or <root>/side/<table>/...), as sorted
lists of canonical rows, leaving out run_id and every wall-clock column (*_wall_ms, emitted_wall_ms) and the derived *_ts columns.

  p7g_compare_bounded.py --a-export DIR --a-run RUN --b-export DIR --b-run RUN [--tables triggers_avro,station_health_avro] [--out F]

Exit code 0: every table has rows and they are equal; 1: a difference; 2: a table has no rows on either side."""
from __future__ import annotations

import argparse
import json
import os
import sys

sys.dont_write_bytecode = True
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src", "replay"))

TABLES = ("triggers_avro", "station_health_avro")      # the tables of UC1 alone (uc4_features is written by the UC2+UC4 job)


def compared(column: str) -> bool:
    return column != "run_id" and not column.endswith(("_wall_ms", "_ts"))


def canonical(rows: list, run_id: str) -> list:
    return sorted(json.dumps({k: v for k, v in r.items() if compared(k)}, sort_keys=True, default=str) for r in rows if r.get("run_id") == run_id)


def compare_rows(a_rows: list, a_run: str, b_rows: list, b_run: str) -> dict:
    a, b = canonical(a_rows, a_run), canonical(b_rows, b_run)
    only_a, only_b = len(set(a) - set(b)), len(set(b) - set(a))
    return {"a": len(a), "b": len(b), "equal": a == b, "only_a": only_a, "only_b": only_b}


def main(argv: list[str]) -> int:
    from compare_uc1 import load  # noqa: E402

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--a-export", required=True)
    ap.add_argument("--a-run", required=True)
    ap.add_argument("--b-export", help="without --b-export and --b-run only the row counts of run A are reported (no run to compare with)")
    ap.add_argument("--b-run")
    ap.add_argument("--tables", default=",".join(TABLES))
    ap.add_argument("--out")
    a = ap.parse_args(argv[1:])
    result, empty = {}, False
    for t in a.tables.split(","):
        if a.b_export is None:
            n = len(canonical(load(a.a_export, t), a.a_run))
            result[t] = {"a": n, "b": None, "equal": n > 0, "only_a": None, "only_b": None}
            empty = empty or n == 0
            continue
        r = compare_rows(load(a.a_export, t), a.a_run, load(a.b_export, t), a.b_run)
        result[t] = r
        empty = empty or r["a"] == 0 or r["b"] == 0
    result["equal"] = all(v["equal"] for v in result.values() if isinstance(v, dict))
    text = json.dumps(result, indent=1)
    if a.out:
        with open(a.out, "w", encoding="utf-8") as f:
            f.write(text + "\n")
    print(json.dumps({t: (v["a"], v["b"], v["equal"]) for t, v in result.items() if isinstance(v, dict)}))
    return 2 if empty else (0 if result["equal"] else 1)


if __name__ == "__main__":
    sys.exit(main(sys.argv))
