"""Phase 7g: batched partition registration in Hive and the partition count check (host side, no Hive client needed for the logic).

Why: the first MSCK REPAIR of a table with hundreds of new partitions ended with a RetryException after it had registered them (5d, 7f run C). A repeat is
not the answer (it hides a real failure). Two rules instead:
  1. registration runs in batches: SET hive.msck.repair.batch.size=<n> before MSCK REPAIR (explicit ADD PARTITION batches would need the partition list
     from HDFS first; the setting is Hive's own mechanism and is stated in the report);
  2. a failed MSCK is judged by SHOW PARTITIONS: the count of the table must equal the expected count, the number of partition folders of the export (the
     same HDFS tree). Equal: registered (the error came after the work, and is recorded). Not equal: stop, never a blind retry.

  p7g_hive.py statements --table T [--batch 100] [--skip-validation]
  p7g_hive.py expected --export DIR --depth N                 number of partition folders at depth N below DIR holding at least one file
  p7g_hive.py count --tsv FILE                                number of partitions in a saved SHOW PARTITIONS result
  p7g_hive.py verdict --msck-ok 0|1 --expected N --actual N   one JSON line: action accept|stop and the note
  p7g_hive.py counts --hive FILE --subsets DIR --table T --run-ids A,B   Hive counts per run id against the rows of the export subsets
"""
from __future__ import annotations

import argparse
import json
import os
import sys

DEFAULT_BATCH = 100


def msck_statement(table: str, batch_size: int = DEFAULT_BATCH, skip_validation: bool = False) -> str:
    """One beeline statement line: the session settings, then MSCK REPAIR. Strict path validation is Hive's default; scratch tables skip it."""
    if batch_size < 1:
        raise ValueError("batch size must be at least 1")
    parts = [f"SET hive.msck.repair.batch.size={int(batch_size)}"]
    if skip_validation:
        parts.append("SET hive.msck.path.validation=skip")
    parts.append(f"MSCK REPAIR TABLE {table}")
    return "; ".join(parts)


def batches(total: int, batch_size: int = DEFAULT_BATCH) -> int:
    """Number of batches Hive needs for `total` unregistered partitions."""
    if total <= 0:
        return 0
    return -(-total // batch_size)


def expected_partitions(export_dir: str, depth: int) -> int:
    """Partition folders `depth` levels below export_dir (every level `name=value`) that hold at least one data file (.avro, .parquet)."""
    base = os.path.abspath(export_dir)
    found = set()
    for root, _dirs, names in os.walk(base):
        if not any(n.endswith((".avro", ".parquet")) for n in names):
            continue
        rel = os.path.relpath(root, base)
        parts = [] if rel == "." else rel.replace(os.sep, "/").split("/")
        if len(parts) == depth and all("=" in p for p in parts):
            found.add("/".join(parts))
    return len(found)


def count_show_partitions(lines: list[str]) -> int:
    """Partitions in the saved output of SHOW PARTITIONS (tsv2: a header line 'partition', then one line per partition; a leading 'hive> ...' line is the
    saved query)."""
    rows = [ln.strip() for ln in lines if ln.strip() and not ln.startswith("hive>")]
    if rows and rows[0] == "partition":
        rows = rows[1:]
    return len(rows)


def verdict(msck_ok: bool, expected: int, actual: int) -> dict:
    """What the harness does after MSCK REPAIR: accept when the registered count equals the expected one, else stop. No path leads to a repeat."""
    if actual == expected:
        note = ("MSCK REPAIR ended without an error" if msck_ok else
                "MSCK REPAIR raised an error after the work: the table holds exactly the expected partitions (recorded, not repeated)")
        return {"action": "accept", "ok": True, "expected": expected, "actual": actual, "msck_ok": msck_ok, "note": note}
    why = "fewer" if actual < expected else "more"
    return {"action": "stop", "ok": False, "expected": expected, "actual": actual, "msck_ok": msck_ok,
            "note": f"{actual} partitions registered, {why} than the {expected} expected (MSCK {'ended without an error' if msck_ok else 'failed'}): stop, no retry"}


def read_counts(path: str) -> dict:
    """The saved result of 'SELECT run_id, count(*) ... GROUP BY run_id' (a 'hive> ...' line, a header, then run_id TAB count)."""
    out = {}
    with open(path, encoding="ascii") as f:
        for ln in f:
            ln = ln.rstrip("\r\n")
            if not ln or ln.startswith("hive>"):
                continue
            cols = ln.split("\t")
            if len(cols) == 2 and cols[1].isdigit():
                out[cols[0]] = int(cols[1])
    return out


def compare_counts(hive: dict, exported: dict, run_ids: list[str]) -> list[dict]:
    """One row per run id: the Hive count, the export count and whether they are equal. A run id missing on either side counts as 0."""
    rows = []
    for r in run_ids:
        h, e = hive.get(r, 0), exported.get(r, 0)
        rows.append({"run_id": r, "hive": h, "export": e, "equal": h == e})
    return rows


def export_counts(subsets: str, table: str, run_ids: list[str]) -> dict:
    """Rows per run id of a table in the export subsets (scripts/p7g_subset.py: one folder <subsets>/<group>/seismic per day and for UC3, holding only
    the files of its run ids). A run id outside `run_ids` is not counted."""
    sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src", "replay"))
    from compare_uc1 import load  # noqa: E402

    out = {r: 0 for r in run_ids}
    for group in sorted(os.listdir(subsets)):
        seismic = os.path.join(subsets, group, "seismic")
        if not os.path.isdir(seismic):
            continue
        for row in load(seismic, table):
            if row.get("run_id") in out:
                out[row["run_id"]] += 1
    return out


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("statements"); s.add_argument("--table", required=True); s.add_argument("--batch", type=int, default=DEFAULT_BATCH); s.add_argument("--skip-validation", action="store_true")
    e = sub.add_parser("expected"); e.add_argument("--export", required=True); e.add_argument("--depth", type=int, required=True)
    c = sub.add_parser("count"); c.add_argument("--tsv", required=True)
    v = sub.add_parser("verdict"); v.add_argument("--msck-ok", type=int, required=True); v.add_argument("--expected", type=int, required=True); v.add_argument("--actual", type=int, required=True)
    k = sub.add_parser("counts"); k.add_argument("--hive", required=True); k.add_argument("--subsets", required=True); k.add_argument("--table", required=True); k.add_argument("--run-ids", required=True)
    a = ap.parse_args(argv[1:])
    if a.cmd == "statements":
        print(msck_statement(a.table, a.batch, a.skip_validation))
    elif a.cmd == "expected":
        print(expected_partitions(a.export, a.depth))
    elif a.cmd == "count":
        with open(a.tsv, encoding="ascii") as f:
            print(count_show_partitions(f.read().splitlines()))
    elif a.cmd == "verdict":
        r = verdict(bool(a.msck_ok), a.expected, a.actual)
        print(json.dumps(r))
        return 0 if r["ok"] else 1
    elif a.cmd == "counts":
        ids = a.run_ids.split(",")
        rows = compare_counts(read_counts(a.hive), export_counts(a.subsets, a.table, ids), ids)
        print(json.dumps(rows))
        return 0 if all(r["equal"] for r in rows) else 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
