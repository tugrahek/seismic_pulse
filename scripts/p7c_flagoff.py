"""Phase 7c: the flag-off proof. The same bounded UC1 replay on the code of 279b7ec (base) and on the instrumented code with every switch
off (flagoff) must give the same output. Raw files cannot be equal between two runs (run id, wall-clock columns, Avro/Parquet metadata), so
the rows are compared: every column except the run id and the wall-clock ones, sorted, written as canonical JSON; the SHA-256 of the two
canonical texts must be equal.

  python -B scripts/p7c_flagoff.py --base out/export/p7c-base-b --base-topic out/p7c/base_triggers.jsonl \
      --off out/export/p7c-flagoff-a --off-topic out/p7c/flagoff_triggers.jsonl --out out/p7c/flagoff_compare.json"""
import argparse
import glob
import hashlib
import json
import os
import sys

sys.dont_write_bytecode = True
TABLES = ("triggers_avro", "station_health_avro", "late_chunks")
# the run id and everything that records the wall clock of the run that wrote the row
IGNORED = ("run_id", "emitted_wall_ms", "emitted_wall_ts", "third_chunk_arrival_wall_ms", "ready_wall_ms")


def canonical(rows: list) -> str:
    """One line per row: the columns that are compared, keys sorted, lines sorted (so the file and batch layout does not matter)."""
    lines = sorted(json.dumps({k: v for k, v in r.items() if k not in IGNORED}, sort_keys=True, default=str, separators=(",", ":")) for r in rows)
    return "\n".join(lines)


def table_rows(export: str, table: str) -> list:
    import pyarrow.parquet as pq

    rows = []
    for path in sorted(glob.glob(os.path.join(export, "**", "bounded", table, "**", "*.parquet"), recursive=True)):
        rows += pq.ParquetFile(path).read().to_pylist()
    return rows


def topic_rows(path: str) -> list:
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


def digest(rows: list) -> dict:
    return {"rows": len(rows), "sha256": hashlib.sha256(canonical(rows).encode("utf-8")).hexdigest()}


def compare(base: str, base_topic: str, off: str, off_topic: str) -> dict:
    out = {"ignored_columns": list(IGNORED), "parts": {}}
    for table in TABLES:
        out["parts"][table] = {"base": digest(table_rows(base, table)), "flag_off": digest(table_rows(off, table))}
    base_messages, off_messages = topic_rows(base_topic), topic_rows(off_topic)
    for kind in ("trigger", "trigger_features", "progress"):
        out["parts"][f"topic_{kind}"] = {"base": digest([m for m in base_messages if m["type"] == kind]),
                                         "flag_off": digest([m for m in off_messages if m["type"] == kind])}
    for p in out["parts"].values():
        p["equal"] = p["base"] == p["flag_off"]
    out["equal"] = all(p["equal"] for p in out["parts"].values()) and out["parts"]["triggers_avro"]["base"]["rows"] > 0
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    for name in ("base", "base-topic", "off", "off-topic", "out"):
        ap.add_argument(f"--{name}", required=True)
    a = ap.parse_args()
    result = compare(a.base, a.base_topic, a.off, a.off_topic)
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        json.dump(result, f, indent=1)
        f.write("\n")
    print(json.dumps(result, indent=1))
    sys.exit(0 if result["equal"] else 1)


if __name__ == "__main__":
    main()
