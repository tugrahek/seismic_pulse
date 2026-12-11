"""Checks the TIMESTAMP twins of a bounded run and that the Avro tables of a live run are as the contract has them.
Runs on the host, on an export; reads only.

  check_timestamps.py --export out/export/<name> --bounded RUN [--live RUN] [--out report.json]

Bounded Parquet (triggers_avro, station_health_avro, candidates_avro, late_chunks): the columns of the contract come first,
unchanged, then the twins of seismic.timecols (the _ms column with _ts); every _ms column is int64, every twin a
timestamp in microseconds, UTC, never null, and equal to its _ms column in every row. Live Avro: the writer schema of
every file is exactly the contract's schema (no twin). Exit code 0 if nothing is wrong."""
import argparse
import glob
import json
import os
import re
import sys
from datetime import datetime, timedelta, timezone

sys.dont_write_bytecode = True  # the course package is read-only
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "src"))
from seismic import timecols  # noqa: E402

CONTRACT_AVRO = os.path.join(ROOT, "course-assets-v1", "contract", "avro")
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def files_of(export: str, table: str, run: str, kind: str, extension: str) -> list:
    pattern = re.compile(rf"part-{re.escape(run)}-b\d{{6}}\.{extension}$")
    found = glob.glob(os.path.join(export, "**", kind, table, "**", f"part-{run}-b*.{extension}"), recursive=True)
    return sorted(p for p in found if pattern.search(os.path.basename(p)))


def contract_fields(table: str):
    path = os.path.join(CONTRACT_AVRO, f"{table}.avsc")
    if not os.path.exists(path):
        return None
    with open(path, encoding="utf-8") as f:
        return json.load(f)["fields"]


def parquet_table(export: str, table: str, run: str) -> dict:
    import pyarrow as pa
    import pyarrow.parquet as pq
    problems, rows, files = [], 0, files_of(export, table, run, "bounded", "parquet")
    fields = contract_fields(table)
    wanted_twins = list(timecols.twins(table))
    for path in files:
        parquet = pq.ParquetFile(path)
        schema, name = parquet.schema_arrow, os.path.relpath(path, export).replace("\\", "/")
        columns = [f.name for f in schema]
        if fields is not None:
            names = [f["name"] for f in fields]
            # the partition columns are in the folder names, not in the file
            if columns != [n for n in names if n in columns and n not in ("rule_version", "dt")] + wanted_twins:
                problems.append(f"{name}: columns {columns}")
        elif not set(wanted_twins) <= set(columns):
            problems.append(f"{name}: columns {columns}")
        for ms, ts in zip(timecols.POINTS_IN_TIME[table], wanted_twins):
            if ms in columns and not pa.types.is_int64(schema.field(ms).type):
                problems.append(f"{name}: {ms} is {schema.field(ms).type}, not int64")
            if ts in columns:
                kind = schema.field(ts).type
                if not (pa.types.is_timestamp(kind) and kind.unit == "us" and kind.tz in ("UTC", "Etc/UTC")):
                    problems.append(f"{name}: {ts} is {kind}, not timestamp[us, tz=UTC]")
        data = parquet.read().to_pylist()
        rows += len(data)
        bad = {}
        for row in data:
            for ms, ts in zip(timecols.POINTS_IN_TIME[table], wanted_twins):
                if row.get(ts) is None or row[ts] != EPOCH + timedelta(milliseconds=row[ms]):
                    bad[ts] = bad.get(ts, 0) + 1
        if bad:
            problems.append(f"{name}: rows whose twin is missing or not equal to its _ms column: {bad}")
        for row in data:
            if "mean_delay_ms" in row and "mean_delay_ts" in row:
                problems.append(f"{name}: a duration has a twin")
                break
    return {"files": len(files), "rows": rows, "problems": problems}


def avro_table(export: str, table: str, run: str) -> dict:
    import fastavro
    problems, rows, files = [], 0, files_of(export, table, run, "live", "avro")
    want = [[f["name"], f["type"]] for f in contract_fields(table)]
    for path in files:
        with open(path, "rb") as f:
            reader = fastavro.reader(f)
            got = [[x["name"], x["type"]] for x in reader.writer_schema["fields"]]
            rows += sum(1 for _ in reader)
        if got != want:
            problems.append(f"{os.path.relpath(path, export)}: writer schema is not the contract's")
    return {"files": len(files), "rows": rows, "problems": problems}


def check(export: str, bounded: str, live: str = None) -> dict:
    result = {"bounded_parquet": {t: parquet_table(export, t, bounded) for t in timecols.POINTS_IN_TIME}}
    if live:
        result["live_avro"] = {t: avro_table(export, t, live)
                               for t in ("triggers_avro", "station_health_avro", "candidates_avro")}
    problems = [p for part in result.values() for t in part.values() for p in t["problems"]]
    # a table that has rows must have files of this run (late_chunks is empty when nothing arrived late)
    empty = [t for t in ("triggers_avro", "station_health_avro", "candidates_avro")
             if not result["bounded_parquet"][t]["rows"]]
    result["problems"] = problems + [f"no rows of {bounded} in {t}" for t in empty]
    result["ok"] = not result["problems"]
    return result


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--export", required=True)
    ap.add_argument("--bounded", required=True)
    ap.add_argument("--live")
    ap.add_argument("--out")
    a = ap.parse_args(argv)
    result = check(a.export, a.bounded, a.live)
    text = json.dumps(result, indent=1) + "\n"
    if a.out:
        with open(a.out, "w", encoding="utf-8", newline="\n") as f:
            f.write(text)
    sys.stdout.write(text)
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
