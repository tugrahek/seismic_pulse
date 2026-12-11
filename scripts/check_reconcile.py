"""Checks run id selection and difference classes on copies of an export of the full-day runs. Runs on the host; the
export itself is only read.

  check_reconcile.py --export out/export/p3e-a --live p3-live-dev-a --bounded p3-bounded-dev-a --work out/<new directory>

1. Isolation: copies of the export in which the rows of the two runs exist a second time under other run ids, once as
   identical rows and once as rows that would change every result if they were read (candidates DISCARDED, which outranks
   all states in the scorer; triggers and health shifted). For the original run ids the reconciliation must still find no
   difference with the same counts, and score_uc2.py (the unchanged course scorer) must write exactly docs/results/<run>.json.
2. Classes: a copy with one injected difference of each class, each of which must be reported exactly once."""
import argparse
import glob
import json
import os
import shutil
import subprocess
import sys
from hashlib import sha256

import fastavro
import pyarrow as pa
import pyarrow.parquet as pq

sys.dont_write_bytecode = True  # the course package is read-only
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src", "replay"))
import reconcile  # noqa: E402
from compare_uc1 import load  # noqa: E402


def read(path: str):
    """(rows, writer) of one data file; writer(path, rows) writes rows with the same schema and codec."""
    if path.endswith(".parquet"):
        table = pq.ParquetFile(path).read()
        return table.to_pylist(), lambda out, rows: pq.write_table(pa.Table.from_pylist(rows, schema=table.schema), out)
    with open(path, "rb") as f:
        reader = fastavro.reader(f)
        schema, codec, rows = reader.writer_schema, reader.codec, list(reader)

    def write(out, rows):
        with open(out, "wb") as g:
            fastavro.writer(g, fastavro.parse_schema(schema), rows, codec=codec)
    return rows, write


def data_files(export: str, table: str = "*"):
    paths = glob.glob(os.path.join(export, "**", table, "**", "*"), recursive=True)
    return sorted(p for p in set(paths) if p.endswith((".avro", ".parquet")))


def fingerprint(export: str) -> str:
    total = sha256()
    for path in sorted(glob.glob(os.path.join(export, "**", "*"), recursive=True)):
        if os.path.isfile(path):
            with open(path, "rb") as f:
                total.update(os.path.relpath(path, export).encode() + sha256(f.read()).digest())
    return total.hexdigest()


def differing(row: dict) -> dict:
    """The same row, changed so that reading it would show in the result."""
    row = dict(row)
    if "state" in row:
        row.update(state="DISCARDED", catalog_event_id=None, catalog_version=None)
    if "trigger_id" in row:
        row.update(trigger_event_ms=row["trigger_event_ms"] + 1, trigger_id=row["trigger_id"] + "+1")
    if "chunks" in row:
        row.update(chunks=row["chunks"] + 1, duplicates=row["duplicates"] + 1)
    return row


def add_other_runs(export: str, ids: dict, change) -> int:
    """For every file with rows of a run in ids, a second file beside it with those rows under the other id."""
    added = 0
    for path in data_files(export):
        rows, write = read(path)
        for run, other in ids.items():
            mine = [change({**r, "run_id": other}) for r in rows if r.get("run_id") == run]
            if mine:
                name = os.path.basename(path).replace(run, other)
                assert name != os.path.basename(path), path
                write(os.path.join(os.path.dirname(path), name), mine)
                added += len(mine)
    return added


def isolation(a, work: str, name: str, change) -> dict:
    copy = os.path.join(work, name)
    shutil.copytree(a.export, copy)
    ids = {a.live: "p4-live-dev-fake", a.bounded: "p4-bounded-dev-fake"}
    out = {"rows_added": add_other_runs(copy, ids, change)}
    report = reconcile.reconcile(copy, a.live, a.bounded)
    out["reconcile"] = {n: {"live": t["live"], "bounded": t["bounded"], "differences": reconcile.total(t)}
                        for n, t in report["tables"].items()}
    out["triggers_read_with_and_without_run_id"] = [
        sum(r["run_id"] == a.live for r in load(copy, "triggers_avro")), len(load(copy, "triggers_avro"))]
    scores = os.path.join(work, f"{name}-scores")
    out["scorer_equals_docs_results"] = {}
    for run in (a.live, a.bounded):
        with open(os.path.join(ROOT, "docs", "results", f"{run}.json"), encoding="utf-8") as f:
            expected = json.load(f)
        p = subprocess.run([sys.executable, "-B", os.path.join(ROOT, "src", "replay", "score_uc2.py"), "--export", copy,
                            "--run-id", run, "--start", expected["window"][0], "--end", expected["window"][1],
                            "--out-dir", scores], capture_output=True, text=True,
                           env=dict(os.environ, PYTHONDONTWRITEBYTECODE="1"))
        if p.returncode:
            raise SystemExit(f"score_uc2.py failed for {run} on {copy}: {p.stderr[-2000:]}")
        with open(os.path.join(scores, f"{run}.json"), encoding="utf-8") as f:
            out["scorer_equals_docs_results"][run] = json.load(f) == expected
    out["equal"] = report["equal"]
    return out


def rewrite(export: str, table: str, kind: str, run: str, change):
    """Applies change(rows) -> rows to the first file of a table (under live/ or bounded/) that holds rows of run."""
    for path in data_files(export, table):
        if f"{os.sep}{kind}{os.sep}" in path:
            rows, write = read(path)
            if any(r["run_id"] == run for r in rows):
                write(path, change(rows))
                return os.path.relpath(path, export).replace("\\", "/")
    raise SystemExit(f"no {kind} file of {table} with rows of {run}")


def classes(a, work: str) -> dict:
    copy = os.path.join(work, "altered")
    shutil.copytree(a.export, copy)

    def other_stations(rows):
        longest = {**rows[0], "stations": rows[0]["stations"] + ["XX.EXTRA..HHZ"]}
        return [longest] + rows[1:]

    injected = {
        "triggers only_live (row removed from the bounded run)":
            rewrite(copy, "triggers_avro", "bounded", a.bounded, lambda rows: rows[1:]),
        "station_health only_bounded (row removed from the live run)":
            rewrite(copy, "station_health_avro", "live", a.live, lambda rows: rows[1:]),
        "candidates value_differs (a station added in the bounded run)":
            rewrite(copy, "candidates_avro", "bounded", a.bounded, other_stations),
        "candidates duplicate (row repeated in the live run)":
            rewrite(copy, "candidates_avro", "live", a.live, lambda rows: rows + [rows[-1]]),
    }
    report_path = os.path.join(work, "altered-report.json")
    p = subprocess.run([sys.executable, "-B", os.path.join(ROOT, "src", "replay", "reconcile.py"), "--export", copy,
                        "--live-run-id", a.live, "--bounded-run-id", a.bounded, "--out", report_path],
                       capture_output=True, text=True)
    with open(report_path, encoding="utf-8") as f:
        report = json.load(f)
    found = {}
    for name, t in report["tables"].items():
        for kind in ("only_live", "only_bounded", "value_differs"):
            if t[kind]["count"]:
                found[f"{name} {kind}"] = t[kind]["count"]
        if t["duplicate"]["live"] + t["duplicate"]["bounded"]:
            found[f"{name} duplicate"] = t["duplicate"]["live"] + t["duplicate"]["bounded"]
    expected = {"triggers only_live": 1, "station_health only_bounded": 1, "candidates value_differs": 1,
                "candidates duplicate": 1}
    return {"injected": injected, "found": found, "differences": report["differences"], "exit_code": p.returncode,
            "summary": p.stderr.strip().splitlines(), "ok": found == expected and p.returncode == 1}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    for name in ("--export", "--live", "--bounded", "--work"):
        ap.add_argument(name, required=True)
    a = ap.parse_args()
    work = os.path.abspath(a.work)
    if os.path.exists(work) or work.startswith(os.path.abspath(a.export) + os.sep):
        raise SystemExit(f"--work must be a new directory outside the export: {a.work}")
    os.makedirs(work)
    before = fingerprint(a.export)
    original = reconcile.reconcile(a.export, a.live, a.bounded)
    counts = {n: {"live": t["live"], "bounded": t["bounded"], "differences": reconcile.total(t)}
              for n, t in original["tables"].items()}
    result = {"export": a.export, "original": counts,
              "identical_copies": isolation(a, work, "mixed", lambda row: row),
              "differing_copies": isolation(a, work, "poisoned", differing),
              "classes": classes(a, work)}
    result["export_unchanged"] = fingerprint(a.export) == before
    ok = original["equal"] and result["export_unchanged"] and result["classes"]["ok"]
    for name in ("identical_copies", "differing_copies"):
        r = result[name]
        ok &= (r["equal"] and r["reconcile"] == counts and all(r["scorer_equals_docs_results"].values())
               and r["rows_added"] > 0)
    result["ok"] = bool(ok)
    text = json.dumps(result, indent=1) + "\n"
    with open(os.path.join(work, "report.json"), "w", encoding="utf-8", newline="\n") as f:
        f.write(text)
    sys.stdout.write(text)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
