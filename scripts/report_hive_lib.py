"""Phase 9c: the pure logic of the Hive evidence pack (scripts/report-hive.ps1, sql/report/). No cluster is needed for any function here;
tests/test_report_hive.py runs them on simulated input. The command line is what the PowerShell script calls.

  python -B scripts/report_hive_lib.py plan                   the DDL files and the screenshot queries in order (JSON)
  python -B scripts/report_hive_lib.py guard --file F         refuses any statement that is not allowed (exit 1)
  python -B scripts/report_hive_lib.py check --id I --out F   compares a saved query output with the committed results (exit 1 if different)
  python -B scripts/report_hive_lib.py tables --out F         the tables of database report that a saved SHOW TABLES output lacks (JSON)

The SQL lives in sql/report/: ddl-*.sql create database "report" and its external tables and register the partitions of the scratch
folders one by one (no MSCK); <id>.sql is one screenshot, its first line "-- @screenshot <id>: <what it shows>" matches the placeholder
[[SCREENSHOT <id>: ...]] of docs/report/report.md, its second line "-- @scope <run ids>" names the runs it shows. The expected values
come from committed result files, never typed twice."""
import argparse
import json
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SQL_DIR = os.path.join(ROOT, "sql", "report")
RESULTS = os.path.join(ROOT, "docs", "results")
DB = "report"
DB_LOCATION_PREFIX = "/spike/report/"
DDL_ORDER = ("ddl-tables.sql", "ddl-registry.sql", "ddl-partitions-exp2.sql", "ddl-partitions-exp3.sql", "ddl-partitions-exp4.sql")
HEADER = re.compile(r"^--\s*@screenshot\s+([a-z0-9][a-z0-9-]*):\s*(.+?)\s*$")
SCOPE = re.compile(r"^--\s*@scope\s+(.+?)\s*$")
REPORT_TABLES = ("candidates", "catalog_csv", "model_registry", "predictions", "predictions_v2", "station_health", "triggers")
REGISTRY_FILE = os.path.join("docs", "results", "p9-model-registry.tsv")
REGISTRY_DIR = DB_LOCATION_PREFIX + "model_registry"
SCREEN = (160, 45)                                                     # columns and lines of one screenshot


# ---------------------------------------------------------------------------------------------- the files
def screenshot_files() -> list:
    """[(id, title, file name)] of every screenshot query, in the order of the report."""
    out = []
    for name in sorted(os.listdir(SQL_DIR)):
        if not name.endswith(".sql") or name.startswith("ddl-"):
            continue
        with open(os.path.join(SQL_DIR, name), encoding="utf-8") as f:
            m = HEADER.match(f.readline())
        if not m:
            raise ValueError(f"{name}: the first line must be '-- @screenshot <id>: <what it shows>'")
        if m.group(1) + ".sql" != name:
            raise ValueError(f"{name}: the id {m.group(1)} does not match the file name")
        out.append((m.group(1), m.group(2), name))
    order = [i for i in ORDER if i in {o[0] for o in out}] + sorted({o[0] for o in out} - set(ORDER))
    return sorted(out, key=lambda o: order.index(o[0]))


def scope(name: str) -> str:
    """The run ids a screenshot query shows: its second line '-- @scope <run ids>'."""
    with open(os.path.join(SQL_DIR, name), encoding="utf-8") as f:
        f.readline()
        m = SCOPE.match(f.readline())
    if not m:
        raise ValueError(f"{name}: the second line must be '-- @scope <run ids>'")
    return m.group(1)


# the order of the report (sections 5 to 15)
ORDER = ("ml-registry", "uc1-counts", "uc2-counts", "uc2-revised", "uc2-late-match", "uc3-n30d", "uc3-forecasts", "uc4-m71",
         "exp1-counts", "exp2-cells", "exp3-v1-v2", "exp3-schema", "exp4-duplicates", "exp5-formats", "exp6-runs", "demo-hive")
# the order of the interactive screenshot session, light to heavy: by the time each query took in the Hive pass of 9d
# (docs/results/p9-hive-pass.json; 7.1 s for exp6-runs to 58.6 s for uc1-counts; the repeated queries by their repeat)
LIGHT_TO_HEAVY = ("exp6-runs", "ml-registry", "demo-hive", "exp3-schema", "uc3-forecasts", "uc4-m71", "uc3-n30d", "exp2-cells",
                  "uc2-late-match", "exp5-formats", "uc2-counts", "exp3-v1-v2", "uc2-revised", "exp1-counts", "exp4-duplicates", "uc1-counts")


def fits(lines: list, screen=SCREEN) -> dict:
    """Width (longest line) and height (lines) of a saved output against one screen."""
    lines = [l.rstrip("\r\n") for l in lines]
    while lines and not lines[-1].strip():
        lines.pop()
    w = max((len(l) for l in lines), default=0)
    return {"width": w, "height": len(lines), "fits": w <= screen[0] and len(lines) <= screen[1]}


def missing_tables(lines: list) -> list:
    """Tables of database report that a SHOW TABLES IN report output (tsv2 or table) lacks."""
    have = {r.strip().strip("|").strip().lower() for r in lines}
    return [t for t in REPORT_TABLES if t not in have]


# ---------------------------------------------------------------------------------------------- the guard
def statements(sql_text: str) -> list:
    body = "\n".join(l for l in sql_text.splitlines() if not l.strip().startswith("--"))
    return [s.strip() for s in body.split(";") if s.strip()]


WRITE = re.compile(r"^\s*(CREATE|ALTER|DROP|INSERT|LOAD|MSCK|TRUNCATE|UPDATE|DELETE|MERGE|GRANT|REVOKE|EXPORT|IMPORT)\b", re.I)


def guard(sql_text: str) -> list:
    """Problems of a SQL file: every statement that creates or changes an object must name database report (report.<name>) or be
    CREATE DATABASE IF NOT EXISTS report with a LOCATION below /spike/report/; tables are EXTERNAL with external.table.purge false;
    no DROP DATABASE, no PURGE, no MSCK, no INSERT, no LOAD, no TRUNCATE; partitions only below /spike/phase7/ or the folder of the
    course CSV; nothing below /seismic is a table or partition location."""
    problems = []
    for s in statements(sql_text):
        one = " ".join(s.split())
        up = one.upper()
        m = WRITE.match(one)
        if not m:
            if not re.match(r"^(SELECT|WITH|SHOW|DESCRIBE|USE|SET)\b", up):
                problems.append(f"not a known statement: {one[:80]}")
            if re.match(r"^USE\b", up) and not re.match(r"^USE\s+REPORT$", up):
                problems.append(f"USE of another database: {one[:80]}")
            continue
        verb = m.group(1).upper()
        if verb in ("INSERT", "LOAD", "MSCK", "TRUNCATE", "UPDATE", "DELETE", "MERGE", "GRANT", "REVOKE", "EXPORT", "IMPORT"):
            problems.append(f"{verb} is not allowed: {one[:80]}")
            continue
        if " PURGE" in up:
            problems.append(f"PURGE is not allowed: {one[:80]}")
        if re.match(r"^DROP\s+(DATABASE|SCHEMA)\b", up):
            problems.append(f"DROP DATABASE is not allowed: {one[:80]}")
            continue
        if re.match(r"^CREATE\s+(DATABASE|SCHEMA)\b", up):
            mm = re.match(r"^CREATE\s+DATABASE\s+IF\s+NOT\s+EXISTS\s+report\s+LOCATION\s+'([^']+)'$", one, re.I)
            if not mm or not mm.group(1).startswith(DB_LOCATION_PREFIX):
                problems.append(f"only CREATE DATABASE IF NOT EXISTS report LOCATION '{DB_LOCATION_PREFIX}...': {one[:100]}")
            continue
        target = re.match(r"^(?:CREATE\s+(?:EXTERNAL\s+)?TABLE(?:\s+IF\s+NOT\s+EXISTS)?|CREATE\s+(?:OR\s+REPLACE\s+)?VIEW(?:\s+IF\s+NOT\s+EXISTS)?|"
                          r"ALTER\s+(?:TABLE|VIEW)|DROP\s+(?:TABLE|VIEW)(?:\s+IF\s+EXISTS)?)\s+([\w.]+)", one, re.I)
        if not target or not target.group(1).lower().startswith(DB + "."):
            problems.append(f"outside database report: {one[:100]}")
            continue
        if re.match(r"^CREATE\s+(?:EXTERNAL\s+)?TABLE\b", up):
            if not re.match(r"^CREATE\s+EXTERNAL\s+TABLE\b", up):
                problems.append(f"a managed table: {one[:80]}")
            if not re.search(r"'external\.table\.purge'\s*=\s*'false'", one, re.I):
                problems.append(f"external.table.purge is not false: {one[:80]}")
        for loc in re.findall(r"LOCATION\s+'([^']+)'", one, re.I):
            if loc.startswith("/seismic"):
                problems.append(f"a location below /seismic: {loc}")
            elif not (loc.startswith("/spike/phase7/") or loc.startswith(DB_LOCATION_PREFIX) or loc == "/spike/phase5/catalog_csv-b"):
                problems.append(f"a location that is not a confirmed scratch folder: {loc}")
        if re.match(r"^ALTER\s+TABLE\b", up) and not re.search(r"\bADD\s+IF\s+NOT\s+EXISTS\s+PARTITION\b", up):
            problems.append(f"ALTER TABLE only to add partitions: {one[:80]}")
    return problems


# ---------------------------------------------------------------------------------------------- the outputs
def parse_output(lines: list) -> list:
    """Rows of a beeline output, table format (| a | b |) or tsv2 (header line, tab-separated rows) -> [dict] keyed by the header."""
    lines = [l.rstrip("\r\n") for l in lines if l.strip()]
    table = [l for l in lines if l.lstrip().startswith("|")]
    if table:
        rows = [[c.strip() for c in l.strip().strip("|").split("|")] for l in table]
    else:
        rows = [l.split("\t") for l in lines if "\t" in l]
    if not rows:
        return []
    head = [h.split(".")[-1] for h in rows[0]]
    return [dict(zip(head, r)) for r in rows[1:] if len(r) == len(head)]


def num(x):
    try:
        return float(str(x).replace(",", ""))
    except (TypeError, ValueError):
        return None


def load(name):
    with open(os.path.join(RESULTS, name), encoding="utf-8") as f:
        return json.load(f)


def expected(sid: str) -> dict:
    """The committed values a screenshot must show: {"rows": {key: {column: value}}, "key": column, ...} or {"contains": [...]}."""
    if sid == "uc1-counts":
        agg = load("p8e-14day.json")["derived_14_day"]["aggregate"]["rows_per_table_per_day"]
        ids = live_ids()
        rows = {ids[d]: {"trigger_rows": agg["triggers_avro"][d], "health_rows": agg["station_health_avro"][d]} for d in ids}
        rows["p2-uc1-live-dev-a"] = {"trigger_rows": 11454, "health_rows": 7195}           # ROADMAP 2d / 3e
        return {"key": "run_id", "rows": rows}
    if sid == "uc2-counts":
        agg = load("p8e-14day.json")["derived_14_day"]["aggregate"]["rows_per_table_per_day"]
        ids = live_ids()
        rows = {ids[d]: {"candidate_rows": agg["candidates_avro"][d]} for d in ids}
        rows["p3-live-dev-a"] = {"candidate_rows": 4324}                                    # ROADMAP 3e
        return {"key": "run_id", "rows": rows}
    if sid == "uc2-revised":
        return {"contains": [{"state": "REVISED", "catalog_event_id": "38459199", "catalog_version": "2"},
                             {"state": "MATCHED", "catalog_event_id": "38459199"}]}
    if sid == "uc2-late-match":
        return {"contains": [{"state": "UNMATCHED"}, {"state": "MATCHED", "catalog_event_id": "38456279"}]}
    if sid == "uc3-n30d":
        return {"key": "cell", "rows": {"35.5_-118.0": {"n_30d": 3}, "34.0_-117.5": {"n_30d": 19}}, "absent": ["33.5_-118.5"],   # ROADMAP 5b
                "absent_or_zero": "n_30d"}                       # the query lists the cell with 0 (9d); an older output had no row for it
    if sid == "uc3-forecasts":
        return {"key": "slot_utc", "rows": {"2019-07-04 12:00:00": {"forecast": 0.017}, "2019-07-04 18:00:00": {"forecast": 0.574}},
                "tolerance": 0.0005}                                                         # ROADMAP 5e
    if sid == "uc4-m71":
        return {"key": "alerted", "rows": {"true": {"n": 9}, "false": {"n": 31}}}             # ROADMAP 6e Hive: 40 predictions, 9 alerted
    if sid == "exp1-counts":
        agg = load("p8e-14day.json")["derived_14_day"]["aggregate"]["rows_per_table_per_day"]
        return {"key": "run_id", "rows": {r: {"trigger_rows": agg["triggers_avro"]["0706"], "health_rows": agg["station_health_avro"]["0706"],
                                               "candidate_rows": agg["candidates_avro"]["0706"]}
                                           for r in ("p7-exp1b-0706-live", "p7-exp1b-0706-bounded")}}
    if sid == "exp2-cells":
        runs = {r["run_id"]: r for r in load("p7i-late-data.json")["runs"]}
        ids = ("p7i-a-j0l1r1", "p7i-a-j0l5r1", "p7i-b-j5l1r1", "p7i-b-j5l5r1")
        return {"key": "run_id", "rows": {i: {"triggers_on": runs[i]["triggers_on"], "candidates": runs[i]["candidates_distinct"],
                                               "chunks_too_late": runs[i]["chunks_too_late"]} for i in ids}}
    if sid == "exp3-v1-v2":
        t = load("p7k-reprocessing-v2.json")["table_rows"]
        return {"key": "run_id", "rows": {r: {"trigger_rows": t[r]["triggers_avro"], "prediction_rows": t[r]["predictions_avro"]} for r in t}}
    if sid == "exp3-schema":
        t = load("p7k-reprocessing-v2.json")["table_rows"]
        return {"key": "run_id", "rows": {"p7k-b-r2": {"calibration": "uncalibrated", "rows": t["p7k-b-r2"]["predictions_avro"]},
                                          "p7k-b-v2": {"calibration": "stretch", "rows": t["p7k-b-v2"]["predictions_avro"]}}}
    if sid == "exp4-duplicates":
        x = load("p7x4-fault-tolerance.json")
        ref = x["reference_rows"]
        ids = [r["run_id"] for r in x["runs"]] + [x["reference_run"]]
        return {"key": "run_id", "rows": {i: {"trigger_rows": ref["triggers_avro"], "trigger_dups": 0, "prediction_rows": ref["predictions_avro"],
                                               "prediction_dups": 0, "candidate_rows": ref["candidates_avro"], "candidate_dups": 0} for i in ids}}
    if sid == "exp5-formats":
        agg = load("p8e-14day.json")["derived_14_day"]["aggregate"]["rows_per_table_per_day"]["triggers_avro"]
        days = {"p7-exp1b-0704": "0704", "p7-exp1b-0705": "0705", "p7-exp1b-0706": "0706", "p7-exp1c-0707": "0707"}
        return {"key": "run_id", "rows": {f"{p}-live": {"format": "avro", "trigger_rows": agg[d]} for p, d in days.items()}
                | {f"{p}-bounded": {"format": "parquet", "trigger_rows": agg[d]} for p, d in days.items()}}
    if sid == "exp6-runs":
        return {"count": len(evidence_ids())}
    if sid == "ml-registry":
        with open(os.path.join(ROOT, REGISTRY_FILE), encoding="utf-8") as f:
            head, *body = [l.rstrip("\n").split("\t") for l in f if l.strip()]
        rows = [dict(zip(head, r)) for r in body]
        return {"key": "model", "rows": {f"{r['model_name']}:{r['model_version']}": {
            "model_type": r["model_type"], "n_features": len(r["features"].split(",")), "train_years": r["train_years"],
            "status": r["status"], "sha256_12": r["sha256"][:12]} for r in rows}, "count": len(rows)}
    if sid == "demo-hive":
        return {"key": "demo_table", "rows": {"triggers_avro": {"n": 10}, "candidates_avro": {"n": 3}, "predictions_avro": {"n": 1}}}   # ROADMAP 8i
    raise KeyError(sid)


def live_ids() -> dict:
    """day (MMDD) -> live run id of the 14 days (docs/results/p8e-14day.json)."""
    days = load("p8e-14day.json")["days"]
    items = days.items() if isinstance(days, dict) else [(None, d) for d in days]
    out = {}
    for _, d in items:
        rid = d.get("run_id") if isinstance(d, dict) else None
        if rid:
            out[re.search(r"-(\d{4})-live$", rid).group(1)] = rid
    return out


def evidence_ids() -> list:
    """The 30 evidence run ids (scripts/p8_serve.py)."""
    sys.path.insert(0, os.path.join(ROOT, "scripts"))
    import p8_serve
    return sorted(p8_serve.allowlist())


def check(sid: str, rows: list) -> dict:
    """The output of one screenshot query against its expected values."""
    exp = expected(sid)
    problems = []
    if "count" in exp:
        if len(rows) != exp["count"] and not (rows and num(rows[0].get("n")) == exp["count"]):
            n = num(rows[0].get("n")) if rows and "n" in rows[0] else len(rows)
            problems.append(f"{n} rows, expected {exp['count']}")
        if "alerted" in exp:
            got = sum(1 for r in rows if str(r.get("alerted", "")).lower() == "true")
            if got != exp["alerted"]:
                problems.append(f"{got} alerted, expected {exp['alerted']}")
    if "rows" in exp:
        by = {r.get(exp["key"]): r for r in rows}
        for key, cols in exp["rows"].items():
            r = by.get(key)
            if r is None:
                problems.append(f"{exp['key']} {key}: missing")
                continue
            for c, v in cols.items():
                got = r.get(c)
                if isinstance(v, (int, float)):
                    tol = exp.get("tolerance", 0)
                    if num(got) is None or abs(num(got) - v) > tol:
                        problems.append(f"{key} {c}: {got}, expected {v}")
                elif str(got) != str(v):
                    problems.append(f"{key} {c}: {got}, expected {v}")
        for key in exp.get("absent", []):
            col = exp.get("absent_or_zero")
            if key in by and not (col and num(by[key].get(col)) == 0):
                problems.append(f"{exp['key']} {key}: present, expected no row" + (f" or {col} 0" if col else ""))
    if "contains" in exp:
        for want in exp["contains"]:
            if not any(all(str(r.get(c)) == str(v) for c, v in want.items()) for r in rows):
                problems.append(f"no row with {want}")
    return {"id": sid, "ok": not problems and bool(rows), "rows": len(rows), "problems": problems or ([] if rows else ["no rows"])}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("plan")
    p = sub.add_parser("guard"); p.add_argument("--file", required=True)
    p = sub.add_parser("check"); p.add_argument("--id", required=True); p.add_argument("--out", required=True)
    p = sub.add_parser("tables"); p.add_argument("--out", required=True)
    a = ap.parse_args(argv)
    if a.cmd == "plan":
        print(json.dumps({"ddl": [os.path.join("sql", "report", f) for f in DDL_ORDER],
                          "queries": [{"id": i, "title": t, "file": os.path.join("sql", "report", n), "scope": scope(n)}
                                      for i, t, n in screenshot_files()],
                          "light_to_heavy": [i for i in LIGHT_TO_HEAVY if i in {s for s, _, _ in screenshot_files()}],
                          "registry_file": REGISTRY_FILE, "registry_dir": REGISTRY_DIR, "screen": list(SCREEN)}))
        return 0
    if a.cmd == "tables":
        with open(a.out, encoding="utf-8-sig", errors="replace") as f:
            miss = missing_tables(f.read().splitlines())
        print(json.dumps({"missing": miss, "all_present": not miss}))
        return 0
    if a.cmd == "guard":
        with open(a.file, encoding="utf-8") as f:
            problems = guard(f.read())
        print(json.dumps({"ok": not problems, "problems": problems}))
        return 0 if not problems else 1
    if a.cmd == "check":
        with open(a.out, encoding="utf-8-sig", errors="replace") as f:
            lines = f.read().splitlines()
        r = check(a.id, parse_output(lines))
        r["screen"] = fits(lines)
        print(json.dumps(r))
        return 0 if r["ok"] else 1
    return 2


if __name__ == "__main__":
    sys.exit(main())
