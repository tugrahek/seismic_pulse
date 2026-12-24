"""Phase 9c: the Hive evidence pack (scripts/report-hive.ps1, sql/report/) and its pure logic (scripts/report_hive_lib.py).
No cluster: the guard runs on every SQL file and on bad examples, the output parser and the checks on simulated beeline output."""
import os
import re
import subprocess
import sys

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "scripts"))
import report_hive_lib as rl  # noqa: E402

SQL = os.path.join(ROOT, "sql", "report")
REPORT = open(os.path.join(ROOT, "docs", "report", "report.md"), encoding="utf-8").read()
SCRIPT = os.path.join(ROOT, "scripts", "report-hive.ps1")
HIVE_IMAGE = re.compile(r"!\[[^\]]*\]\(\.\./figures/hive/([a-z0-9-]+)\.png\)")


def text(name):
    return open(os.path.join(SQL, name), encoding="utf-8").read()


# ---------------------------------------------------------------------------------------------------- the SQL files
def test_every_sql_file_creates_or_changes_objects_only_in_database_report():
    files = sorted(f for f in os.listdir(SQL) if f.endswith(".sql"))
    assert len(files) == 5 + 16
    for f in files:
        assert rl.guard(text(f)) == [], f


def test_the_guard_refuses_anything_outside_database_report_and_every_deleting_statement():
    bad = {
        "CREATE EXTERNAL TABLE default.x (a INT) LOCATION '/spike/phase7/p7i-a' TBLPROPERTIES ('external.table.purge'='false')": "outside database report",
        "CREATE EXTERNAL TABLE demo.x (a INT) LOCATION '/spike/phase7/p7i-a' TBLPROPERTIES ('external.table.purge'='false')": "outside database report",
        "CREATE EXTERNAL TABLE triggers_x (a INT) LOCATION '/spike/phase7/p7i-a' TBLPROPERTIES ('external.table.purge'='false')": "outside database report",
        "CREATE TABLE report.x (a INT) LOCATION '/spike/report/report.db/x' TBLPROPERTIES ('external.table.purge'='false')": "a managed table",
        "CREATE EXTERNAL TABLE report.x (a INT) LOCATION '/spike/report/report.db/x'": "external.table.purge is not false",
        "CREATE EXTERNAL TABLE report.x (a INT) LOCATION '/spike/report/report.db/x' TBLPROPERTIES ('external.table.purge'='true')": "external.table.purge is not false",
        "CREATE EXTERNAL TABLE report.x (a INT) LOCATION '/seismic/live/triggers_avro' TBLPROPERTIES ('external.table.purge'='false')": "below /seismic",
        "ALTER TABLE report.triggers ADD IF NOT EXISTS PARTITION (src='x', rule_version='v1', dt='d') LOCATION '/seismic/live/triggers_avro'": "below /seismic",
        "ALTER TABLE report.triggers ADD IF NOT EXISTS PARTITION (src='x', rule_version='v1', dt='d') LOCATION '/spike/phase4/hour-a'": "not a confirmed scratch folder",
        "ALTER TABLE report.triggers DROP PARTITION (src='x')": "ALTER TABLE only to add partitions",
        "ALTER TABLE default.triggers_avro ADD IF NOT EXISTS PARTITION (dt='d') LOCATION '/spike/phase7/x'": "outside database report",
        "DROP TABLE report.triggers PURGE": "PURGE is not allowed",
        "DROP DATABASE report CASCADE": "DROP DATABASE is not allowed",
        "CREATE DATABASE IF NOT EXISTS report LOCATION '/spike/phase7'": "only CREATE DATABASE",
        "CREATE DATABASE demo2": "only CREATE DATABASE",
        "MSCK REPAIR TABLE report.triggers": "MSCK is not allowed",
        "INSERT INTO report.triggers SELECT * FROM default.triggers_avro": "INSERT is not allowed",
        "LOAD DATA INPATH '/spike/x' INTO TABLE report.triggers": "LOAD is not allowed",
        "TRUNCATE TABLE report.triggers": "TRUNCATE is not allowed",
        "USE default": "USE of another database",
    }
    for sql, why in bad.items():
        problems = rl.guard(sql + ";")
        assert any(why in p for p in problems), (sql, problems)
    assert rl.guard("SELECT run_id, count(*) FROM default.triggers_avro GROUP BY run_id;\nDROP TABLE IF EXISTS report.x;") == []


def test_every_table_is_external_keeps_its_files_and_the_database_has_its_own_new_folder():
    ddl = text("ddl-tables.sql")
    creates = re.findall(r"CREATE EXTERNAL TABLE IF NOT EXISTS (report\.\w+)", ddl)
    assert creates == ["report.triggers", "report.candidates", "report.station_health", "report.predictions", "report.predictions_v2", "report.catalog_csv"]
    assert ddl.count("'external.table.purge'='false'") == len(creates)
    assert "CREATE DATABASE IF NOT EXISTS report LOCATION '/spike/report/report.db';" in ddl
    assert "DROP" not in "\n".join(l for l in ddl.splitlines() if not l.startswith("--")).upper()
    assert '{"name":"calibration","type":["string","null"],"default":"uncalibrated"}' in ddl            # src/seismic/v2.py extend_schema


def test_the_model_registry_table_is_external_over_its_own_new_folder():
    ddl = text("ddl-registry.sql")
    assert re.findall(r"CREATE EXTERNAL TABLE IF NOT EXISTS (report\.\w+)", ddl) == ["report.model_registry"]
    assert "LOCATION '/spike/report/model_registry'" in ddl and "'external.table.purge'='false'" in ddl
    assert "'skip.header.line.count'='1'" in ddl and "FIELDS TERMINATED BY '\\t'" in ddl
    assert rl.DDL_ORDER.index("ddl-registry.sql") == 1 and rl.REGISTRY_DIR == "/spike/report/model_registry"
    head = open(os.path.join(ROOT, rl.REGISTRY_FILE), encoding="utf-8").readline().rstrip("\n").split("\t")
    cols = re.search(r"model_registry \((.*?)\)\s*ROW FORMAT", ddl, re.S).group(1)
    assert [c.split()[0] for c in cols.replace("\n", " ").split(",") if c.strip() and "<" not in c.split()[0]][:len(head)] == head


def test_the_partitions_are_the_confirmed_scratch_folders_one_per_tag_and_table():
    locs = []
    for f in ("ddl-partitions-exp2.sql", "ddl-partitions-exp3.sql", "ddl-partitions-exp4.sql"):
        locs += re.findall(r"LOCATION '([^']+)'", text(f))
    assert len(locs) == 6 + 3 + 15
    for loc in locs:
        assert re.match(r"^/spike/phase7/(p7i-[ab]|p7k-b|p7x4-[b-e])/seismic/live/(triggers|candidates|station_health|predictions)_avro/"
                        r"(rule_version=v[12]/|model_name=eew_magnitude/model_version=v[12]/)?dt=2019-07-06$", loc), loc


def test_every_screenshot_query_matches_a_placeholder_of_the_report_and_is_small_and_ordered():
    shots = {m.group(1): m.group(2) for m in re.finditer(r"\[\[SCREENSHOT ([a-z0-9-]+): ([^\]]+)\]\]", REPORT)}
    images = set(HIVE_IMAGE.findall(REPORT))
    covered = set(shots) | images
    files = rl.screenshot_files()
    assert {i for i, _, _ in files} == covered and not set(shots) & images
    for sid, title, name in files:
        assert sid in images or shots[sid] == title, sid
        body = text(name)
        assert "ORDER BY" in body.upper(), sid
        assert "run_id" in body or sid == "uc3-n30d", sid
        assert "SELECT *" not in body.upper(), sid
        assert rl.scope(name), sid
    assert [i for i, _, _ in files] == [i for i in rl.ORDER if i in covered]
    assert sorted(rl.LIGHT_TO_HEAVY) == sorted(covered) and len(set(rl.LIGHT_TO_HEAVY)) == len(rl.LIGHT_TO_HEAVY)


def test_each_screenshot_query_has_one_image_or_still_its_placeholder():
    """Each of the 16 query ids is shown by an image that exists and is referenced exactly once, or keeps its placeholder."""
    ids = [i for i, _, _ in rl.screenshot_files()]
    assert len(ids) == 16
    figures = os.path.join(ROOT, "docs", "figures", "hive")
    for sid in ids:
        refs = HIVE_IMAGE.findall(REPORT).count(sid)
        holders = len(re.findall(r"\[\[SCREENSHOT " + re.escape(sid) + r": ", REPORT))
        assert (refs, holders) in ((1, 0), (0, 1)), (sid, refs, holders)
        path = os.path.join(figures, sid + ".png")
        if refs:
            assert os.path.isfile(path), sid
            assert os.path.getsize(path) <= 500 * 1024, sid
            assert "`" + sid + "`" in REPORT, sid  # the caption or the sentence beside the image names the query
    # no image in the folder that the report does not show, and none with an unknown id
    if os.path.isdir(figures):
        assert sorted(f[:-4] for f in os.listdir(figures) if f.endswith(".png")) == sorted(set(HIVE_IMAGE.findall(REPORT)))


def test_every_image_link_of_the_report_resolves():
    base = os.path.join(ROOT, "docs", "report")
    links = re.findall(r"!\[[^\]]*\]\(([^)\s]+)\)", REPORT)
    assert len(links) >= 16
    assert [l for l in links if not os.path.isfile(os.path.normpath(os.path.join(base, l)))] == []


# ---------------------------------------------------------------------------------------------------- parsing and checks
TABLE_OUT = """+---------------+-----------------+--------------+
|    run_id     |  calibration    |     rows     |
+---------------+-----------------+--------------+
| p7k-b-r2      | uncalibrated    | 4470         |
| p7k-b-v2      | stretch         | 4470         |
+---------------+-----------------+--------------+"""


def test_the_beeline_table_and_tsv_outputs_are_parsed():
    rows = rl.parse_output(TABLE_OUT.splitlines())
    assert rows == [{"run_id": "p7k-b-r2", "calibration": "uncalibrated", "rows": "4470"},
                    {"run_id": "p7k-b-v2", "calibration": "stretch", "rows": "4470"}]
    tsv = ["t.run_id\tt.trigger_rows", "p7i-a-j0l1r1\t3139"]
    assert rl.parse_output(tsv) == [{"run_id": "p7i-a-j0l1r1", "trigger_rows": "3139"}]
    assert rl.parse_output(["", "no rows"]) == []


def test_the_checks_compare_with_the_committed_results():
    rows = rl.parse_output(TABLE_OUT.splitlines())
    rows[0]["run_id"] = "p7k-b-r2"
    assert rl.check("exp3-schema", rows)["ok"]
    bad = [dict(rows[0], calibration=""), rows[1]]
    r = rl.check("exp3-schema", bad)
    assert not r["ok"] and any("calibration" in p for p in r["problems"])
    exp = rl.expected("exp4-duplicates")["rows"]
    assert len(exp) == 13 and all(v["trigger_rows"] == 3139 and v["trigger_dups"] == 0 for v in exp.values())
    good = [{"run_id": k, **{c: str(v) for c, v in cols.items()}} for k, cols in exp.items()]
    assert rl.check("exp4-duplicates", good)["ok"]
    good[0]["trigger_dups"] = "5"
    assert not rl.check("exp4-duplicates", good)["ok"]
    assert not rl.check("exp4-duplicates", good[1:] + [])["ok"]                                        # a run missing
    n30 = [{"cell": "34.0_-117.5", "n_30d": "19"}, {"cell": "35.5_-118.0", "n_30d": "3"}]
    assert rl.check("uc3-n30d", n30)["ok"] and not rl.check("uc3-n30d", n30 + [{"cell": "33.5_-118.5", "n_30d": "1"}])["ok"]
    assert rl.check("uc4-m71", [{"alerted": "true", "n": "9"}, {"alerted": "false", "n": "31"}])["ok"]
    assert rl.check("uc2-revised", [{"state": "MATCHED", "catalog_event_id": "38459199", "catalog_version": "1"},
                                    {"state": "REVISED", "catalog_event_id": "38459199", "catalog_version": "2"}])["ok"]
    assert not rl.check("uc2-revised", [{"state": "MATCHED", "catalog_event_id": "38459199", "catalog_version": "1"}])["ok"]
    assert rl.check("uc3-forecasts", [{"slot_utc": "2019-07-04 12:00:00", "forecast": "0.017"}, {"slot_utc": "2019-07-04 18:00:00", "forecast": "0.574"}])["ok"]
    assert not rl.check("exp1-counts", [])["ok"]
    reg = rl.expected("ml-registry")
    assert reg["count"] == 6 and reg["rows"]["eew_magnitude:v1"]["status"] == "default"
    assert reg["rows"]["eew_magnitude:v2"]["status"] == "tested, not adopted" and reg["rows"]["forecast_m3_7d:p5b-probe"]["status"] == "probe"
    good = [{"model": k, **{c: str(v) for c, v in cols.items()}} for k, cols in reg["rows"].items()]
    assert rl.check("ml-registry", good)["ok"] and not rl.check("ml-registry", good[1:])["ok"]


def test_the_screen_measure_and_the_table_check():
    assert rl.fits(["x" * 160] * 45) == {"width": 160, "height": 45, "fits": True}
    assert not rl.fits(["x" * 161])["fits"] and not rl.fits(["x"] * 46)["fits"]
    assert rl.fits(TABLE_OUT.splitlines() + ["", ""])["height"] == 6
    show = ["tab_name"] + list(rl.REPORT_TABLES)
    assert rl.missing_tables(show) == [] and rl.missing_tables(show[:-1]) == [rl.REPORT_TABLES[-1]]
    assert rl.missing_tables(["| triggers |", "| candidates |"]) == [t for t in rl.REPORT_TABLES if t not in ("triggers", "candidates")]


def test_the_expected_values_come_from_the_committed_files():
    assert rl.expected("exp2-cells")["rows"]["p7i-b-j5l1r1"] == {"triggers_on": 71, "candidates": 0, "chunks_too_late": 42470}
    assert rl.expected("exp3-v1-v2")["rows"]["p7-exp1b-0706-live"] == {"trigger_rows": 84831, "prediction_rows": 4100}
    assert rl.expected("exp1-counts")["rows"]["p7-exp1b-0706-bounded"] == {"trigger_rows": 84831, "health_rows": 57560, "candidate_rows": 15217}
    assert len(rl.expected("uc1-counts")["rows"]) == 15 and rl.expected("exp6-runs") == {"count": 30}
    assert rl.expected("ml-registry")["rows"]["forecast_m3_7d:v1"]["train_years"] == "2001-2017"
    assert rl.expected("exp5-formats")["rows"]["p7-exp1c-0707-bounded"] == {"format": "parquet", "trigger_rows": 74216}


# ---------------------------------------------------------------------------------------------------- the script
def code():
    return "\n".join(l for l in open(SCRIPT, encoding="utf-8").read().splitlines() if not l.lstrip().startswith("#"))


def test_the_script_parses_and_reuses_the_bounded_calls_and_the_wrappers():
    cmd = "$e=$null; [void][System.Management.Automation.Language.Parser]::ParseFile('%s',[ref]$null,[ref]$e); $e.Count" % SCRIPT
    out = subprocess.run(["powershell", "-NoProfile", "-Command", cmd], capture_output=True, text=True, timeout=120)
    assert out.stdout.strip() == "0", out.stdout + out.stderr
    c = code()
    assert "demo_bounded.ps1" in c and "'hive.ps1'" in c and "demo-start.ps1" in c
    assert not re.search(r"&\s*(docker|\$py|\$hive)\b", c)                                     # every call bounded
    for m in re.finditer(r"Invoke-(Native|Bounded)\b([^\n]*)", c):
        if "function " in c[max(0, m.start() - 20):m.start()]:
            continue
        assert "-TimeoutSec" in m.group(2), m.group(0)
    assert "'guard', '--file'" in c and "Memory-Gate" in c and "[double]$Hs2LimitMiB = 1450" in c
    assert "READY FOR SCREENSHOT" in c and "[string]$Only = ''" in c
    assert "[switch]$Interactive" in c and "[string]$From = ''" in c and "light_to_heavy" in c
    assert "screenshot now, then press Enter" in c and "interactive_log.tsv" in c and "Clear-Host" in c
    assert "demo-stop.ps1" in c                                                                   # the reminder at the end (text only)
    assert "-test -e $dir/model_registry.tsv" in c and "-put /d/$name" in c and " -put -f" not in c   # never over an existing file
    assert "'SHOW TABLES IN report'" in c and "Run-Ddl" in c


def test_the_script_never_stops_the_cluster_or_touches_seismic_or_other_databases():
    c = code()
    for bad in ("compose.ps1", "$PSScriptRoot\\demo-stop.ps1", " down", "/seismic", "MSCK", "DROP ", "Remove-Item", "dfs -rm", "docker kill", "docker restart"):
        assert bad not in c, bad
    spell = {}
    for v in re.findall(r"\$(?:script:|global:)?([A-Za-z_][A-Za-z0-9_]*)", c):
        spell.setdefault(v.lower(), set()).add(v)
    assert not {k: s for k, s in spell.items() if len(s) > 1 and k not in ("true", "false", "null")}
