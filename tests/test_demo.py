"""Phase 8i: the demo replay (scripts/demo-run.ps1, scripts/demo-hive.ps1, scripts/demo_follow.py, sql/demo.sql) and its pure logic (scripts/demo_lib.py).
No cluster and no Docker: the logic runs on simulated input, the scripts are checked statically and by the PowerShell parser, like the other harness tests."""
import base64
import io
import json
import os
import re
import subprocess
import sys
import tarfile
from datetime import datetime

import fastavro
import pytest

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "scripts"))
import demo_lib as dl  # noqa: E402

TAG = "20261222-190500"
WS = dl.iso_ms(dl.ALIGN_AT)                # real time from here: event time WS goes out at the wall zero
WZ = 1_800_000_000_000                      # a wall zero
O = dl.M71_ORIGIN_MS


def ps(name):
    with open(os.path.join(ROOT, "scripts", name), encoding="utf-8") as f:
        return f.read().replace("\r\n", "\n")


def code(name):
    return "\n".join(l for l in ps(name).splitlines() if not l.lstrip().startswith("#"))


def wall(event_ms):
    return WZ + (event_ms - WS)


def trig(seed, kind, t, ratio=5.0):
    return {"kind": "msg", "value": {"type": "trigger", "seed_id": seed, "kind": kind, "trigger_event_ms": t, "peak_ratio": ratio, "partition": 0, "emitted_wall_ms": wall(t) + 900}}


def cand(cid, state, ft, n, cat=None):
    return {"run_id": f"demo-{TAG}", "candidate_id": cid, "state": state, "first_trigger_event_ms": ft, "stations": [f"CI.S{i}..HHZ" for i in range(n)],
            "catalog_event_id": cat, "catalog_version": None, "rule_version": "v1", "dt": "2019-07-06"}


def pred(cid, value, ev, emitted, alerted=True):
    return {"run_id": f"demo-{TAG}", "entity_id": cid, "features": {"mean_log_pd": -1.0}, "prediction": value, "baseline": None, "alerted": alerted, "is_warmup": False,
            "event_ms": ev, "third_chunk_arrival_wall_ms": emitted - 3000, "ready_wall_ms": emitted - 100, "emitted_wall_ms": emitted,
            "model_name": "eew_magnitude", "model_version": "v1", "dt": "2019-07-06"}


# ---------------------------------------------------------------------------------------------------- tag, names, refusal rules
def test_a_new_tag_is_the_date_and_time_and_every_name_follows_from_it():
    tag = dl.make_tag(datetime(2026, 12, 22, 19, 5, 0))
    assert tag == TAG
    n = dl.names(tag)
    assert n["wave"] == f"p6.demo-{TAG}.waveform.chunks" and n["catalog"] == f"p6.demo-{TAG}.catalog.feed" and n["triggers"] == f"p6.demo-{TAG}.triggers"
    assert n["root"] == f"/spike/demo/{TAG}" and n["out"] == f"/spike/demo/{TAG}/out" and n["work"] == f"/spike/demo/{TAG}/work"
    assert n["run_id"] == f"demo-{TAG}" and n["uc1"] == f"seismic-uc1-demo-{TAG}" and n["uc4"] == f"seismic-uc4-demo-{TAG}" and n["follow"] == f"seismic-demoview-{TAG}"
    assert all(not v.startswith("seis.") for v in (n["wave"], n["catalog"], n["triggers"])) and "/seismic" not in n["root"]
    assert n["window"] == ["2019-07-06T03:17:00Z", "2019-07-06T03:19:00Z", "2019-07-06T03:22:00Z"] and n["warmup"] == f"out\\demo\\demo_{TAG}_warmup.json"
    for bad in ("x", "20261222", "2026-12-22T19:05", "20261222-1905"):
        with pytest.raises(ValueError):
            dl.names(bad)


def test_a_tag_whose_topic_folder_or_files_exist_is_refused():
    assert dl.tag_conflicts(TAG, ["p6.demo-20261222-190459.triggers", "seis.waveform.chunks", "p6.p8g-a.waveform.chunks"], False) == []
    r = dl.tag_conflicts(TAG, [f"p6.demo-{TAG}.triggers"], False)
    assert r == [f"topic p6.demo-{TAG}.triggers exists"]
    assert dl.tag_conflicts(TAG, [], True) == [f"/spike/demo/{TAG} exists in HDFS"]
    assert len(dl.tag_conflicts(TAG, [f"p6.demo-{TAG}.waveform.chunks"], True, True)) == 3


def test_the_live_part_is_refused_while_hiveserver2_or_the_metastore_runs():
    assert dl.hive_running("seismic-namenode-1\nseismic-kafka-1\nflamboyant_visvesvaraya\n") == ""
    m = dl.hive_running("seismic-kafka-1\nseismic-hiveserver2-1\n")
    assert "seismic-hiveserver2-1" in m and "compose.ps1 stop hiveserver2 metastore" in m
    assert "seismic-metastore-1" in dl.hive_running("seismic-metastore-1")


def test_the_hive_part_is_refused_while_a_container_of_a_demo_run_runs():
    text = "\n".join([
        "seismic-kafka-1|apache/kafka:3.9.0|/etc/kafka/docker/run",
        "seismic-hiveserver2-1|apache/hive:4.0.1|sh -c /entrypoint.sh",
        "eager_bose|python:3.12-slim|python x.py",
        "jolly_hopper|seismic-replay:1|python /work/src/replay/run_producer.py waveform p6.p8g-a.waveform.chunks",
    ])
    assert dl.demo_jobs(text) == []
    jobs = dl.demo_jobs(text + "\n" + "\n".join([
        f"seismic-uc1-demo-{TAG}|seismic-spark:4.0.2|/opt/spark/bin/spark-submit",
        f"seismic-uc4-demo-{TAG}|seismic-spark:4.0.2|/opt/spark/bin/spark-submit",
        f"seismic-demoview-{TAG}|seismic-replay:1|python /s/demo_follow.py",
        f"brave_curie|seismic-replay:1|python /work/src/replay/run_producer.py catalog p6.demo-{TAG}.catalog.feed --bootstrap kafka:19092"]))
    assert jobs == [f"seismic-uc1-demo-{TAG}", f"seismic-uc4-demo-{TAG}", f"seismic-demoview-{TAG}", "brave_curie"]


# ---------------------------------------------------------------------------------------------------- the live view
def test_the_warm_up_is_said_then_the_countdown_to_real_time_then_the_replay_clock_and_the_end():
    v = dl.View(WZ)
    lines = v.tick(WZ - 30_000)
    assert len(lines) == 2 and "WARM-UP" in lines[0] and "warm-up: 2 minutes of data (03:17:00 to 03:19:00 UTC) sent at once" in lines[0]
    assert "no latency is shown for warm-up rows" in lines[0]
    assert "COUNTDOWN" in lines[1] and "real time from 03:19:00 UTC in  30 s" in lines[1]
    assert v.tick(WZ - 29_500) == [] and v.tick(WZ - 25_000) == []
    assert "in  20 s" in v.tick(WZ - 20_000)[0]
    assert "in   5 s" in v.tick(WZ - 5_000)[0] and "in   4 s" in v.tick(WZ - 4_000)[0]
    first = v.tick(WZ)
    assert len(first) == 1 and "REPLAY" in first[0] and "03:19:00 UTC  real time from 03:19:00 (speed 1)" in first[0]
    assert v.tick(WZ + 1_000) == []
    assert "03:19:15 UTC" in v.tick(WZ + 15_000)[0]
    at_origin = v.tick(wall(O))
    assert [l for l in at_origin if "03:19:45" in l] and [l for l in at_origin if "catalog reference: origin time of the M7.1 (not computed by the system)" in l]
    rest = v.tick(WZ + 180_000)
    assert "end of the window" in rest[-1] and "03:22:00 UTC" in rest[-1]
    assert v.tick(WZ + 200_000) == []                                     # every mark once


def test_a_trigger_line_shows_station_kind_and_data_time_and_its_lag_on_screen_once():
    v = dl.View(WZ)
    t = O + 938
    lines = v.on_follow(trig("CI.CLC..HHZ", "TRIGGER_ON", t), wall(t) + 2_345)
    assert len(lines) == 1
    assert re.search(r"TRIGGER\s+CLC\s+ON\s+03:19:53\.97 UTC\s+peak ratio\s+5\.0  0\.94 s after the M7\.1 origin \(catalog\)\s+on screen 2\.3 s after its data time \(Kafka\)", lines[0]), lines[0]
    assert v.on_follow(trig("CI.CLC..HHZ", "TRIGGER_ON", t), wall(t) + 9_000) == []          # the same trigger again: no line
    assert "OFF" in v.on_follow(trig("CI.CLC..HHZ", "TRIGGER_OFF", t + 17_000), wall(t + 17_000) + 1_000)[0]
    assert v.on_follow({"kind": "msg", "value": {"type": "end_of_input"}}, WZ) == []
    assert v.first["first_trigger"]["seed_id"] == "CI.CLC..HHZ" and v.first["first_trigger"]["event_ms"] == t


def test_candidate_and_magnitude_lines_say_they_were_polled_and_never_show_a_catalog_magnitude():
    v = dl.View(WZ)
    ft = O + 938
    emitted = wall(O) + 18_600
    shown = wall(O) + 27_400
    tables = {"candidates_avro": [cand("08e5e2fabc81b5b5", "PRELIMINARY", ft, 3)], "predictions_avro": [pred("08e5e2fabc81b5b5", 4.759, ft, emitted)]}
    lines = v.on_tables(tables, shown)
    assert len(lines) == 2
    assert re.search(r"CANDIDATE\s+08e5e2fa  first trigger 03:19:53\.97 UTC  3 stations  PRELIMINARY\s+first trigger 0\.94 s after the M7\.1 origin \(catalog\)  on screen 26 s after the first trigger \(HDFS poll\)", lines[0]), lines[0]
    m = lines[1]
    assert "MAGNITUDE" in m and "M 4.8 predicted by the system (model eew_magnitude v1)" in m and "ALERT" in m
    assert "emitted 18.6 s after the M7.1 origin (catalog time), on screen 27 s after (HDFS poll)" in m
    assert "7.1 " not in m.replace("M7.1 origin", "") and "M 7" not in m                       # the catalog magnitude is never printed as a value
    assert v.on_tables(tables, shown + 10_000) == []                                         # nothing new
    later = v.on_tables({"candidates_avro": tables["candidates_avro"] + [cand("08e5e2fabc81b5b5", "PENDING_VALIDATION", ft, 5)]}, shown + 20_000)
    assert len(later) == 1 and "5 stations  PENDING_VALIDATION" in later[0]
    assert v.first["m71_candidate"]["candidate_id"] == "08e5e2fabc81b5b5" and v.first["m71_magnitude"]["emitted_after_ref_ms"] == 18_600


def test_a_poll_never_claims_a_better_latency_than_the_time_the_line_reached_the_screen():
    v = dl.View(WZ)
    ev = O + 120_000                                                                         # an aftershock candidate: not the M7.1
    emitted = wall(ev) + 9_000
    line = v.on_tables({"predictions_avro": [pred("aaaaaaaabbbbbbbb", 4.2, ev, emitted, alerted=False)]}, wall(ev) + 21_000)[0]
    assert "emitted 9.0 s after its first trigger, on screen 21 s after (HDFS poll)" in line and "M7.1" not in line and "ALERT" not in line
    info = v.first["first_magnitude"]
    assert info["on_screen_after_ref_ms"] >= info["emitted_after_ref_ms"]


# ---------------------------------------------------------------------------------------------------- the dump of the output files
def avro_bytes(schema, rows):
    b = io.BytesIO()
    fastavro.writer(b, fastavro.parse_schema(schema), rows, codec="deflate")
    return b.getvalue()


def tar_dump(files: dict, noise="get: `/spike/demo/x/out/live/predictions_avro': No such file or directory") -> str:
    b = io.BytesIO()
    with tarfile.open(fileobj=b, mode="w") as tf:
        for name, data in files.items():
            ti = tarfile.TarInfo(name)
            ti.size = len(data)
            tf.addfile(ti, io.BytesIO(data))
    return f"{noise}\nTAR\n{base64.b64encode(b.getvalue()).decode()}\n"


def contract_schema(table):
    with open(os.path.join(ROOT, "course-assets-v1", "contract", "avro", f"{table}.avsc"), encoding="utf-8") as f:
        return json.load(f)


def test_the_dump_is_decoded_with_the_partition_values_and_the_crc_files_are_skipped():
    c = cand("08e5e2fabc81b5b5", "PRELIMINARY", O + 938, 3)
    row = {k: v for k, v in c.items() if k not in ("rule_version", "dt")}
    data = avro_bytes(contract_schema("candidates_avro"), [row])
    text = tar_dump({"./candidates_avro/rule_version=v1/dt=2019-07-06/part-demo-x-b000012.avro": data,
                     "./candidates_avro/rule_version=v1/dt=2019-07-06/.part-demo-x-b000012.avro.crc": b"crc"})
    t = dl.decode_dump(text)
    assert list(t) == ["candidates_avro"] and len(t["candidates_avro"]) == 1
    r = t["candidates_avro"][0]
    assert r["rule_version"] == "v1" and r["dt"] == "2019-07-06" and r["_file"] == "part-demo-x-b000012.avro" and r["stations"] == c["stations"]
    assert dl.decode_dump("no tar here\n") is None and dl.decode_dump("TAR\n\n") == {}


# ---------------------------------------------------------------------------------------------------- the summary
def run_tables(stations=dl.DEV_STATIONS, with_pred=True):
    trig_rows = [{"run_id": "r", "trigger_id": f"CI.{s}..HHZ|TRIGGER_ON|{O + 900 + i * 1000}", "seed_id": f"CI.{s}..HHZ", "kind": "TRIGGER_ON",
                  "trigger_event_ms": O + 900 + i * 1000, "peak_ratio": 6.0, "emitted_wall_ms": 1} for i, s in enumerate(stations)]
    trig_rows += [dict(r, kind="TRIGGER_OFF", trigger_event_ms=r["trigger_event_ms"] + 20_000) for r in trig_rows]
    ft = O + 900
    t = {"triggers_avro": trig_rows, "candidates_avro": [cand("c1", "PRELIMINARY", ft, 3), cand("c1", "PENDING_VALIDATION", ft, 5)],
         "station_health_avro": [], "candidate_transitions_avro": []}
    if with_pred:
        t["predictions_avro"] = [pred("c1", 4.7, ft, 0)]
    return t


def test_the_summary_counts_and_checks_the_m71_from_all_five_stations():
    s = dl.summarize(run_tables(), TAG, f"demo-{TAG}")
    assert s["m71_ok"] and s["triggers"]["rows"] == 10 and s["triggers"]["on"] == 5 and s["m71"]["stations_with_on_trigger"] == sorted(dl.DEV_STATIONS)
    assert s["triggers"]["first_on"]["station"] == "CLC" and s["triggers"]["first_on"]["after_m71_origin_s"] == 0.9
    assert s["candidates"][0]["states"] == ["PRELIMINARY", "PENDING_VALIDATION"] and s["candidates"][0]["max_stations"] == 5
    assert s["m71"]["predictions"] == [{"candidate_id": "c1", "prediction": 4.7, "alerted": True}] and s["counts"]["triggers_avro"] == 10
    text = "\n".join(dl.summary_lines(s))
    assert f"tag {TAG}, run id demo-{TAG}" in text and "M7.1: ON triggers from 5 of 5 stations" in text and "M7.1 check (5 stations, a candidate starting after the origin, its prediction): OK" in text and "M7.1 prediction M 4.70 (system), next to 4.76 of run p6-lat-m71-a" in text
    assert "no catalog match in the window" in text
    assert not dl.summarize(run_tables(stations=dl.DEV_STATIONS[:4]), TAG, "r")["m71_ok"]
    assert not dl.summarize(run_tables(with_pred=False), TAG, "r")["m71_ok"]


# ---------------------------------------------------------------------------------------------------- Hive: sql/demo.sql and the guard
def rendered():
    with open(dl.SQL_FILE, encoding="utf-8") as f:
        return dl.sections(dl.render(f.read(), TAG))


def test_demo_sql_passes_the_guard_and_points_only_at_the_demo_folder_of_the_tag():
    secs = rendered()
    assert [s[1] for s in secs] == ["ddl", "counts", "triggers", "candidates", "magnitude", "evidence"]
    for kind, name, title, body in secs:
        assert dl.guard(body) == [], (name, dl.guard(body))
        assert "{{" not in body
        if kind == "query":
            assert title and all(dl.statements(body)[0].upper().startswith(("SELECT", "WITH")) for _ in [0])
    ddl = secs[0][3]
    locs = re.findall(r"LOCATION '([^']+)'", ddl)
    assert len(locs) == 5 and all(l.startswith(f"/spike/demo/{TAG}/out/") for l in locs) and "/seismic" not in ddl
    created = re.findall(r"CREATE EXTERNAL TABLE (\S+)", ddl)
    assert sorted(created) == sorted(f"demo.{t}" for t in dl.DEMO_TABLES)
    assert ddl.count("'external.table.purge'='false'") == 5 and "CREATE TABLE" not in ddl.replace("CREATE EXTERNAL TABLE", "")
    ev = dict((s[1], s[3]) for s in secs)["evidence"]
    assert dl.EVIDENCE_RUN in ev and str(dl.M71_ORIGIN_MS) in ev and "catalog_event_id" in ev


def test_the_guard_refuses_anything_that_changes_a_table_outside_database_demo():
    assert dl.guard("SELECT count(*) FROM triggers_avro; SHOW TABLES; DESCRIBE FORMATTED candidates_avro") == []
    bad = {
        "DROP TABLE triggers_avro": "outside database demo",
        "DROP TABLE IF EXISTS default.triggers_avro": "outside database demo",
        "MSCK REPAIR TABLE candidates_avro": "outside database demo",
        "ALTER TABLE predictions_avro SET LOCATION '/x'": "outside database demo",
        "CREATE EXTERNAL TABLE spike.x (a INT) LOCATION '/x'": "outside database demo",
        "CREATE TABLE demo.x (a INT)": "not allowed",
        "DROP DATABASE demo CASCADE": "not allowed",
        "INSERT INTO demo.triggers_avro SELECT * FROM triggers_avro": "not allowed",
        "CREATE DATABASE other": "not demo",
        "USE default": "not allowed",
        "CREATE EXTERNAL TABLE demo.x (a INT) LOCATION '/x' TBLPROPERTIES ('external.table.purge'='true')": "purges files",
    }
    for sql, why in bad.items():
        p = dl.guard(sql)
        assert p and any(why in x for x in p), (sql, p)


def test_an_existing_demo_table_must_be_external_and_keep_its_files():
    ok = "Table Type:         \tEXTERNAL_TABLE      \t\n\texternal.table.purge\tfalse               \n"
    assert dl.check_external(ok) == ""
    assert dl.check_external("Table Type:  \tMANAGED_TABLE\t\n") == "not an external table"
    assert dl.check_external("Table Type: \tEXTERNAL_TABLE\t\n\texternal.table.purge\ttrue   \n") == "external.table.purge is true"


def test_hive_counts_must_equal_the_rows_read_from_the_files():
    files = {"triggers_avro": 10, "candidates_avro": 2, "station_health_avro": 15, "predictions_avro": 1, "candidate_transitions_avro": 2}
    tsv = "demo_table\tn\n" + "\n".join(f"{t}\t{n}" for t, n in files.items())
    assert dl.hive_counts(tsv, files)["equal"]
    r = dl.hive_counts(tsv.replace("predictions_avro\t1", "predictions_avro\t0"), files)
    assert not r["equal"] and [x["table"] for x in r["rows"] if not x["equal"]] == ["predictions_avro"]
    assert not dl.hive_counts("demo_table\tn\n", files)["equal"]


# ---------------------------------------------------------------------------------------------------- two runs
def test_two_runs_are_compared_without_the_run_id_and_the_wall_clock_fields_and_differences_are_listed():
    a = run_tables()
    b = json.loads(json.dumps(a))
    for t, rows in b.items():
        for r in rows:
            r["run_id"] = "demo-other"
            r["_file"] = "part-demo-other-b000099.avro"
            for f in ("emitted_wall_ms", "third_chunk_arrival_wall_ms", "ready_wall_ms", "mean_delay_ms"):
                if f in r:
                    r[f] = 123
    r = dl.compare(a, b)
    assert r["same"] and r["tables"]["triggers_avro"]["rows_a"] == 10
    assert r["excluded_fields"]["predictions_avro"] == ["run_id", "third_chunk_arrival_wall_ms", "ready_wall_ms", "emitted_wall_ms", "_file"]
    assert r["excluded_fields"]["candidates_avro"] == ["run_id", "_file"]
    b["predictions_avro"][0]["prediction"] = 4.8
    r = dl.compare(a, b)
    assert not r["same"] and len(r["tables"]["predictions_avro"]["only_a"]) == 1 and '"prediction": 4.8' in r["tables"]["predictions_avro"]["only_b"][0]


def test_the_latest_completed_run_is_found_by_its_summary(tmp_path):
    for tag, done in (("20261222-190500", True), ("20261222-200000", False), ("20261222-180000", True)):
        (tmp_path / f"demo_{tag}_summary.json").write_text(json.dumps({"completed": done}), encoding="utf-8")
    (tmp_path / "demo_20261222-190500_hive_summary.json").write_text("{}", encoding="utf-8")
    assert dl.latest(str(tmp_path)) == "20261222-190500"
    assert dl.latest(str(tmp_path / "missing")) == ""


def test_the_command_line_names_and_refusals_exit_codes(tmp_path):
    cmd = [sys.executable, "-B", os.path.join(ROOT, "scripts", "demo_lib.py")]
    n = json.loads(subprocess.run(cmd + ["names"], capture_output=True, text=True).stdout)
    assert dl.TAG_RE.match(n["tag"]) and n["wave"].startswith("p6.demo-")
    assert json.loads(subprocess.run(cmd + ["names", "--tag", TAG], capture_output=True, text=True).stdout)["run_id"] == f"demo-{TAG}"
    f = tmp_path / "x.txt"
    f.write_text("seismic-kafka-1\nseismic-hiveserver2-1\n", encoding="utf-8")
    assert subprocess.run(cmd + ["hive-running", "--text", str(f)], capture_output=True, text=True).returncode == 1
    f.write_text("seismic-kafka-1\n", encoding="utf-8")
    assert subprocess.run(cmd + ["hive-running", "--text", str(f)], capture_output=True, text=True).returncode == 0
    f.write_text(f"p6.demo-{TAG}.triggers\n", encoding="utf-8")
    assert subprocess.run(cmd + ["check-tag", "--tag", TAG, "--topics", str(f), "--hdfs-exists", "0"], capture_output=True, text=True).returncode == 1
    out = subprocess.run(cmd + ["render", "--tag", TAG, "--dir", str(tmp_path)], capture_output=True, text=True)
    assert out.returncode == 0 and len(json.loads(out.stdout)["files"]) == 6


# ---------------------------------------------------------------------------------------------------- the scripts
@pytest.mark.parametrize("name", ["demo-run.ps1", "demo-hive.ps1"])
def test_the_scripts_parse(name):
    cmd = "$e=$null; [void][System.Management.Automation.Language.Parser]::ParseFile('%s',[ref]$null,[ref]$e); $e.Count" % os.path.join(ROOT, "scripts", name)
    out = subprocess.run(["powershell", "-NoProfile", "-Command", cmd], capture_output=True, text=True, timeout=120)
    assert out.stdout.strip() == "0", out.stdout + out.stderr


def test_demo_run_starts_without_hive_and_starts_the_producers_only_after_both_jobs_are_ready():
    c = code("demo-run.ps1")
    assert "\"$PSScriptRoot\\demo-start.ps1\" @('-NoHive'" in c and "Hive-Refusal 'before'" in c and "Hive-Refusal 'after'" in c
    assert not re.search(r"compose\.ps1\"?\s+(down|up|stop|restart|rm)", c) and "docker desktop" not in c.lower() and "demo-stop.ps1\"" not in c
    i_topics = c.index("New-Topic $N.wave 12")
    i_jobs = c.index("Start-Spark $N.uc1")
    i_ready = c.index("JOBS READY")
    i_prod = c.index("'run_producer', 'waveform'")
    i_cat = c.index("'run_producer', 'catalog'")
    assert i_topics < i_jobs < i_ready < i_prod < i_cat
    assert "'--start', $ws, '--align-at', $al, '--end', $we" in c and "'--align-at', $al, '--pace-until', $we" in c   # warm-up 03:17-03:19 at once, then real time
    assert "$ws = $N.window[0]; $al = $N.window[1]; $we = $N.window[2]" in c and "AddHours(-2)" in c
    assert c.count("'--wall-zero', \"$wallZero\"") == 4 and "'warmup', '--tag', $tag, '--wall-zero', \"$wallZero\"" in c and c.index("'view', '--wall-zero', \"$wallZero\"") > i_cat and "$wallZero = [long]([DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()) + 1000L * $LeadSeconds" in c
    assert c.count("'--live-trigger-seconds', '1'") == 2 and "'--uc4-features'" in c and "eew_magnitude.v1.json" in c
    assert "New-Topic $N.catalog 1" in c and "New-Topic $N.triggers 1" in c and not re.search(r"seis\.(waveform|catalog)", c)


def test_a_guard_of_demo_run_stops_only_the_containers_of_this_run():
    c = code("demo-run.ps1")
    stop = c[c.index("function Stop-All"):c.index("function Poll-Step")]
    assert "$own = @($N.uc1, $N.uc4, $N.follow)" in stop and "@('kill', $c)" in stop and "My-Replay" in stop
    assert "compose.ps1" not in stop and "demo-stop.ps1\"" not in stop and "exit 1" in stop and "'rm'" not in stop and "'-v'" not in stop
    assert "p6.demo-$tag." in c[c.index("function My-Replay"):c.index("function Stop-All")]
    for guard in ("UC1 memory guard", "stack guard", "power watchdog", "Get-CFreeVerdict", "Get-CDropVerdict", "OutOfMemoryError", "'--filter', 'event=oom'", "a service restarted"):
        assert guard in c, guard
    assert "[double]$MinFreeGB = 4" in c and "[double]$Uc1LimitMiB = 1900" in c and "[double]$StackLimitMiB = 5632" in c


def test_demo_run_stops_both_jobs_gracefully_after_everything_is_consumed():
    c = code("demo-run.ps1")
    i1 = c.index("(Consumed \"$log`_uc1_out.txt\") -ge $total")
    i2 = c.index("@('exec', $N.uc1, 'touch', '/tmp/stop')")
    i3 = c.index("@('feed_uc2', '--topic', $N.triggers, '--end-of-input')")
    i4 = c.index("(Consumed \"$log`_uc4_out.txt\") -ge $target")
    i5 = c.index("@('exec', $N.uc4, 'touch', '/tmp/stop')")
    assert i1 < i2 < i3 < i4 < i5 and "'kill'" not in c[i1:i5] and "Stop-ProcessTree" not in c[i1:i5]


def test_the_view_reads_only_and_the_follower_writes_to_no_topic():
    f = ps("demo_follow.py")
    assert "Producer" not in f.replace("Producer, TopicPartition", "") and "commit" not in f.replace('"enable.auto.commit": False', "").replace("commits nothing", "")
    assert 'startswith("p6.demo-")' in f and "produce(" not in f
    c = code("demo-run.ps1")
    assert "'--network', 'seismic_default', '--memory', '256m'" in c and "'-v', \"$root\\scripts:/s:ro\"" in c
    poll = c[c.index("function Poll-Step"):c.index("function Last-Stats")]
    assert "hdfs dfs -get" in poll and "-put" not in poll and "-rm" not in poll and "/seismic" not in poll


def test_demo_hive_refuses_demo_jobs_then_starts_hive_and_runs_only_guarded_sql():
    c = code("demo-hive.ps1")
    i_jobs = c.index("'demo-jobs'")
    i_start = c.index("\"$PSScriptRoot\\demo-start.ps1\" @('-ResultsFile'")
    i_render = c.index("'render'")
    i_ext = c.index("'external'")
    i_ddl = c.index("$hive @('-File', $ddl.file)")
    assert i_jobs < i_start < i_render < i_ext < i_ddl
    assert "-NoHive" not in c and "/seismic" not in c and not re.search(r"compose\.ps1\"?\s+(down|up|stop|restart|rm)", c)
    assert "SQL> $l" in c and "'hive-counts'" in c
    queries = re.findall(r"\$hive @\('-Query', ([^)]*)\)", c)                            # SHOW DATABASES, SHOW TABLES, DESCRIBE FORMATTED: reads only
    assert len(queries) == 3 and all(re.match(r"[\"'](SHOW|DESCRIBE) ", q) for q in queries), queries


# ---------------------------------------------------------------------------------------------------- every phase ends by itself
SCRIPTS = ["demo-run.ps1", "demo-hive.ps1"]


@pytest.mark.parametrize("name", SCRIPTS)
def test_no_external_call_of_the_demo_scripts_is_unbounded(name):
    c = code(name)
    # docker, python, git and the wrapper scripts only through Invoke-Native / Invoke-Bounded (Nat, Ps1), which stop a call when its time is up
    for pat in (r"&\s*docker\b", r"&\s*\$py\b", r"&\s*git\b", r"&\s*\$hdfs\b", r"&\s*\$hive\b", r"&\s*\"\$PSScriptRoot", r"&\s*\(Join-Path"):
        assert not re.search(pat, c), (name, pat)
    # every loop has a time limit; Wait-Until is always given one; a process is only awaited with a limit
    for m in re.finditer(r"while \((.*)\) \{", c):
        body = c[m.start():m.start() + 1500]
        assert "TotalSeconds" in m.group(1) or re.search(r"TotalSeconds\)? -gt", body), (name, m.group(0))
    for m in re.finditer(r"Wait-Until \{.*\} (\S+) '", c):
        assert re.fullmatch(r"\d+|\$\w+", m.group(1)), m.group(0)
    assert "WaitForExit()" not in c and "Wait-Job" not in c
    # a timeout becomes a clear message and exit code 1
    stop = "Stop-All" if name == "demo-run.ps1" else "Fail"
    for fn in ("Nat", "Ps1"):
        body = c[c.index(f"function {fn}("):]
        body = body[:body.index("\n}")]
        assert f"if ($r.TimedOut) {{ {stop} \"TIMEOUT after $sec s: $what" in body, (name, fn)
    assert ". (Join-Path $PSScriptRoot 'demo_bounded.ps1')" in c


def test_a_call_that_does_not_end_is_stopped_with_exit_124_and_arguments_pass_unchanged(tmp_path):
    slow = tmp_path / "slow.ps1"
    slow.write_text('param([int]$s, [string]$m) Write-Output "start $m"; Start-Sleep $s; Write-Output done; exit 3\n', encoding="ascii")
    lib = os.path.join(ROOT, "scripts", "demo_bounded.ps1")
    script = (f". '{lib}'\n"
              "$a = Invoke-Native -Exe powershell -Arguments @('-NoProfile', '-Command', 'Start-Sleep 60') -TimeoutSec 2\n"
              f"$b = Invoke-Bounded -Command '{slow}' -Arguments @('-s', '60', '-m', 'x') -TimeoutSec 3\n"
              f"$c = Invoke-Bounded -Command '{slow}' -Arguments @('-s', '0', '-m', \"a 'b' `$x\") -TimeoutSec 60\n"
              f"$d = Invoke-Native -Exe '{sys.executable}' -Arguments @('-c', 'import sys; print(sys.argv[1:])', 'a b', '', 'c\"d', 'e\\') -TimeoutSec 60\n"
              "[pscustomobject]@{ a = $a.Exit; at = $a.TimedOut; as = $a.Seconds; b = $b.Exit; bt = $b.TimedOut; bs = $b.Seconds; bl = $b.Lines -join '|';"
              " c = $c.Exit; ct = $c.TimedOut; cl = $c.Lines -join '|'; d = $d.Lines -join '' } | ConvertTo-Json -Compress\n")
    f = tmp_path / "t.ps1"
    f.write_text(script, encoding="utf-8-sig")
    out = subprocess.run(["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(f)], capture_output=True, text=True, timeout=180, cwd=ROOT)
    r = json.loads(out.stdout.strip().splitlines()[-1])
    assert r["a"] == 124 and r["at"] is True and r["as"] < 15, r                         # a native call: killed when its time is up
    assert r["b"] == 124 and r["bt"] is True and r["bs"] < 15 and r["bl"] == "start x", r  # a script: its output so far is kept
    assert r["c"] == 3 and r["ct"] is False and r["cl"] == "start a 'b' $x|done", r      # the exit code of a script; a value is never parsed as code
    assert r["d"] == "['a b', '', 'c\"d', 'e\\\\']", r                                   # native quoting: blanks, empty, quote, trailing backslash


def test_the_power_watchdog_measures_only_between_two_polls_of_one_wait():
    c = code("demo-run.ps1")
    wu = c[c.index("function Wait-Until"):c.index("function Start-Spark")]
    assert wu.index("Reset-Watchdog") < wu.index("while (")
    assert "function Reset-Watchdog { $script:last = Get-Date }" in c
    loop = c.index("while (-not ($script:pw.HasExited -and $script:pc.HasExited))")
    assert c.rindex("Reset-Watchdog", 0, loop) > c.index("$tFirst = $null")
    # every guarded wait is either Wait-Until or the producer loop: Guard-Tick is called nowhere else
    calls = [m.start() for m in re.finditer(r"Guard-Tick '", c)] + [m.start() for m in re.finditer(r"Guard-Tick \$what", c)]
    assert len(calls) == 2


def test_stop_all_stops_the_host_processes_and_checks_the_names_again_until_nothing_of_the_run_is_left():
    c = code("demo-run.ps1")
    stop = c[c.index("function Stop-All"):c.index("function Poll-Step")]
    assert "$hosts = @($script:job1, $script:job2, $script:pw, $script:pc" in stop
    assert "-gt 90) { foreach ($p in $alive) { Stop-ProcessTree $p.Id" in stop and "if (-not $targets.Count -and -not $alive.Count) { break }" in stop
    assert "if ($script:stopping) { exit 1 }" in stop and "containers_left" in stop
    # Stop-All must never call a helper that can call Stop-All again
    assert "Nat " not in stop and "Ps1 " not in stop and "Topics" not in stop


@pytest.mark.parametrize("name", SCRIPTS)
def test_no_variable_is_spelled_in_two_cases(name):
    # PowerShell variables are case-insensitive: $n in a loop overwrote $N (the names of the run) in rehearsal 1
    spell = {}
    for v in re.findall(r"\$(?:script:|global:)?([A-Za-z_][A-Za-z0-9_]*)", code(name)):
        spell.setdefault(v.lower(), set()).add(v)
    clash = {k: s for k, s in spell.items() if len(s) > 1 and k not in ("true", "false", "null")}
    assert not clash, clash


# ---------------------------------------------------------------------------------------------------- warm-up (data 03:17:00, real time from 03:19:00)
def test_warm_up_rows_show_no_latency_and_real_time_rows_do():
    v = dl.View(WZ)
    t = WS - 30_000                                                                          # 03:18:30: sent at once with the warm-up
    line = v.on_follow(trig("CI.SLA..HHZ", "TRIGGER_ON", t), WZ - 20_000)[0]
    assert "warm-up data: no latency" in line and "on screen" not in line and "M7.1" not in line
    lines = v.on_tables({"candidates_avro": [cand("wwwwwwwwwwwwwwww", "PRELIMINARY", t, 3)], "predictions_avro": [pred("wwwwwwwwwwwwwwww", 3.1, t, WZ - 5_000)]}, WZ + 3_000)
    assert all("warm-up data: no latency" in l and "on screen" not in l and "emitted" not in l for l in lines) and len(lines) == 2
    assert v.first["first_magnitude"]["warm_up"] is True and "emitted_after_ref_ms" not in v.first["first_magnitude"]
    assert "on screen" in v.on_follow(trig("CI.CLC..HHZ", "TRIGGER_ON", O + 938), wall(O + 938) + 1_000)[0]


def test_a_candidate_that_starts_before_the_m71_is_shown_as_such_and_is_not_the_m71_candidate():
    # the rows of rehearsal 2 (start 03:19:00): CLC ON 9.582 s before the origin opened the candidate, the M7.1 triggers joined it
    v = dl.View(WZ)
    early = O - 9_582
    line = v.on_follow(trig("CI.CLC..HHZ", "TRIGGER_ON", early), wall(early) + 1_500)[0]
    assert "9.58 s BEFORE the M7.1 origin (catalog)" in line
    lines = v.on_tables({"candidates_avro": [cand("e318c8183b8f4ee4", "PRELIMINARY", early, 3)],
                         "predictions_avro": [pred("e318c8183b8f4ee4", 4.118, early, wall(early) + 24_700)]}, wall(early) + 31_000)
    assert "first trigger 9.58 s BEFORE the M7.1 origin (catalog)" in lines[0] and "after the M7.1 origin" not in lines[0]
    assert "emitted 24.7 s after its first trigger" in lines[1] and "M 4.1 predicted by the system" in lines[1]
    assert "m71_candidate" not in v.first and "m71_magnitude" not in v.first
    t = run_tables()
    t["candidates_avro"] = [cand("e318c8183b8f4ee4", "PRELIMINARY", early, 3)]
    t["predictions_avro"] = [pred("e318c8183b8f4ee4", 4.118, early, 0)]
    s = dl.summarize(t, TAG, "r")
    assert not s["m71_ok"] and s["m71"]["stations_with_on_trigger"] == sorted(dl.DEV_STATIONS)
    assert "BEFORE the M7.1 origin" in "\n".join(dl.summary_lines(s)) and "NOT MET" in "\n".join(dl.summary_lines(s))


TOPICS = {"wave": "W", "catalog": "C", "triggers": "T"}


def off(t_ms, wave, cat, trg):
    return {"kind": "offsets", "t_ms": t_ms, "partitions": {"wave": wave, "catalog": cat, "triggers": trg}}


def test_the_warm_up_is_read_by_uc1_then_by_the_uc2_uc4_job_and_the_time_is_checked_against_the_m71():
    w = {"0": 100, "1": 90}
    recs = [off(WZ - 6_000, w, {"0": 400}, {"0": 0}), off(WZ - 3_000, w, {"0": 400}, {"0": 0}), off(WZ - 1_500, w, {"0": 400}, {"0": 5})]
    s = dl.warmup_step({}, recs, {}, {}, WZ - 500, WZ, TOPICS)
    assert s["phase"] == "targets"                                                           # decided only from the wall zero on
    s = dl.warmup_step(s, recs, {"W": {"0": 100, "1": 89}}, {}, WZ + 1_000, WZ, TOPICS)
    assert s["phase"] == "uc1" and s["stable"] and s["warmup_messages"] == {"wave": 190, "catalog": 400}
    s = dl.warmup_step(s, recs, {"W": {"0": 100, "1": 95}}, {}, WZ + 3_000, WZ, TOPICS)
    assert s["phase"] == "triggers" and s["uc1_wall_ms"] == WZ + 3_000                       # no follower record after it yet
    recs.append(off(WZ + 4_000, {"0": 110, "1": 99}, {"0": 401}, {"0": 240}))
    s = dl.warmup_step(s, recs, {"W": {"0": 110, "1": 99}}, {"T": {"0": 200}, "C": {"0": 401}}, WZ + 5_000, WZ, TOPICS)
    assert s["phase"] == "uc4" and s["triggers_target"] == {"0": 240}
    s = dl.warmup_step(s, recs, {}, {"T": {"0": 241}, "C": {"0": 401}}, WZ + 9_000, WZ, TOPICS)
    assert s["phase"] == "done" and s["consumed_wall_ms"] == WZ + 9_000 and s["before_m71"] and s["before_m71_wall_s"] == 44.0
    late = dl.warmup_step(dict(s, phase="uc4"), recs, {}, {"T": {"0": 241}, "C": {"0": 401}}, WZ + 60_000, WZ, TOPICS)
    assert late["before_m71"] is False and late["before_m71_wall_s"] == -7.0
    assert dl.warmup_step({}, [], {}, {}, WZ, WZ, TOPICS)["phase"] == "failed"
    v = dl.View(WZ)
    line = v.on_warmup(s, WZ + 9_500)[0]
    assert "warm-up read by both jobs" in line and "44.0 s before the M7.1 data reaches them" in line and v.on_warmup(s, WZ + 10_000) == []


def test_the_last_batch_end_is_read_from_the_launch_log_line():
    line = ('BATCH {"batch": 89, "rows": 1, "watermark": null, "ts": "2026-12-22T19:44:58.000Z", "ms": 1919, '
            '"start": "{\\"T\\":{\\"0\\":1062},\\"C\\":{\\"0\\":419}}", "end": "{\\"T\\":{\\"0\\":1063},\\"C\\":{\\"0\\":419}}"}')
    assert dl.last_batch_end(["QUERY_STARTED x", line, "PROGRESS y"]) == {"T": {"0": 1063}, "C": {"0": 419}}
    assert dl.last_batch_end(["nothing"]) == {} and dl.covers({"0": 5}, {"0": 5}) and not dl.covers({}, {"0": 1})


def test_the_trigger_rows_from_the_origin_are_compared_with_8g_apart_from_run_id_and_wall_clock(tmp_path):
    schema = contract_schema("triggers_avro")

    def row(run, seed, kind, ms, ratio, wall_ms):
        return {"run_id": run, "trigger_id": f"{seed}|{kind}|{ms}", "seed_id": seed, "kind": kind, "trigger_event_ms": ms, "peak_ratio": ratio, "emitted_wall_ms": wall_ms}
    ref_rows = [row("p8g-a", "CI.CLC..HHZ", "TRIGGER_ON", O + 938, 4.788019, 1), row("p8g-a", "CI.CLC..HHZ", "TRIGGER_OFF", O + 17_698, 28.33, 2)]
    ref = "FILE /spike/phase8/p8g-a/out/live/triggers_avro/rule_version=v1/dt=2019-07-06/part-p8g-a-b000017.avro\n" + \
          base64.b64encode(avro_bytes(schema, ref_rows)).decode() + "\n"
    assert dl.load_file_dump(ref) == ref_rows
    demo = [dict(r, run_id="demo-x", emitted_wall_ms=99) for r in ref_rows] + [row("demo-x", "CI.CLC..HHZ", "TRIGGER_ON", O - 9_582, 4.07, 3)]
    r = dl.compare_triggers_from_origin(demo, ref_rows)
    assert r["same"] and r["rows_demo"] == 2 and r["excluded_fields"] == ["run_id", "emitted_wall_ms"]          # the warm-up row before the origin is not compared
    r = dl.compare_triggers_from_origin([dict(demo[0], trigger_event_ms=O + 658, trigger_id="CI.CLC..HHZ|TRIGGER_ON|1562383193698"), demo[1]], ref_rows)
    assert not r["same"] and len(r["only_demo"]) == 1 and len(r["only_ref"]) == 1 and "1562383193698" in r["only_demo"][0]
    # the committed reference is written from the dumps of both runs (equal from the origin on), one readable line per row
    rb = tmp_path / "ref_b.txt"
    rb.write_text(ref.replace("p8g-a", "p8g-b"), encoding="ascii")
    ra = tmp_path / "ref_a.txt"
    ra.write_text(ref, encoding="ascii")
    rf = tmp_path / "ref.json"
    out = subprocess.run([sys.executable, "-B", os.path.join(ROOT, "scripts", "demo_lib.py"), "make-ref-8g", "--dump", str(ra), "--dump", str(rb), "--out", str(rf)],
                         capture_output=True, text=True)
    assert out.returncode == 0 and "2 rows written" in out.stdout, out.stdout + out.stderr
    written = json.loads(rf.read_text(encoding="utf-8"))
    assert written["rows"] == [{k: r[k] for k in dl.REF_FIELDS} for r in ref_rows] and written["excluded_fields"] == ["run_id", "emitted_wall_ms"]
    assert rf.read_text(encoding="utf-8").count('\n  {"trigger_id"') == 2
    with pytest.raises(ValueError):
        dl.reference_from_dumps({"a": ref_rows, "b": ref_rows[:1]})
    dump = tmp_path / "final.txt"
    dump.write_text(tar_dump({"./triggers_avro/rule_version=v1/dt=2019-07-06/part-demo-x-b000003.avro": avro_bytes(schema, [{k: v for k, v in d.items()} for d in demo])}), encoding="ascii")
    out = subprocess.run([sys.executable, "-B", os.path.join(ROOT, "scripts", "demo_lib.py"), "compare-8g", "--dump", str(dump), "--out", str(tmp_path / "c.json"), "--ref", str(rf)],
                         capture_output=True, text=True)
    assert out.returncode == 0 and "2 / 2, equal (excluded: run_id, emitted_wall_ms)" in out.stdout, out.stdout + out.stderr
    assert json.loads((tmp_path / "c.json").read_text(encoding="utf-8"))["same"] is True


def test_a_missing_8g_reference_skips_the_comparison_and_the_demo_still_completes(tmp_path):
    dump = tmp_path / "final.txt"
    dump.write_text(tar_dump({}), encoding="ascii")
    out = subprocess.run([sys.executable, "-B", os.path.join(ROOT, "scripts", "demo_lib.py"), "compare-8g", "--dump", str(dump), "--out", str(tmp_path / "c.json"),
                          "--ref", str(tmp_path / "missing.json")], capture_output=True, text=True)
    assert out.returncode == dl.COMPARISON_SKIPPED == 3 and "comparison skipped" in out.stdout, out.stdout + out.stderr
    assert json.loads((tmp_path / "c.json").read_text(encoding="utf-8")) == {"same": None, "skipped": True, "reason": f"reference file {tmp_path / 'missing.json'} missing"}
    run = open(os.path.join(ROOT, "scripts", "demo-run.ps1"), encoding="utf-8").read()
    assert "elseif ($rcCmp -eq 3) { 'skipped' }" in run and "$S.comparison_8g -ne 'different'" in run       # skipped does not block "completed", different does
    assert "triggers_equal_8g -and" not in run


def test_the_committed_8g_reference_has_the_10_trigger_rows_from_the_origin():
    ref = json.load(open(os.path.join(ROOT, dl.REF_8G), encoding="utf-8"))
    rows = ref["rows"]
    assert len(rows) == 10 and all(r["trigger_event_ms"] >= dl.M71_ORIGIN_MS for r in rows)
    assert sorted(r["kind"] for r in rows) == ["TRIGGER_OFF"] * 5 + ["TRIGGER_ON"] * 5
    assert {r["seed_id"].split(".")[1] for r in rows} == {"CLC", "TOW2", "SRT", "JRC2", "SLA"}
    assert all(r["trigger_id"] == f"{r['seed_id']}|{r['kind']}|{r['trigger_event_ms']}" for r in rows)
    assert ref["excluded_fields"] == list(dl.REF_EXCLUDED) and not dl.REF_8G.startswith("out")


# ---------------------------------------------------------------------------------------------------- the Kafka follower, with real message shapes
# messages read from the trigger topic of rehearsal 2 (p6.demo-20261222-223924.triggers, offsets 0, 1, 240, 266)
REAL = [(0, {"type": "progress", "partition": 0, "clock_ms": 1562383141000, "lateness_ms": 1000}),
        (1, {"type": "progress", "partition": 1, "clock_ms": 1562383141000, "lateness_ms": 1000}),
        (240, {"type": "trigger", "seed_id": "CI.CLC..HHZ", "kind": "TRIGGER_ON", "trigger_event_ms": 1562383183458, "peak_ratio": 4.067591939887517, "partition": 3, "emitted_wall_ms": 1797968553510}),
        (266, {"type": "trigger", "seed_id": "CI.CLC..HHZ", "kind": "TRIGGER_OFF", "trigger_event_ms": 1562383188348, "peak_ratio": 16.185693485234754, "partition": 3, "emitted_wall_ms": 1797968559355})]


def uc1_shapes():
    """The keys of each record type as the publisher of src/jobs/uc1_triggers.py builds them (F.struct(F.lit("<type>").alias("type"), ...))."""
    src = open(os.path.join(ROOT, "src", "jobs", "uc1_triggers.py"), encoding="utf-8").read()
    body = src[src.index("def publisher("):src.index("def main(")]
    shapes = {}
    for m in re.finditer(r"F\.struct\(F\.lit\(\"(\w+)\"\)\.alias\(\"type\"\),(.*?)\)\n", body, re.S):
        keys = ["type"]
        for part in re.findall(r'F\.col\("\w+"\)\.alias\("(\w+)"\)|F\.lit\([^)]*\)\.alias\("(\w+)"\)|"(\w+)"', m.group(2)):
            keys.append(next(p for p in part if p))
        shapes[m.group(1)] = keys
    return shapes


class Msg:
    def __init__(self, offset, value):
        self._o, self._v = offset, json.dumps(value).encode()

    def offset(self):
        return self._o

    def value(self):
        return self._v

    def error(self):
        return None


class FakeConsumer:
    def __init__(self, msgs):
        self.msgs, self.calls = list(msgs), 0

    def consume(self, num_messages=1, timeout=-1):
        self.calls += 1
        out, self.msgs = self.msgs[:num_messages], self.msgs[num_messages:]
        return out


def test_the_follower_messages_have_the_shapes_uc1_triggers_publishes():
    shapes = uc1_shapes()
    assert set(shapes) == {"trigger", "progress", "trigger_features"}, shapes
    for _, v in REAL:
        assert list(v) == shapes[v["type"]], (v["type"], list(v), shapes[v["type"]])


def test_the_follower_drains_hundreds_of_progress_records_and_writes_every_trigger_at_once():
    import demo_follow as df
    shapes = uc1_shapes()
    feature = {k: 1 for k in shapes["trigger_features"]} | {"type": "trigger_features", "seed_id": "CI.CLC..HHZ"}
    msgs = [Msg(i, dict(REAL[i % 2][1], clock_ms=1562383141000 + i)) for i in range(240)] + [Msg(240, REAL[2][1]), Msg(241, feature)]
    msgs += [Msg(242 + i, dict(REAL[1][1], clock_ms=1562383190000 + i)) for i in range(24)] + [Msg(266, REAL[3][1]), Msg(267, {"type": "end_of_input"})]
    c, out = FakeConsumer(msgs), []
    n = df.drain(c, out.append)
    assert n == len(msgs) and c.calls == 2                                                   # one batch of 500 holds them all; the second is empty
    assert [r["offset"] for r in out] == [240, 266, 267] and [r["value"]["type"] for r in out] == ["trigger", "trigger", "end_of_input"]
    assert out[0]["value"] == REAL[2][1] and out[0]["kind"] == "msg"
    v = dl.View(WZ)                                                                          # the view shows both triggers from these lines
    shown = [l for r in out for l in v.on_follow(r, wall(1562383193040))]
    assert len(shown) == 2 and "CLC   ON" in shown[0] and "CLC   OFF" in shown[1]
    assert df.records([None, Msg(1, "not json".encode() and {"x": 1})], 0) == []
