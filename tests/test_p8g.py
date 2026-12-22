"""Phase 8g: the clean start (scripts/demo-start.ps1, scripts/demo-stop.ps1, scripts/p8g-run.ps1) and its pure logic (scripts/p8g_ready.py). No cluster and no Docker: the logic is
tested on simulated raw text, the scripts by static checks and by the PowerShell parser, like the other harness tests."""
import json
import os
import re
import subprocess
import sys

import pytest

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "scripts"))
import p8g_ready as rd  # noqa: E402


def ps(name):
    with open(os.path.join(ROOT, "scripts", name), encoding="utf-8") as f:
        return f.read().replace("\r\n", "\n")


def ok(name, **kw):
    return {"name": name, "ok": True, "detail": "d", "hint": "", "seconds": kw.get("seconds", 1.0)}


def all_ok(required=rd.ORDER):
    return [ok(n) for n in required]


# ---------------------------------------------------------------------------------------------------- the summary and the exit code
def test_all_checks_ok_is_ready_with_exit_code_zero_and_one_line_per_check():
    text, rc = rd.summarize(all_ok())
    assert rc == 0 and text.splitlines()[-1] == "READY"
    assert len([l for l in text.splitlines() if l.startswith("OK")]) == len(rd.ORDER) and "FAIL" not in text
    assert all(re.match(r"^OK   \S+\s+\d+\.\d s  ", l) for l in text.splitlines()[:-1])             # seconds on every line


def test_the_first_failed_check_makes_the_summary_not_ready_with_what_to_do():
    rs = all_ok()[:6] + [{"name": "rules", "ok": False, "detail": "x", "hint": rd.HINTS["rules"], "seconds": 0.1}]
    rs[5] = rd.result("rules", False, "wrong hash") | {"seconds": 0.2}
    rs = rs[:6]
    text, rc = rd.summarize(rs)
    assert rc == 1 and "READY" not in text.replace("NOT READY", "") and "NOT READY: rules failed (wrong hash). What to do: " in text
    assert "git checkout conf/rules.v1.json" in text and "FAIL rules" in text


def test_a_required_check_without_a_result_is_not_ready_and_no_hive_needs_no_hive_checks():
    text, rc = rd.summarize(all_ok()[:5])
    assert rc == 1 and text.splitlines()[-1].startswith("NOT READY: no result for")
    text, rc = rd.summarize(all_ok(rd.NO_HIVE), rd.NO_HIVE)
    assert rc == 0 and text.splitlines()[-1] == "READY"
    assert "hive" not in rd.NO_HIVE and "tables" not in rd.NO_HIVE and "runs" not in rd.NO_HIVE


def test_the_command_line_summary_exits_nonzero_unless_ready(tmp_path):
    f = tmp_path / "r.jsonl"
    f.write_text("\n".join(json.dumps(r) for r in all_ok()), encoding="utf-8")
    cmd = [sys.executable, "-B", os.path.join(ROOT, "scripts", "p8g_ready.py"), "summary", "--file", str(f)]
    assert subprocess.run(cmd, capture_output=True, text=True).returncode == 0
    f.write_text("\n".join(json.dumps(r) for r in all_ok()[:-1]), encoding="utf-8")
    p = subprocess.run(cmd, capture_output=True, text=True)
    assert p.returncode == 1 and "NOT READY" in p.stdout
    assert rd.exit_code(all_ok()) == 0 and rd.exit_code(all_ok()[:-1]) == 1


# ---------------------------------------------------------------------------------------------------- the single checks
def test_a_wrong_rules_hash_fails_and_the_accepted_one_passes():
    assert rd.RULES_SHA256 == "83a631c1e2ae6823a228f4bf08264567c45968c11eba6e773eabe88b00586eb3"
    assert rd.check_rules(rd.RULES_SHA256)["ok"] and rd.check_rules(rd.RULES_SHA256.upper() + "\n")["ok"]
    assert not rd.check_rules("0" * 64)["ok"] and not rd.check_rules("")["ok"]
    p = subprocess.run([sys.executable, "-B", os.path.join(ROOT, "scripts", "p8g_ready.py"), "check", "rules", "--arg", "hash=abc"], capture_output=True, text=True)
    assert p.returncode == 1 and json.loads(p.stdout)["ok"] is False


def test_a_missing_hive_table_fails_and_names_it():
    listing = "tab_name\n" + "\n".join(t for t in rd.HIVE_TABLES if t != "candidates_pq") + "\nregion_profiles_pq\ntriggers_pq_v\n"
    r = rd.check_tables(listing)
    assert not r["ok"] and "candidates_pq" in r["detail"] and len(rd.HIVE_TABLES) == 9
    assert rd.check_tables("tab_name\n" + "\n".join(rd.HIVE_TABLES))["ok"]
    assert not rd.check_tables("")["ok"]


def test_experiment_runs_needs_one_row_for_each_evidence_id():
    good = "run_id\tn\np8-0717-bounded\t1\np8-0717-live\t1\n"
    assert rd.check_runs(good)["ok"]
    assert not rd.check_runs("run_id\tn\np8-0717-live\t1\n")["ok"]
    assert not rd.check_runs("run_id\tn\np8-0717-bounded\t2\np8-0717-live\t1\n")["ok"]
    assert not rd.check_runs("")["ok"] and set(rd.EVIDENCE_IDS) == {"p8-0717-live", "p8-0717-bounded"}


def test_hdfs_needs_safe_mode_off_and_zero_missing_blocks_and_nothing_is_assumed():
    rep = "Missing blocks: 0\nMissing blocks (with replication factor 1): 0\n"
    assert rd.check_hdfs("Safe mode is OFF\n", rep)["ok"]
    assert not rd.check_hdfs("Safe mode is ON\n", rep)["ok"]
    assert not rd.check_hdfs("Safe mode is OFF\n", "Missing blocks: 3\nMissing blocks (with replication factor 1): 0\n")["ok"]
    assert not rd.check_hdfs("Safe mode is OFF\n", "")["ok"]          # no 'Missing blocks' line: not OK
    assert not rd.check_hdfs("", rep)["ok"]


def test_a_timeout_is_a_failure_with_its_own_message():
    r = rd.timeout_result("HiveServer2 to be healthy", 600)
    assert not r["ok"] and "timeout after 600 s" in r["detail"] and "run the script again" in r["hint"]
    text, rc = rd.summarize(all_ok()[:7] + [r | {"seconds": 600.0}])
    assert rc == 1 and "NOT READY: timeout failed" in text


def test_power_space_docker_images_jobs_and_services():
    assert rd.check_power("Online")["ok"] and not rd.check_power("Offline")["ok"]
    assert rd.check_space(100, 200)["ok"] and not rd.check_space(3.9, 200)["ok"] and not rd.check_space(100, 9.9)["ok"]
    assert rd.check_docker(0, "27.0")["ok"] and not rd.check_docker(1)["ok"]
    assert rd.check_images({i: True for i in rd.IMAGES})["ok"] and not rd.check_images({"seismic-spark:4.0.2": True})["ok"]
    assert rd.check_jobs("seismic-kafka-1\nseismic-hiveserver2-1\nflamboyant_visvesvaraya\n")["ok"]                 # foreign containers are not jobs
    assert not rd.check_jobs("seismic-kafka-1\nseismic-uc1-p8g-a\n")["ok"] and not rd.check_jobs("seismic-p7g-fin-0704-live\n")["ok"]
    wanted = ["seismic-namenode-1", "seismic-kafka-1"]
    assert rd.check_services({"seismic-namenode-1": "healthy", "seismic-kafka-1": "healthy"}, wanted)["ok"]
    r = rd.check_services({"seismic-namenode-1": "healthy", "seismic-kafka-1": "starting"}, wanted)
    assert not r["ok"] and "seismic-kafka-1 starting" in r["detail"]
    assert not rd.check_services({}, wanted)["ok"] and not rd.check_seismic(1, "")["ok"] and rd.check_seismic(0, "drwxr-xr-x - h s 0 d /seismic/live")["ok"]
    assert rd.check_kafka(0, "a\nb\n")["ok"] and not rd.check_kafka(1, "")["ok"]


# ---------------------------------------------------------------------------------------------------- the scripts (static)
@pytest.mark.parametrize("name", ["demo-start.ps1", "demo-stop.ps1", "p8g-run.ps1"])
def test_the_scripts_parse(name):
    cmd = "$e=$null; [void][System.Management.Automation.Language.Parser]::ParseFile('%s',[ref]$null,[ref]$e); $e.Count" % os.path.join(ROOT, "scripts", name)
    out = subprocess.run(["powershell", "-NoProfile", "-Command", cmd], capture_output=True, text=True, timeout=120)
    assert out.stdout.strip() == "0", out.stdout + out.stderr


def test_demo_start_only_starts_existing_containers_in_the_right_order_with_timeouts():
    t = ps("demo-start.ps1")
    code = "\n".join(l for l in t.splitlines() if not l.lstrip().startswith("#"))
    assert "compose.ps1\" start $service" in code
    for l in code.splitlines():
        if "compose.ps1" in l:
            assert re.search(r"compose\.ps1\" start \$service ", l), l                          # every compose call is 'start' of one existing service
    assert not re.search(r"docker (volume|system|rm|run|create)|compose\.ps1\"? (up|down|run|create|rm)|--force-recreate| up -", code.replace("docker rm -f seismic-hiveclient", ""))
    order = [code.index(f"'{s}'") for s in ("namenode", "datanode", "kafka", "metastore", "hiveserver2")]
    assert order == sorted(order)                                                                    # NameNode, DataNode, Kafka, then metastore and HiveServer2
    for p in ("$DockerTimeoutSec = 300", "$CoreHealthSec = 300", "$HiveHealthSec = 600", "$HdfsSec = 180", "$HiveQuerySec = 180", "[switch]$NoHive"):
        assert p in t
    assert "Docker Desktop.exe" in t and "Start-Process -FilePath $exe" in t
    assert "hdfs-client.ps1" in t and "hive.ps1" in t and "docker exec seismic-namenode" not in t and "beeline" not in code
    assert "exit $rc" in code and "p8g_ready.py summary" in code and "out\\demo" in t
    assert "SetThreadExecutionState" in t and "Get-PowerLine" in t and "rules.v1.json" in t and "seismic-spark:4.0.2" in t and "seismic-replay:1" in t


def test_demo_start_checks_in_the_order_of_the_summary():
    t = ps("demo-start.ps1")
    pos = [t.index(f"Judge '{n}'") for n in ("power", "keepawake", "space", "docker", "images", "rules", "jobs", "services", "hive", "hdfs", "seismic", "kafka", "tables", "runs")]
    assert pos == sorted(pos) and list(rd.ORDER) == ["power", "keepawake", "space", "docker", "images", "rules", "jobs", "services", "hive", "hdfs", "seismic", "kafka", "tables", "runs"]


def test_demo_stop_refuses_while_a_job_runs_then_compose_stop_and_reports_the_exit_codes():
    t = ps("demo-stop.ps1")
    code = "\n".join(l for l in t.splitlines() if not l.lstrip().startswith("#"))
    assert "REFUSED" in code and "exit 2" in code and "-not $Force" in code
    assert code.index("REFUSED") < code.index("compose.ps1\" stop")
    for bad in (" down", " up ", "-v ", "rm ", "docker kill", "volume"):
        assert bad not in code, bad
    assert "State.ExitCode" in code and "OOMKilled" in code and "FinishedAt" in code and "137" in code and "143" in code
    assert "compose.ps1\" stop *> $null" in code and "--timeout" not in code and " -t " not in code           # the grace period is not changed


def test_p8g_run_is_scratch_only_with_the_guards_and_the_two_cold_starts():
    t = ps("p8g-run.ps1")
    code = "\n".join(l for l in t.splitlines() if not l.lstrip().startswith("#"))
    assert 'p6.p8g-$Tag.waveform.chunks' in code and '/spike/phase8/p8g-$Tag"' in code and '"$base/out"' in code and '"$base/work"' in code and "seis." not in code.replace("'seis.*'", "").replace("seis.* topics", "")
    assert "--output-root', $outRoot" in code and "'--speed', '1'" in code and "'--stations', 'dev'" in code and "2019-07-06T03:17:00Z" in t and "2019-07-06T03:22:00Z" in t
    assert "[double]$Uc1LimitMiB = 1900" in t and "[double]$StackLimitMiB = 5632" in t and "[double]$MinFreeGB = 4" in t
    assert "--live-trigger-seconds" not in code and "--uc4-features" not in code and "--triggers-topic" not in code           # UC1 with its defaults
    assert "Get-WatchdogVerdict" in code and "Get-CFreeVerdict" in code and "Read-OomScan" in code and "Stats-Check" in code
    assert "a foreign container is running" in code and "docker desktop stop" in code and code.index("foreign") < code.index("docker desktop stop")
    assert "demo-start.ps1" in code and "demo-stop.ps1" in code and code.index("demo-start.ps1") < code.index("Say \"GO") < code.rindex("demo-stop.ps1\" -JsonFile")
    assert not re.search(r"docker (volume|system|rm|create)|compose\.ps1\"? (up|down|run|create|rm)|--force-recreate", code)
    assert "if (Test-Path -LiteralPath $events)" in code        # a new tag for every run
