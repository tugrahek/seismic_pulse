"""Phase 8j: the failure-drill harness (scripts/p8j-drill.ps1) and its pure logic (scripts/p8j_lib.py, scripts/p8j_topics.py).
No cluster and no Docker: the logic runs on simulated input, the harness is checked statically and by the PowerShell parser."""
import base64
import io
import json
import os
import re
import subprocess
import sys
import tarfile

import fastavro

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "scripts"))
import demo_lib as dl  # noqa: E402
import p8j_lib as pl  # noqa: E402
import p8j_topics as pt  # noqa: E402

O = dl.M71_ORIGIN_MS
HARNESS = os.path.join(ROOT, "scripts", "p8j-drill.ps1")


def code():
    with open(HARNESS, encoding="utf-8") as f:
        return "\n".join(l for l in f.read().splitlines() if not l.lstrip().startswith("#"))


def msg(t_ms, value, offset=0):
    return json.dumps({"kind": "msg", "t_ms": t_ms, "offset": offset, "value": value})


def trig(kind, ms, seed="CI.CLC..HHZ"):
    return {"type": "trigger", "seed_id": seed, "kind": kind, "trigger_event_ms": ms, "peak_ratio": 4.8, "partition": 3, "emitted_wall_ms": 1}


# ---------------------------------------------------------------------------------------------------- the follower file
def test_the_restart_waits_for_the_first_trigger_on_of_the_m71_not_for_progress_or_an_earlier_trigger():
    lines = [msg(1000, {"type": "progress", "partition": 0, "clock_ms": O - 60_000, "lateness_ms": 1000}, 0),
             msg(2000, trig("TRIGGER_ON", O - 9_582), 240),                  # a trigger before the origin (rehearsal 2) is not the M7.1
             msg(2500, trig("TRIGGER_OFF", O + 500), 241),                   # an OFF is not the first trigger of the M7.1
             '{"kind": "offsets", "t_ms": 2600, "wave": 10, "catalog": 1, "triggers": 3}', "not json",
             msg(3000, trig("TRIGGER_ON", O + 938), 242), msg(4000, trig("TRIGGER_ON", O + 3298, "CI.TOW2..HHZ"), 243)]
    assert pl.first_m71_trigger_ms(lines) == 3000
    assert pl.first_m71_trigger_ms(lines[:4]) is None
    a = pl.first_after(lines, 2600)
    assert a["any"] == {"t_ms": 3000, "offset": 242, "type": "trigger"} and a["trigger"]["seed_id"] == "CI.CLC..HHZ"
    a = pl.first_after([msg(5000, {"type": "progress", "partition": 0, "clock_ms": 1, "lateness_ms": 1}, 300)] + lines, 4000)
    assert a["any"]["type"] == "progress" and a["trigger"] is None


# ---------------------------------------------------------------------------------------------------- rows against run B
def sh(seed, minute, chunks=60, dup=0, late=0, gap=0.0, delay=0, run="demo-b", f="part-b.avro"):
    return {"run_id": run, "seed_id": seed, "minute_event_ms": minute, "chunks": chunks, "duplicates": dup, "chunks_too_late": late,
            "gap_seconds": gap, "mean_delay_ms": delay, "dt": "2019-07-06", "_file": f}


def test_station_health_may_differ_only_in_the_arrival_fields_and_every_difference_is_listed_with_its_values():
    ref = [sh("CI.CLC..HHZ", 1), sh("CI.SLA..HHZ", 1)]
    same = [dict(r, run_id="demo-x", _file="part-x.avro") for r in ref]
    r = pl.station_health_diff(ref, same)
    assert r["ok"] and r["differences"] == [] and r["arrival_fields"] == ["mean_delay_ms", "duplicates", "chunks_too_late"]
    arr = [sh("CI.CLC..HHZ", 1, delay=1200, late=2, run="demo-x"), sh("CI.SLA..HHZ", 1, run="demo-x")]
    r = pl.station_health_diff(ref, arr)
    assert r["ok"] and r["fields_differing"] == ["chunks_too_late", "mean_delay_ms"]
    assert {"seed_id": "CI.CLC..HHZ", "minute_event_ms": 1, "field": "mean_delay_ms", "reference": 0, "drill": 1200} in r["differences"]
    lost = [sh("CI.CLC..HHZ", 1, chunks=58, gap=0.4, run="demo-x"), sh("CI.SLA..HHZ", 1, run="demo-x")]
    r = pl.station_health_diff(ref, lost)
    assert not r["ok"] and {d["field"] for d in r["non_arrival_differences"]} == {"chunks", "gap_seconds"}
    assert not pl.station_health_diff(ref, ref[:1])["ok"] and pl.station_health_diff(ref, ref[:1])["only_reference"] == [["CI.SLA..HHZ", 1]]
    assert not pl.station_health_diff(ref, ref + ref[:1])["ok"]                                   # a minute twice is a duplicate row


def trow(run, ms, wall, f):
    return {"run_id": run, "trigger_id": f"CI.CLC..HHZ|TRIGGER_ON|{ms}", "seed_id": "CI.CLC..HHZ", "kind": "TRIGGER_ON", "trigger_event_ms": ms,
            "peak_ratio": 4.8, "emitted_wall_ms": wall, "rule_version": "v1", "dt": "2019-07-06", "_file": f}


def test_the_drill_run_is_compared_with_run_b_as_in_8i_and_duplicate_rows_are_counted():
    ref = {"triggers_avro": [trow("demo-b", O + 938, 1, "b1")], "station_health_avro": [sh("CI.CLC..HHZ", 1)]}
    drill = {"triggers_avro": [trow("demo-d", O + 938, 99, "d7")], "station_health_avro": [sh("CI.CLC..HHZ", 1, delay=800, run="demo-d")]}
    r = pl.compare_drill(ref, drill)
    assert r["ok"] and r["tables"]["triggers_avro"]["same"] and r["duplicate_rows_in_drill"]["triggers_avro"] == 0
    assert r["excluded_fields"]["triggers_avro"] == ["run_id", "emitted_wall_ms", "_file"]
    twice = dict(drill, triggers_avro=drill["triggers_avro"] + [trow("demo-d", O + 938, 99, "d8")])      # the same row written by two batches
    r = pl.compare_drill(ref, twice)
    assert not r["ok"] and r["duplicate_rows_in_drill"]["triggers_avro"] == 1
    assert pl.duplicate_rows({"triggers_avro": [trow("x", 1, 2, "a"), trow("x", 1, 2, "b"), trow("x", 1, 2, "c")]})["triggers_avro"] == 2


def avro_bytes(table, rows):
    with open(os.path.join(ROOT, "course-assets-v1", "contract", "avro", f"{table}.avsc"), encoding="utf-8") as f:
        schema = json.load(f)
    b = io.BytesIO()
    fastavro.writer(b, fastavro.parse_schema(schema), rows, codec="deflate")
    return b.getvalue()


def dump(files):
    b = io.BytesIO()
    with tarfile.open(fileobj=b, mode="w") as tf:
        for name, data in files.items():
            ti = tarfile.TarInfo(name)
            ti.size = len(data)
            tf.addfile(ti, io.BytesIO(data))
    return f"TAR\n{base64.b64encode(b.getvalue()).decode()}\n"


def test_the_compare_command_reads_two_dumps(tmp_path):
    def files(run, wall, delay):
        t = {k: v for k, v in trow(run, O + 938, wall, "").items() if k not in ("rule_version", "dt", "_file")}
        s = {k: v for k, v in sh("CI.CLC..HHZ", 1, delay=delay, run=run).items() if k not in ("dt", "_file")}
        return {f"./triggers_avro/rule_version=v1/dt=2019-07-06/part-{run}-b1.avro": avro_bytes("triggers_avro", [t]),
                f"./station_health_avro/dt=2019-07-06/part-{run}-b1.avro": avro_bytes("station_health_avro", [s])}
    (tmp_path / "b.txt").write_text(dump(files("demo-b", 1, 0)), encoding="ascii")
    (tmp_path / "d.txt").write_text(dump(files("demo-d", 5, 640)), encoding="ascii")
    out = subprocess.run([sys.executable, "-B", os.path.join(ROOT, "scripts", "p8j_lib.py"), "compare", "--ref", str(tmp_path / "b.txt"),
                          "--drill", str(tmp_path / "d.txt"), "--out", str(tmp_path / "c.json")], capture_output=True, text=True)
    r = json.loads(out.stdout)
    assert out.returncode == 0 and r["ok"] and r["station_health"]["fields_differing"] == ["mean_delay_ms"], out.stdout + out.stderr
    full = json.loads((tmp_path / "c.json").read_text(encoding="utf-8"))
    assert full["station_health"]["differences"][0]["drill"] == 640


# ---------------------------------------------------------------------------------------------------- the planned restart, tolerated once
def sample(t, kafka_started, nn="2026-12-23T10:00:00Z"):
    return json.dumps({"t": t, "state": {"seismic-namenode-1": f"{nn} true", "seismic-datanode-1": "2026-12-23T10:00:01Z true",
                                         "seismic-kafka-1": f"{kafka_started} true"}, "health": {}})


GOOD = {"completed": False, "aborted": False, "guards_fired": ["a service restarted"], "run": {"m71_ok": True}, "seis_topics_after": 0,
        "comparison_8g": "equal", "warmup_before_m71": True, "rules_sha256_after": pl.RULES_SHA256, "oom_events": 0}


def test_the_restart_is_accepted_only_with_the_switch_for_that_one_service_once_and_every_other_check_passed():
    once = [sample(1, "A"), sample(2, "A"), sample(3, "B"), sample(4, "B")]
    ch = pl.restarts(once)
    assert ch == {"seismic-datanode-1": 0, "seismic-kafka-1": 1, "seismic-namenode-1": 0}
    assert pl.verdict_restart(GOOD, ch, "seismic-kafka-1", 1)["accepted"]
    assert not pl.verdict_restart(GOOD, ch, "", 1)["accepted"]                                         # off by default
    assert not pl.verdict_restart(GOOD, ch, "seismic-kafka-1", 0)["accepted"]                          # not issued by the harness
    assert not pl.verdict_restart(GOOD, pl.restarts(once + [sample(5, "C")]), "seismic-kafka-1", 1)["accepted"]   # twice
    assert not pl.verdict_restart(GOOD, pl.restarts(once + [sample(5, "B", nn="X")]), "seismic-kafka-1", 1)["accepted"]   # another service
    assert not pl.verdict_restart(dict(GOOD, guards_fired=["a service restarted", "oom event"]), ch, "seismic-kafka-1", 1)["accepted"]
    assert not pl.verdict_restart(dict(GOOD, guards_fired=["UC1 memory guard: 1950 MiB"]), ch, "seismic-kafka-1", 1)["accepted"]
    for bad in ({"run": {"m71_ok": False}}, {"seis_topics_after": 1}, {"comparison_8g": "different"}, {"warmup_before_m71": False},
                {"aborted": True}, {"rules_sha256_after": "0" * 64}, {"oom_events": 1}):
        assert not pl.verdict_restart(dict(GOOD, **bad), ch, "seismic-kafka-1", 1)["accepted"], bad
    assert pl.verdict_restart(dict(GOOD, comparison_8g="skipped"), ch, "seismic-kafka-1", 1)["accepted"]
    assert pl.verdict_restart(dict(GOOD, completed=True, guards_fired=[]), pl.restarts(once[:2]))["accepted"]   # a normal run needs no switch


def test_the_first_start_of_a_stopped_service_is_not_a_restart():
    # drill 1, first attempt: sampling began before demo-start started the cluster; that start was counted as a restart of all three services
    def s(t, nn, kafka):
        return json.dumps({"t": t, "state": {"seismic-namenode-1": nn, "seismic-kafka-1": kafka}})
    lines = [s(1, "OLD false", "OLDK false"), s(2, "NEW true", "OLDK false"), s(3, "NEW true", "K1 true"),     # demo-start: not restarts
             s(4, "NEW true", "K1 false"), s(5, "NEW true", "K2 true"), s(6, "NEW true", "K2 true")]          # docker restart: one
    assert pl.restarts(lines) == {"seismic-kafka-1": 1, "seismic-namenode-1": 0}
    assert pl.restarts(lines[:3]) == {"seismic-kafka-1": 0, "seismic-namenode-1": 0}


def test_the_follower_survives_a_broker_that_does_not_answer_and_the_view_says_so():
    import demo_follow as df
    written = []

    def broken():
        raise RuntimeError("KafkaException: KafkaError{code=_TRANSPORT}")
    assert df.guarded(broken, written.append, "end offsets") is None
    assert written[0]["kind"] == "error" and written[0]["what"] == "end offsets" and "_TRANSPORT" in written[0]["error"]
    assert df.guarded(lambda: {"wave": 1}, written.append, "end offsets") == {"wave": 1} and len(written) == 1
    src = open(os.path.join(ROOT, "scripts", "demo_follow.py"), encoding="utf-8").read()
    assert 'guarded(lambda: drain(c, write), write, "read the trigger topic")' in src and 'rec = guarded(end_offsets, write, "end offsets")' in src
    v = dl.View(1_000_000)
    down = v.on_follow({"kind": "error", "t_ms": 1, "what": "end offsets", "error": "KafkaException: transport"}, 1_000_100)
    assert len(down) == 1 and "KAFKA" in down[0] and "cannot reach Kafka" in down[0]
    assert v.on_follow({"kind": "error", "t_ms": 2, "error": "again"}, 1_000_200) == []                        # one line per outage
    up = v.on_follow({"kind": "msg", "t_ms": 3, "offset": 9, "value": trig("TRIGGER_ON", O + 3298, "CI.TOW2..HHZ")}, 1_000_300)
    assert "answers the trigger follower again" in up[0] and "TRIGGER" in up[1] and "TOW2" in up[1]
    assert v.on_follow({"kind": "offsets", "t_ms": 4, "wave": 1}, 1_000_400) == []


def test_a_native_call_inside_a_bounded_job_ends_when_the_program_ends(tmp_path):
    # drill 2, first attempt: demo-hive run by Invoke-Bounded waited 60 s for 'demo_lib names' (0.5 s on its own): the child inherited the job's stdin
    lib = os.path.join(ROOT, "scripts", "demo_bounded.ps1")
    inner = tmp_path / "inner.ps1"
    inner.write_text(f". '{lib}'\n$r = Invoke-Native -Exe '{sys.executable}' -Arguments @('-c', 'print(42)') -TimeoutSec 20\n"
                     "\"inner $($r.Exit) $($r.TimedOut) $($r.Lines -join '')\"\n", encoding="utf-8-sig")
    outer = tmp_path / "outer.ps1"
    outer.write_text(f". '{lib}'\n$o = Invoke-Bounded -Command '{inner}' -TimeoutSec 60\n"
                     "[pscustomobject]@{ exit = $o.Exit; secs = $o.Seconds; lines = $o.Lines -join '|' } | ConvertTo-Json -Compress\n", encoding="utf-8-sig")
    out = subprocess.run(["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(outer)], capture_output=True, text=True, timeout=120, cwd=ROOT)
    r = json.loads(out.stdout.strip().splitlines()[-1])
    assert r["exit"] == 0 and "inner 0 False 42" in r["lines"] and r["secs"] < 15, out.stdout + out.stderr


# the counts query of drill 2 as recorded (before the kill / after the recovery): same values, another row order (no ORDER BY)
COUNTS_BEFORE = ["demo_table\tn", "station_health_avro\t20", "candidates_avro\t3", "predictions_avro\t1", "candidate_transitions_avro\t3", "triggers_avro\t10"]
COUNTS_AFTER = ["demo_table\tn", "triggers_avro\t10", "candidates_avro\t3", "candidate_transitions_avro\t3", "station_health_avro\t20", "predictions_avro\t1"]


def test_the_counts_are_compared_per_table_independent_of_the_row_order():
    r = pl.compare_counts(COUNTS_BEFORE, COUNTS_AFTER)
    assert r["equal"] and r["problems"] == [] and r["after"] == {"triggers_avro": 10, "candidates_avro": 3, "candidate_transitions_avro": 3,
                                                                 "station_health_avro": 20, "predictions_avro": 1}


def test_a_missing_extra_duplicate_or_different_table_count_still_fails():
    cases = {
        "missing": (COUNTS_BEFORE, COUNTS_AFTER[:-1], "after: table missing: predictions_avro"),
        "extra": (COUNTS_BEFORE, COUNTS_AFTER + ["other_avro\t5"], "after: table not expected: other_avro"),
        "duplicate": (COUNTS_BEFORE, COUNTS_AFTER + ["triggers_avro\t10"], "after: table named twice: triggers_avro"),
        "different": (COUNTS_BEFORE, [l.replace("triggers_avro\t10", "triggers_avro\t11") for l in COUNTS_AFTER], "triggers_avro: 10 before, 11 after"),
        "unparsable": (COUNTS_BEFORE, COUNTS_AFTER + ["garbage"], "after: row does not parse: garbage"),
        "empty": ([], COUNTS_AFTER, "before: table missing: triggers_avro"),
        "missing before": (COUNTS_BEFORE[:2], COUNTS_AFTER, "before: table missing: candidates_avro"),
    }
    for name, (b, a, problem) in cases.items():
        r = pl.compare_counts(b, a)
        assert not r["equal"] and problem in r["problems"], (name, r)


def test_the_compare_counts_command_and_the_harness_use_the_per_table_comparison(tmp_path):
    (tmp_path / "b.txt").write_text("\n".join(COUNTS_BEFORE), encoding="utf-8")
    (tmp_path / "a.txt").write_text("\n".join(COUNTS_AFTER), encoding="utf-8")
    out = subprocess.run([sys.executable, "-B", os.path.join(ROOT, "scripts", "p8j_lib.py"), "compare-counts", "--before", str(tmp_path / "b.txt"),
                          "--after", str(tmp_path / "a.txt")], capture_output=True, text=True)
    assert out.returncode == 0 and json.loads(out.stdout)["equal"], out.stdout + out.stderr
    c = code()
    assert "'compare-counts', '--before'" in c and "$R.observed.same_counts = ($cc.Exit -eq 0)" in c
    assert "($countsBefore.lines -join" not in c


HIVE_LINE = ("hive.ps1: the Hive client ended with exit code $rc - the query failed or HiveServer2 is not reachable; "
             "check it with scripts\\demo-start.ps1")


def test_hive_ps1_says_on_stderr_when_the_client_fails_and_keeps_stdout_and_the_exit_code():
    src = open(os.path.join(ROOT, "scripts", "hive.ps1"), encoding="utf-8").read()
    body = "\n".join(l for l in src.splitlines() if not l.lstrip().startswith("#"))
    assert f'if ($rc -ne 0) {{ [Console]::Error.WriteLine("{HIVE_LINE}") }}' in body
    assert body.rstrip().endswith("exit $rc") and "$rc = $LASTEXITCODE" in body
    # the successful path is unchanged: the client calls and their stdout, nothing else is written to stdout
    assert "& docker @run -v \"$($folder):/in:ro\" $image @beeline -f \"/in/$name\" 2>$null" in body and "& docker @run $image @beeline -e $Query 2>$null" in body
    assert "Write-Output" not in body and "Write-Host" not in body and "Write-Error" not in body


def test_no_caller_of_hive_ps1_reads_its_stderr():
    scripts = os.path.join(ROOT, "scripts")
    seen = 0
    for name in sorted(os.listdir(scripts)):
        if not name.endswith(".ps1") or name == "hive.ps1":
            continue
        text = open(os.path.join(scripts, name), encoding="utf-8", errors="replace").read()
        var = set(re.findall(r"\$(\w+)\s*=\s*Join-Path \$PSScriptRoot 'hive\.ps1'", text))
        for line in text.splitlines():
            if line.lstrip().startswith("#"):
                continue
            direct = re.search(r"&\s*\"\$(?:PSScriptRoot|scripts)\\hive\.ps1\"", line) or any(re.search(rf"&\s*\${v}\b", line) for v in var)
            bounded = any(re.search(rf"Ps1 \S+ .*\${v} @\(", line) for v in var)
            if direct or bounded:
                seen += 1
                assert "2>&1" not in line and "2>" not in line.split("hive")[-1], (name, line)   # stdout only; the line goes to the console
    assert seen > 20
    # demo-hive runs it through Invoke-Bounded, whose job merges the PowerShell error stream (2>&1) but not the process stderr written by
    # [Console]::Error, so its query output files stay as before
    assert "2>&1 | ForEach-Object" in open(os.path.join(ROOT, "scripts", "demo_bounded.ps1"), encoding="utf-8").read()


def test_the_committed_drill_results_name_each_drill_its_verdict_and_the_drill_2_label():
    r = json.load(open(os.path.join(ROOT, "docs", "results", "p8j-drills.json"), encoding="utf-8"))
    d = r["drills"]
    assert set(d) == {"kafka_restart", "kafka_restart_first_attempt", "hive_unavailable", "abort"}
    assert d["kafka_restart"]["verdict"] == "accepted" and d["abort"]["verdict"] == "accepted"
    assert d["hive_unavailable"]["verdict"] == "accepted after the comparison fix, on recorded data, not rerun"
    assert d["hive_unavailable"]["harness_verdict_recorded"]["accepted"] is False and d["hive_unavailable"]["verdict_after_fix"]["same_counts"] is True
    assert d["hive_unavailable"]["rows"]["counts_after"] == {"triggers_avro": 10, "candidates_avro": 3, "candidate_transitions_avro": 3,
                                                            "station_health_avro": 20, "predictions_avro": 1}
    assert d["kafka_restart"]["times_s"]["restart_to_kafka_healthy"] == 34.6 and d["kafka_restart"]["rows_against_run_b"]["ok"] is True
    assert all(e["expected"] for e in d.values()) and len(r["fix_rounds"]) == 2
    assert r["final_checks"]["seismic_listing"]["files_after"] == 20631 and r["final_checks"]["seismic_listing"]["removed"] == []
    src = open(os.path.join(ROOT, "scripts", "p8j_results.py"), encoding="utf-8").read()
    assert "def build()" in src and "HOST_TZ" in src


def test_leftovers_are_the_containers_and_processes_that_name_the_tag():
    tag = "20261223-101010"
    c = [f"seismic-uc1-demo-{tag}|seismic-spark:1|spark-submit", "seismic-kafka-1|apache/kafka|run", "upbeat_x|python:3.12-slim|python other.py",
         f"brave_y|seismic-replay:1|python run_producer.py waveform p6.demo-{tag}.waveform.chunks"]
    p = ["123|powershell -File scripts\\replay.ps1 run_producer waveform p6.demo-20261223-000000.waveform.chunks"]
    r = pl.leftovers(tag, c, p)
    assert r["containers"] == [f"seismic-uc1-demo-{tag}", "brave_y"] and r["processes"] == [] and not r["none_left"]
    assert pl.leftovers(tag, c[1:3], p)["none_left"]


def test_topic_duplicates_are_counted_per_partition_key_and_value():
    m = [(0, b"k", b"v1"), (0, b"k", b"v2"), (0, b"k", b"v1"), (1, b"k", b"v1"), (2, None, b'{"type": "heartbeat"}'), (3, None, b'{"type": "heartbeat"}')]
    r = pt.summarize(m)
    assert r["messages"] == 6 and r["distinct"] == 5 and r["duplicates"] == 1 and r["duplicate_examples"][0]["value"] == "v1"


# ---------------------------------------------------------------------------------------------------- the harness
def test_the_harness_parses():
    cmd = "$e=$null; [void][System.Management.Automation.Language.Parser]::ParseFile('%s',[ref]$null,[ref]$e); $e.Count" % HARNESS
    out = subprocess.run(["powershell", "-NoProfile", "-Command", cmd], capture_output=True, text=True, timeout=120)
    assert out.stdout.strip() == "0", out.stdout + out.stderr


def test_the_tolerated_restart_is_a_switch_off_by_default_for_kafka_only():
    c = code()
    assert "[string]$TolerateRestart = ''" in c
    assert "if ($TolerateRestart -and $TolerateRestart -ne 'seismic-kafka-1') {" in c
    assert c.count("@('restart', 'seismic-kafka-1')") == 1 and c.count("'restart'") == 1                # one restart, of Kafka only
    assert c.count("@('kill', 'seismic-hiveserver2-1')") == 1
    assert "'--tolerate', $TolerateRestart, '--issued', \"$issued\"" in c


def test_the_harness_does_not_weaken_demo_run_and_touches_nothing_it_must_not():
    c = code()
    # demo-run is started with its defaults, or (drill 3 only) with a lower UC1 limit: never with a higher limit or another guard switch
    runs = re.findall(r"Start-DemoRun '(\w+)' @\(([^)]*)\)", c)
    assert sorted(runs) == [("abortrun", "'-Uc1LimitMiB', \"$AbortUc1LimitMiB\""), ("demorun", ""), ("rerun", "")]
    assert "[double]$AbortUc1LimitMiB = 1000" in c
    for bad in ("StackLimitMiB", "MinFreeGB", "PollGapSec", "compose.ps1", " down", "volume", "prune", "/seismic", "seis.", "docker desktop", "Remove-Item", "-rm ", "dfs -rm"):
        assert bad not in c, bad
    assert "demo-stop" not in c.replace("scripts\\demo-stop.ps1", "")


def test_every_external_call_and_wait_of_the_harness_is_bounded():
    c = code()
    assert not re.search(r"^\s*&\s*(docker|\$py|powershell)", c, re.M) and "Start-Sleep -Seconds 3" not in c
    assert not re.search(r"\.WaitForExit\(\)", c)
    for m in re.finditer(r"Invoke-(Native|Bounded)\b([^\n]*)", c):
        if "function " in c[max(0, m.start() - 20):m.start()]:
            continue
        assert "-TimeoutSec" in m.group(2), m.group(0)
    assert re.findall(r"Nat (\d+) ", c) and all(int(s) <= 600 for s in re.findall(r"Nat (\d+) ", c))
    for loop in re.findall(r"while \(([^\n]*)\) \{", c):                                               # every loop ends on a deadline or a process exit
        assert re.search(r"deadline|TotalSeconds|HasExited|\$hd|DemoRunTimeoutSec", loop), loop


def test_no_variable_of_the_harness_is_spelled_in_two_cases():
    spell = {}
    for v in re.findall(r"\$(?:script:|global:)?([A-Za-z_][A-Za-z0-9_]*)", code()):
        spell.setdefault(v.lower(), set()).add(v)
    clash = {k: s for k, s in spell.items() if len(s) > 1 and k not in ("true", "false", "null")}
    assert not clash, clash
