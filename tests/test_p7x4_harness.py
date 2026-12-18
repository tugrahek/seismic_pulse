"""Phase 7i, Experiment 4 (fault tolerance), harness only (no job or default changed): the cases of scripts/p7x4-matrix.ps1 and the helpers that read a job's own log
(the anchor of an interruption, the stage line, a batch in flight, the open batches of a checkpoint) run on simulated inputs; the session script keeps the guards of the
earlier runners and writes only scratch names."""
import json
import os
import re
import shutil
import subprocess

import pytest

from conftest import ROOT

POWERSHELL = shutil.which("powershell")
needs_powershell = pytest.mark.skipif(POWERSHELL is None, reason="Windows PowerShell is not available")
MATRIX = os.path.join(ROOT, "scripts", "p7x4-matrix.ps1")


def text_of(*parts: str) -> str:
    with open(os.path.join(ROOT, *parts), encoding="utf-8") as f:
        return f.read()


def run(expression: str):
    out = subprocess.run([POWERSHELL, "-NoProfile", "-NonInteractive", "-Command", f". '{MATRIX}'; {expression} | ConvertTo-Json -Compress"], capture_output=True, text=True,
                         check=True).stdout
    return json.loads(out)


def test_the_session_script_keeps_the_guards_and_writes_only_scratch_names():
    text = text_of("scripts", "p7x4.ps1")
    wait = text.split("function Wait-Until")[1].split("function ReadLines")[0]
    assert "Test-Uc1Guard $what; Test-Uc3Guard $what" in wait and "-ge 60) { Log-HostCpu }" in wait and "Find-Oom $what" in wait and "Get-WatchdogVerdict" in wait
    assert "Log-HostCpu -Start" in text and "-ExpectedHead" in text and "Check-Rules 'before'" in text and "Check-Rules 'after'" in text and "Export-Guarded -Path" in text
    assert "/spike/phase7/p7x4-" in text and "p6.p7x4-" in text and "--output-root', '/seismic" not in text and "/seismic listing identical" in text
    assert "name=-p7x4-" in text and "-notmatch '^seismic-'" in text
    assert "compose.ps1\" stop" in text and "down -v" not in text and "volume rm" not in text and "prune" not in text
    assert "'--jitter', '0'" in text and "--lateness-ms" not in text                      # the Experiment 2 baseline: jitter 0, L = the default of the rule file
    assert text.count("'--announce-trigger'") == 2                                       # both jobs print the start of a micro-batch (the kill moment is read from them)
    assert "$script:uc3Name = $uc4" in text                                            # the memory guard of the UC2+UC4 container (the second guard slot)


def test_a_kill_that_cannot_be_placed_does_not_end_the_session_and_is_reported_as_missed():
    text = text_of("scripts", "p7x4.ps1")
    assert "[switch]$NoAbort" in text and "$script:waitTimedOut = $true" in text
    assert "THE INTERRUPTION WAS NOT PLACED" in text and "kill not placed" in text and "$script:exitCode = 5" in text
    assert text.count("-NoAbort") >= 3


def test_the_fixed_trigger_of_a_commit_rerun_is_the_last_table_file_of_uc1():
    text = text_of("scripts", "p7x4.ps1")
    assert "[ValidateSet('sink', 'lastfile')][string]$CommitStage = 'sink'" in text and "station_health_avro/{0}-b" in text and "commit_stage = $CommitStage" in text


def test_the_restart_uses_the_same_arguments_and_the_checkpoint_listing_is_taken_while_the_new_jvm_starts():
    text = text_of("scripts", "p7x4.ps1")
    restart = text.split("$ev.restart_ms = & $nowMs")[1].split("Wait-Until { @(ReadLines $tl2")[0]
    assert "(@('uc1_triggers') + $a1)" in restart and "Start-Spark $uc4 '768m' $a4" in restart      # the same argument lists as segment 1 (the same run id: the same checkpoint)
    assert restart.index("Start-Spark") < restart.index("Save-State")                  # the restart is not delayed by the listings
    assert "state_listed_before_new_batches" in text


@needs_powershell
def test_the_cases():
    c = run("ConvertTo-CaseSpec -Text 'uc1kill9'")
    assert (c["Name"], c["Case"], c["Target"], c["Mode"], c["Rep"], c["GateOffsetMs"], c["Table"]) == ("uc1kill9", "uc1kill9", "uc1", "kill9", 1, 0, "")
    c = run("ConvertTo-CaseSpec -Text 'uc4kill9r2'")
    assert (c["Name"], c["Case"], c["Rep"], c["GateOffsetMs"]) == ("uc4kill9r2", "uc4kill9", 2, 4000)
    assert run("ConvertTo-CaseSpec -Text 'uc1killfile'")["Table"] == "triggers_avro"
    assert run("ConvertTo-CaseSpec -Text 'uc4killfile'")["Table"] == "predictions_avro"
    assert run("ConvertTo-CaseSpec -Text 'uc1grace'")["GateOffsetMs"] == 1000 and run("ConvertTo-CaseSpec -Text 'uc4grace'")["GateOffsetMs"] == 4000
    assert [x["Name"] for x in run("ConvertTo-CaseSpecs -Texts @('uc1kill9,uc4kill9','uc1grace')")] == ["uc1kill9", "uc4kill9", "uc1grace"]


@needs_powershell
@pytest.mark.parametrize("bad", ["uc3kill9", "uc1kill", "kill9", "uc4killcommit", "uc1kill9r1", "uc1kill9r10"])
def test_a_wrong_case_is_refused(bad):
    r = subprocess.run([POWERSHELL, "-NoProfile", "-NonInteractive", "-Command", f". '{MATRIX}'; $ErrorActionPreference='Stop'; ConvertTo-CaseSpec -Text '{bad}'"], capture_output=True, text=True)
    assert r.returncode != 0 and ("unknown case" in r.stderr or "killcommit is a case of UC1" in r.stderr)


@needs_powershell
def test_a_case_listed_twice_is_refused():
    r = subprocess.run([POWERSHELL, "-NoProfile", "-NonInteractive", "-Command", f". '{MATRIX}'; $ErrorActionPreference='Stop'; ConvertTo-CaseSpecs -Texts @('uc1kill9','uc1kill9')"], capture_output=True,
                       text=True)
    assert r.returncode != 0 and "twice" in r.stderr


@needs_powershell
def test_the_wall_time_of_the_m71_origin_at_speed_20():
    # 2019-07-06T02:45:00Z = 1562381100000 ms, the origin 03:19:53Z is 2093 s later: 104.65 s of wall time at speed 20
    assert run("Get-EventWallMs -WallZeroMs 1000000000000 -EventMs 1562383193000 -AlignMs 1562381100000 -Speed 20") == 1000000000000 + 104650


@needs_powershell
def test_the_since_argument_of_docker_logs_has_a_decimal_point_whatever_the_culture():
    assert run("Format-DockerSince -Ms 1797591026229") == "1797591026.229"
    out = subprocess.run([POWERSHELL, "-NoProfile", "-NonInteractive", "-Command",
                          f". '{MATRIX}'; [Threading.Thread]::CurrentThread.CurrentCulture = [Globalization.CultureInfo]::GetCultureInfo('tr-TR'); Format-DockerSince -Ms 1797591026229"],
                         capture_output=True, text=True, check=True).stdout.strip()
    assert out == "1797591026.229"


def test_the_kill_moment_is_read_from_the_container_log_and_not_from_the_redirect_file():
    text = text_of("scripts", "p7x4.ps1")
    body = text.split("# ---- the interruption")[1].split("# ---- the rest of the cell")[0]
    assert "Get-JobLog $tc $since" in body and "ReadLines $tl)" not in body.split("if ($placed) {")[0]        # the anchor and the stage line come from docker logs
    assert "docker logs" not in body and "& docker @a $container" in text                                      # (one helper runs it)


@needs_powershell
def test_the_anchor_is_the_first_batch_start_at_or_after_the_gate_and_old_lines_are_ignored():
    lines = "'TRIGGER_ACTIVE t=100','BATCH {\"batch\": 1}','TRIGGER_ACTIVE t=199','TRIGGER_ACTIVE t=200','TRIGGER_ACTIVE t=300'"
    a = run(f"Find-Anchor -Lines @({lines}) -GateMs 200")
    assert a == {"Index": 3, "T": 200, "Kind": "trigger_active"}
    assert run(f"@{{r = (Find-Anchor -Lines @({lines}) -GateMs 301)}}") == {"r": None}
    assert run("@{r = (Find-Anchor -Lines @() -GateMs 1)}") == {"r": None}


@needs_powershell
def test_a_saturated_job_has_no_start_lines_and_the_end_of_a_finished_batch_is_the_anchor():
    old = "'BATCH {\"batch\": 5, \"rows\": 10, \"ts\": \"2026-12-18T10:00:00.000Z\", \"ms\": 2000}'"        # ends 10:00:02 = 1797588002000
    new = "'BATCH {\"batch\": 6, \"rows\": 10, \"ts\": \"2026-12-18T10:00:02.000Z\", \"ms\": 2500}'"        # ends 10:00:04.5
    end_old, end_new = 1797588002000, 1797588004500
    a = run(f"Find-Anchor -Lines @('SINK x',{old},'SINK y',{new}) -GateMs {end_old + 1}")
    assert a == {"Index": 3, "T": end_new, "Kind": "batch_end"}                                      # the batch that ended before the gate is ignored
    a = run(f"Find-Anchor -Lines @({old},{new}) -GateMs {end_old}")
    assert a["Index"] == 0 and a["T"] == end_old                                                     # a batch that ended exactly at the gate counts
    assert run(f"@{{r = (Find-Anchor -Lines @({old}) -GateMs {end_old + 1})}}") == {"r": None}


@needs_powershell
def test_the_stage_line_is_looked_for_only_after_the_anchor_position():
    lines = ("'SINK deleted own staging /w/staging/r/triggers_avro/r-b000004','TRIGGER_ACTIVE t=500','SINK deleted own staging /w/staging/r/station_health_avro/r-b000005',"
             "'SINK deleted own staging /w/staging/r/triggers_avro/r-b000005'")
    pattern = "'^SINK deleted own staging .*/triggers_avro/r-b\\d+\\s*$'"
    assert run(f"Find-LineAfter -Lines @({lines}) -After 1 -Pattern {pattern}") == 3          # the line before the anchor (b000004) does not count
    assert run(f"Find-LineAfter -Lines @({lines}) -After 3 -Pattern {pattern}") == -1


@needs_powershell
def test_a_batch_in_flight_is_a_batch_start_after_the_last_batch_record():
    assert run("Test-BatchInFlight -Lines @('TRIGGER_ACTIVE t=1','BATCH {\"batch\": 1}','TRIGGER_ACTIVE t=2')") is True
    assert run("Test-BatchInFlight -Lines @('TRIGGER_ACTIVE t=1','BATCH {\"batch\": 1}')") is False
    assert run("Test-BatchInFlight -Lines @()") is False


@needs_powershell
def test_planned_and_committed_batches_of_a_checkpoint():
    offsets = "'Found 3 items','-rw-r--r-- 1 root supergroup 10 2026-12-18 10:00 /c/offsets/0','-rw-r--r-- 1 root supergroup 10 2026-12-18 10:00 /c/offsets/1','-rw-r--r-- 1 r s 10 2026-12-18 10:00 /c/offsets/2'"
    commits = "'Found 2 items','-rw-r--r-- 1 root supergroup 10 2026-12-18 10:00 /c/commits/0','-rw-r--r-- 1 root supergroup 10 2026-12-18 10:00 /c/commits/1'"
    assert run(f"Get-OpenBatches -OffsetsListing @({offsets}) -CommitsListing @({commits})") == {"Planned": 3, "Committed": 2, "Open": 1}
