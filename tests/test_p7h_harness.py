"""Phase 7h step 0 (harness only, no job or default changed): (a) the memory guard of the UC3 container next to the UC1 container, in every wait; (b) the host CPU (Windows
total and the top 5 processes) in the session log at the start and every 60 s; the run specs of the Experiment 5 matrix; SPARK_LOCAL_CORES of scripts/spark-submit.ps1 (local[2]
when unset). The helpers of scripts/p7f-guard.ps1 and scripts/p7h-matrix.ps1 are run in Windows PowerShell on simulated inputs."""
import json
import os
import re
import shutil
import subprocess

import pytest

from conftest import ROOT

POWERSHELL = shutil.which("powershell")
needs_powershell = pytest.mark.skipif(POWERSHELL is None, reason="Windows PowerShell is not available")
GUARD = os.path.join(ROOT, "scripts", "p7f-guard.ps1")
MATRIX = os.path.join(ROOT, "scripts", "p7h-matrix.ps1")


def run(expression: str):
    cmd = f". '{GUARD}'; . '{MATRIX}'; {expression} | ConvertTo-Json -Compress -Depth 4"
    out = subprocess.run([POWERSHELL, "-NoProfile", "-NonInteractive", "-Command", cmd], capture_output=True, text=True, check=True).stdout
    return json.loads(out)


def text_of(*parts: str) -> str:
    with open(os.path.join(ROOT, *parts), encoding="utf-8") as f:
        return f.read()


@needs_powershell
@pytest.mark.parametrize("text,mib,abort", [("1601MiB / 2GiB", 1601.0, False), ("1900MiB / 2GiB", 1900.0, False), ("1842MiB / 2GiB", 1842.0, False),
                                            ("1.86GiB / 2GiB", 1904.6, True), ("2047MiB / 2GiB", 2047.0, True)])
def test_the_uc3_guard_aborts_above_1900_mib_and_names_uc3(text, mib, abort):
    v = run(f"Get-Uc3GuardVerdict -UsageText '{text}'")
    assert v["Abort"] is abort and v["Mib"] == mib
    assert (v["Reason"].startswith("UC3 memory guard: the UC3 container uses") and f"{mib:g}" in v["Reason"]) if abort else v["Reason"] == ""


@needs_powershell
def test_no_reading_of_the_uc3_container_gives_no_verdict_and_the_uc1_guard_is_unchanged():
    v = run("Get-Uc3GuardVerdict -UsageText ''")
    assert v["Abort"] is False and v["Mib"] is None
    assert run("Get-Uc1GuardVerdict -UsageText '1.86GiB / 2GiB'")["Reason"].startswith("UC1 memory guard")


@needs_powershell
def test_the_top_processes_are_ranked_by_the_cpu_seconds_between_two_snapshots_as_a_percent_of_the_machine():
    top = run("Get-ProcessCpuTop -Before @{a=10.0;b=5.0;Idle=900.0} -After @{a=16.0;b=5.5;c=1.0;Idle=999.0} -ElapsedSeconds 10 -Cores 20 -Top 2")
    assert [(t["Name"], t["Percent"]) for t in top] == [("a", 3.0), ("c", 0.5)]      # Idle is not a process; a name missing before counts from zero
    assert run("@(Get-ProcessCpuTop -Before @{a=1.0} -After @{a=2.0} -ElapsedSeconds 0 -Cores 4).Count") == 0


@needs_powershell
def test_the_host_cpu_line_names_the_total_and_the_top_processes():
    line = run("Format-HostCpuLine -TotalPercent 37.52 -Top @([pscustomobject]@{Name='vmmemWSL';Percent=21.34},[pscustomobject]@{Name='docker';Percent=3.0})")
    assert line == "host CPU 37.5% (Windows total); top 2 processes: vmmemWSL 21.3%, docker 3.0%"
    assert run("Format-HostCpuLine -TotalPercent 5 -Top @()").endswith("top 0 processes: none")


@needs_powershell
def test_the_windows_readings_return_a_total_and_a_snapshot_by_process_name():
    assert 0 <= run("Get-HostCpuTotal") <= 100
    assert run("(Get-ProcessCpuSnapshot).Count") > 5


def test_every_wait_checks_both_memory_guards_and_logs_the_host_cpu_every_60_seconds_in_the_new_runner_and_in_p7g():
    for script in ("p7h.ps1", "p7g.ps1"):
        text = text_of("scripts", script)
        wait = text.split("function Wait-Until")[1].split("function ReadLines")[0]
        assert "Test-Uc1Guard $what; Test-Uc3Guard $what" in wait and "-ge 15" in wait
        assert re.search(r"cpuLogged\)\.TotalSeconds -ge 60\) \{ Log-HostCpu \}", wait) or "-ge 60) { Log-HostCpu }" in wait
        assert re.search(r"function Test-Uc3Guard.*Get-Uc3GuardVerdict.*Stop-All", text, re.S)
        assert "Log-HostCpu -Start" in text                      # at the start of the session
        assert "1,900 MiB" in text or "UC3" in text


def test_the_uc3_container_is_the_one_the_guard_reads_while_a_uc3_job_runs():
    p7h = text_of("scripts", "p7h.ps1")
    assert "$script:uc3Name = $container" in p7h and "$script:uc3Name = $null" in p7h
    p7g = text_of("scripts", "p7g.ps1")
    assert "if ($container -like 'seismic-uc3-*') { $script:uc3Name = $container }" in p7g


@needs_powershell
def test_the_run_specs_of_the_matrix():
    s = run("ConvertTo-RunSpec -Text 'parquet:4:2+chain' -Kind uc1")
    assert (s["Name"], s["Format"], s["Mode"], s["Cores"], s["Rep"], s["Chain"], s["Warm"]) == ("parquet4r2", "parquet", "bounded", 4, 2, True, False)
    s = run("ConvertTo-RunSpec -Text 'avro:1:1' -Kind uc1")
    assert (s["Name"], s["Mode"], s["Chain"]) == ("avro1r1", "live", False)
    assert run("ConvertTo-RunSpec -Text 'warm' -Kind uc1")["Warm"] is True
    s = run("ConvertTo-RunSpec -Text 'live:2:1' -Kind uc3")
    assert (s["Name"], s["Format"], s["Mode"]) == ("uc3live2r1", "avro", "live")
    names = [x["Name"] for x in run("ConvertTo-RunSpecs -Kind uc1 -Texts @('warm,avro:1:1','parquet:2:1+chain')")]
    assert names == ["warm", "avro1r1", "parquet2r1"]          # a comma list in one string is split (powershell -File passes it so)


@needs_powershell
@pytest.mark.parametrize("bad,kind", [("avro:3:1", "uc1"), ("avro:1:1+chain", "uc1"), ("parquet:1", "uc1"), ("avro:1:0", "uc1"), ("live:8:1", "uc3"), ("bounded:1", "uc3")])
def test_a_wrong_run_spec_is_refused(bad, kind):
    r = subprocess.run([POWERSHELL, "-NoProfile", "-NonInteractive", "-Command", f". '{MATRIX}'; ConvertTo-RunSpec -Text '{bad}' -Kind {kind}"], capture_output=True, text=True)
    assert r.returncode != 0 or "unknown" in r.stderr or "belongs" in r.stderr


@needs_powershell
def test_a_run_listed_twice_is_refused():
    r = subprocess.run([POWERSHELL, "-NoProfile", "-NonInteractive", "-Command", f". '{MATRIX}'; $ErrorActionPreference='Stop'; ConvertTo-RunSpecs -Kind uc1 -Texts @('avro:1:1','avro:1:1')"],
                       capture_output=True, text=True)
    assert r.returncode != 0 and "twice" in r.stderr


def test_the_local_mode_threads_come_from_spark_local_cores_and_are_two_when_it_is_unset():
    text = text_of("scripts", "spark-submit.ps1")
    assert "$cores = if ($env:SPARK_LOCAL_CORES) { $env:SPARK_LOCAL_CORES } else { '2' }" in text
    assert '--master "local[$cores]"' in text and "'local[2]'" not in text
    assert "notmatch '^[1-9][0-9]?$'" in text           # a non-number never reaches spark-submit


def test_the_runner_writes_nothing_to_seismic_and_runs_only_scratch_names():
    text = text_of("scripts", "p7h.ps1")
    assert "$outRoot = \"$workBase/seismic\"" in text and "/spike/phase7/p7h-" in text
    assert "--output-root', '/seismic" not in text
    assert "p6.p7h-" in text and "seis." in text            # scratch topics only; the seis.* topics are counted before and after
    assert "-notmatch '^seismic-'" in text and "docker kill" in text and "name=-p7h-" in text      # only containers of this runner are killed, foreign ones are listed
