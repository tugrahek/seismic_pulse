"""Phase 7i step 0 (harness only, no job or default changed): the export at the end of a session runs under the wait guards (Export-Guarded of scripts/p7f-guard.ps1: a child
process watched by Wait-Until, so the power watchdog, both memory guards, the OOM scan and the host CPU log stay active) instead of a blocking call; the cells of the
late-data matrix (scripts/p7i-matrix.ps1) are run on simulated inputs."""
import json
import os
import re
import shutil
import subprocess

import pytest

from conftest import ROOT

POWERSHELL = shutil.which("powershell")
needs_powershell = pytest.mark.skipif(POWERSHELL is None, reason="Windows PowerShell is not available")
MATRIX = os.path.join(ROOT, "scripts", "p7i-matrix.ps1")


def text_of(*parts: str) -> str:
    with open(os.path.join(ROOT, *parts), encoding="utf-8") as f:
        return f.read()


def run(expression: str):
    out = subprocess.run([POWERSHELL, "-NoProfile", "-NonInteractive", "-Command", f". '{MATRIX}'; {expression} | ConvertTo-Json -Compress"], capture_output=True, text=True,
                         check=True).stdout
    return json.loads(out)


def test_the_export_is_a_child_process_watched_by_wait_until_with_a_failure_stopping_the_session():
    guard = text_of("scripts", "p7f-guard.ps1")
    fn = guard.split("function Export-Guarded")[1]
    assert "Start-Process powershell" in fn and "export-hdfs.ps1" in fn and "-RedirectStandardOutput" in fn
    assert re.search(r"Wait-Until \{ \$p\.HasExited \} \$TimeoutSec", fn)           # the guards of the caller run while the export runs
    assert re.search(r"if \(\$p\.ExitCode -ne 0\) \{ Stop-All", fn)
    assert "$stem`_out.txt" in fn and "$log`_export_" in fn                          # its log is under the session log: the OOM scan reads $log_*_out.txt files


@pytest.mark.parametrize("script", ["p7g.ps1", "p7h.ps1", "p7i.ps1"])
def test_no_session_script_exports_with_a_blocking_call_any_more(script):
    text = text_of("scripts", script)
    assert not re.search(r'^\s*& "\$PSScriptRoot\\export-hdfs\.ps1"', text, re.M)
    assert "Export-Guarded -Path" in text or script == "p7i.ps1" and "Export-Guarded" in text


def test_the_new_runner_has_the_guards_of_7h_in_every_wait_and_writes_only_scratch_names():
    text = text_of("scripts", "p7i.ps1")
    wait = text.split("function Wait-Until")[1].split("function ReadLines")[0]
    assert "Test-Uc1Guard $what; Test-Uc3Guard $what" in wait and "-ge 60) { Log-HostCpu }" in wait and "Find-Oom $what" in wait and "Get-WatchdogVerdict" in wait
    assert "Log-HostCpu -Start" in text and "-ExpectedHead" in text and "Check-Rules 'before'" in text and "Check-Rules 'after'" in text
    assert "/spike/phase7/p7i-" in text and "p6.p7i-" in text and "--output-root', '/seismic" not in text and "/seismic listing identical" in text
    assert "name=-p7i-" in text and "-notmatch '^seismic-'" in text                   # only its own containers are killed, foreign ones are listed
    assert "'--jitter'" in text and "--lateness-ms" in text and "$c.LatenessMs -ne 1000" in text      # the baseline cell passes no lateness switch


@needs_powershell
def test_the_cells_of_the_matrix():
    c = run("ConvertTo-CellSpec -Text 'j5l1' -Rep 2")
    assert (c["Name"], c["Cell"], c["Jitter"], c["LatenessMs"], c["Rep"], c["Baseline"]) == ("j5l1r2", "j5l1", 5, 1000, 2, False)
    c = run("ConvertTo-CellSpec -Text 'j0l1'")
    assert c["Baseline"] is True and c["Name"] == "j0l1r1"
    assert run("ConvertTo-CellSpec -Text 'j0l5'")["LatenessMs"] == 5000
    assert [x["Name"] for x in run("ConvertTo-CellSpecs -Texts @('j0l1,j5l5')")] == ["j0l1r1", "j5l5r1"]       # a comma list in one string is split


@needs_powershell
@pytest.mark.parametrize("bad", ["j0", "l1j0", "j-1l1", "j5l0", "jXl1"])
def test_a_wrong_cell_is_refused(bad):
    r = subprocess.run([POWERSHELL, "-NoProfile", "-NonInteractive", "-Command", f". '{MATRIX}'; $ErrorActionPreference='Stop'; ConvertTo-CellSpec -Text '{bad}'"], capture_output=True, text=True)
    assert r.returncode != 0 and ("unknown cell" in r.stderr or "lateness" in r.stderr)


@needs_powershell
def test_a_cell_listed_twice_is_refused():
    r = subprocess.run([POWERSHELL, "-NoProfile", "-NonInteractive", "-Command", f". '{MATRIX}'; $ErrorActionPreference='Stop'; ConvertTo-CellSpecs -Texts @('j0l1','j0l1')"], capture_output=True, text=True)
    assert r.returncode != 0 and "twice" in r.stderr
