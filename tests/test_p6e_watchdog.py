"""Phase 6e: the power watchdog of the latency windows (scripts/p6e-watchdog.ps1) fires on a battery line and on a gap between two polls, and
stays quiet otherwise. The verdict function is run in Windows PowerShell on simulated inputs; the whole abort path is exercised by
`p6e.ps1 -Stage selftest` (P6E_SIMULATE=offline|gap), whose result is in the 6e results."""
import json
import os
import shutil
import subprocess

import pytest

from conftest import ROOT

POWERSHELL = shutil.which("powershell")
pytestmark = pytest.mark.skipif(POWERSHELL is None, reason="Windows PowerShell is not available")
SCRIPT = os.path.join(ROOT, "scripts", "p6e-watchdog.ps1")


def verdicts(cases):
    calls = "; ".join(f"Get-WatchdogVerdict -StepSeconds {step} -PowerLine {line}" for step, line in cases)
    cmd = f". '{SCRIPT}'; @({calls}) | ConvertTo-Json -Compress"
    out = subprocess.run([POWERSHELL, "-NoProfile", "-NonInteractive", "-Command", cmd], capture_output=True, text=True, check=True).stdout
    data = json.loads(out)
    return data if isinstance(data, list) else [data]


def test_a_quiet_poll_on_mains_does_not_abort():
    (v,) = verdicts([(1.0, "'Online'")])
    assert v["Abort"] is False and v["Reason"] == ""


def test_the_power_line_is_only_judged_when_it_was_read():
    (v,) = verdicts([(1.0, "$null")])
    assert v["Abort"] is False


@pytest.mark.parametrize("line", ["Offline", "Unknown"])
def test_a_power_line_that_is_not_online_aborts(line):
    (v,) = verdicts([(1.0, f"'{line}'")])
    assert v["Abort"] is True and line in v["Reason"] and "battery" in v["Reason"]


def test_a_gap_of_more_than_60_s_between_two_polls_aborts_and_60_s_does_not():
    ok, gap = verdicts([(60.0, "'Online'"), (60.5, "'Online'")])
    assert ok["Abort"] is False
    assert gap["Abort"] is True and "time gap of 60 s" in gap["Reason"] and "suspension" in gap["Reason"]


def test_a_gap_aborts_even_when_the_power_line_was_not_read():
    (v,) = verdicts([(3600, "$null")])
    assert v["Abort"] is True


def test_the_script_parses_and_wires_the_watchdog_into_the_waiting_loop():
    cmd = ("$e = $null; $t = $null; [void][System.Management.Automation.Language.Parser]::ParseFile('" + os.path.join(ROOT, "scripts", "p6e.ps1")
           + "', [ref]$t, [ref]$e); $e.Count")
    out = subprocess.run([POWERSHELL, "-NoProfile", "-NonInteractive", "-Command", cmd], capture_output=True, text=True, check=True).stdout.strip()
    assert out == "0"
    text = open(os.path.join(ROOT, "scripts", "p6e.ps1"), encoding="utf-8").read()
    assert "Get-WatchdogVerdict" in text and "Abort-Stage" in text and "p6e-watchdog.ps1" in text
