"""Phase 9j: the drop rule of C: in the demo (scripts/demo-run.ps1) no longer stops a healthy run.

In the owner's run of 2026-12-26 (tag 20261226-003737) C: had 200.94 GB free at the start; during the final steps it had lost 1.12 GB
(the screen recording is the likely cause, not a proven one) and the fixed rule "a drop of more than 1.0 GB since the start" stopped the run.
That rule dates from a time when C: had less than 10 GB free. Get-CDropVerdict (scripts/p7f-guard.ps1) now aborts only if the drop is more
than 1.0 GB AND less than 20 GB is free; otherwise demo-run prints one note and goes on. The absolute limit -MinFreeGB (4) is unchanged.
No cluster: the function and the lines of demo-run that use it run in Windows PowerShell 5.1 on simulated values."""
import json
import os
import shutil
import subprocess

import pytest

from conftest import ROOT

POWERSHELL = shutil.which("powershell")
needs_powershell = pytest.mark.skipif(POWERSHELL is None, reason="Windows PowerShell is not available")
GUARD = os.path.join(ROOT, "scripts", "p7f-guard.ps1")
CALL = "$vd = Get-CDropVerdict -BeforeGB $script:cBefore -FreeGB $cf"


def text(name):
    with open(os.path.join(ROOT, "scripts", name), encoding="utf-8-sig") as f:
        return f.read().replace("\r\n", "\n")


def code(name):
    return "\n".join(l for l in text(name).splitlines() if not l.lstrip().startswith("#"))


def ps(script):
    out = subprocess.run([POWERSHELL, "-NoProfile", "-NonInteractive", "-Command", script], capture_output=True, text=True, timeout=120)
    assert out.returncode == 0, out.stdout + out.stderr
    return json.loads(out.stdout)


def verdict(before, now):
    return ps(f". '{GUARD}'; Get-CDropVerdict -BeforeGB {before} -FreeGB {now} | ConvertTo-Json -Compress")


@needs_powershell
@pytest.mark.parametrize("before,now,note", [(200.94, 199.82, True), (21.5, 20.2, True), (10.0, 9.5, False)])
def test_the_run_continues(before, now, note):
    v = verdict(before, now)
    assert v["Abort"] is False and v["Reason"] == ""
    assert bool(v["Note"]) is note
    if note:
        assert "dropped by" in v["Note"] and "goes on" in v["Note"] and "20 GB or more" in v["Note"]


@needs_powershell
def test_a_drop_of_more_than_1_gb_with_less_than_20_gb_free_aborts():
    v = verdict(20.5, 19.3)
    assert v["Abort"] is True and v["Note"] == ""
    assert "C: free dropped by" in v["Reason"] and "less than 20 GB is free" in v["Reason"] and "more than 1 GB" in v["Reason"]


def test_demo_run_uses_the_new_function_and_not_the_old_fixed_condition():
    c = code("demo-run.ps1")
    assert c.count(CALL) == 1 and "if ($vd.Abort) { Stop-All $vd.Reason }" in c
    assert "($script:cBefore - $cf) -gt 1.0" not in c and "(rule: 1.0 GB)" not in c
    assert "Get-CFreeVerdict -FreeGB $cf -MinGB $MinFreeGB" in c and "[double]$MinFreeGB = 4" in c      # the absolute limit stays
    assert "$script:cDropNoted = $false" in c
    assert "a drop of more than 1.0 GB stops the run only while less than 20 GB is free" in c                # the start line
    head = text("demo-run.ps1").split("param(")[0]
    assert "a drop of more than 1.0 GB since the start while less than 20 GB is free" in head and "Get-CDropVerdict" in head


def test_the_guard_keeps_its_existing_functions():
    g = text("p7f-guard.ps1")
    assert g.count("function Get-CFreeVerdict") == 1 and g.count("function Get-CDropVerdict") == 1
    assert g.index("function Get-CFreeVerdict") < g.index("function Get-CDropVerdict") < g.index("function Get-Uc3GuardVerdict")


def test_the_other_demo_scripts_have_no_drop_rule():
    for name in ("demo-hive.ps1", "demo-start.ps1", "demo-stop.ps1"):
        c = code(name)
        assert "Get-CDropVerdict" not in c and "cBefore" not in c and "dropped" not in c, name


def demo_lines():
    """The three lines of demo-run.ps1 that apply the drop rule, exactly as they are in the script."""
    lines = [l.strip() for l in text("demo-run.ps1").splitlines()]
    i = lines.index(CALL)
    block = lines[i:i + 3]
    assert block[1] == "if ($vd.Abort) { Stop-All $vd.Reason }"
    assert block[2] == "if ($vd.Note -and -not $script:cDropNoted) { $script:cDropNoted = $true; Say $vd.Note }"
    return block


def run_polls(before, frees):
    body = "; ".join(demo_lines())
    script = "\n".join([
        f". '{GUARD}'",
        f"$script:cBefore = {before}; $script:cDropNoted = $false",
        "$said = New-Object System.Collections.ArrayList; $stops = New-Object System.Collections.ArrayList",
        "function Say([string]$m) { [void]$said.Add($m) }",
        "function Stop-All([string]$why) { [void]$stops.Add($why) }",
        f"foreach ($cf in @({', '.join(str(f) for f in frees)})) {{ {body} }}",
        "@{ said = @($said); stops = @($stops) } | ConvertTo-Json -Compress",
    ])
    r = ps(script)
    return [s for s in (r["said"] or []) if s], [s for s in (r["stops"] or []) if s]


@needs_powershell
def test_the_note_is_printed_only_once_and_the_run_is_not_stopped():
    said, stops = run_polls(200.94, [200.5, 199.9, 199.82, 199.5, 198.0, 197.2])
    assert len(said) == 1 and "dropped by" in said[0] and stops == []


@needs_powershell
def test_below_20_gb_the_same_lines_stop_the_run():
    said, stops = run_polls(21.5, [21.0, 20.2, 19.3])
    assert len(said) == 1 and len(stops) == 1 and "less than 20 GB is free" in stops[0]
