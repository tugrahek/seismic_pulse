"""Phase 8d, B3 prep: the C: free space guard of the block driver (scripts/p8d.ps1) and of every wait of the session script (scripts/p7g.ps1, via -MinFreeGB).
No cluster. The verdict function of scripts/p7f-guard.ps1 is run in Windows PowerShell on simulated values; the rest is pinned in the text of the scripts."""
import json
import os
import shutil
import subprocess

import pytest

from conftest import ROOT

POWERSHELL = shutil.which("powershell")
needs_powershell = pytest.mark.skipif(POWERSHELL is None, reason="Windows PowerShell is not available")
GUARD = os.path.join(ROOT, "scripts", "p7f-guard.ps1")


def text(name: str) -> str:
    with open(os.path.join(ROOT, "scripts", name), encoding="utf-8") as f:
        return f.read().replace("\r\n", "\n")


def verdict(free: float, minimum=None):
    arg = "" if minimum is None else f" -MinGB {minimum}"
    cmd = f". '{GUARD}'; Get-CFreeVerdict -FreeGB {free}{arg} | ConvertTo-Json -Compress"
    out = subprocess.run([POWERSHELL, "-NoProfile", "-NonInteractive", "-Command", cmd], capture_output=True, text=True, check=True).stdout
    return json.loads(out)


@needs_powershell
def test_below_the_limit_the_verdict_is_an_abort_that_names_the_free_space_and_the_limit():
    v = verdict(8.9, 9)
    assert v["Abort"] is True and "8.9 GB" in v["Reason"] and "less than 9 GB" in v["Reason"] and "C:" in v["Reason"]


@needs_powershell
@pytest.mark.parametrize("free,minimum", [(9.0, 9), (10.64, 9), (200, 9)])
def test_at_or_above_the_limit_nothing_is_aborted(free, minimum):
    v = verdict(free, minimum)
    assert v["Abort"] is False and v["Reason"] == ""


@needs_powershell
def test_without_a_limit_the_guard_is_off_so_that_the_7g_behaviour_stays():
    assert verdict(0.5)["Abort"] is False
    assert verdict(0.5, 0)["Abort"] is False


def test_p7g_has_the_limit_as_a_parameter_that_is_off_by_default_and_never_assigned_by_name():
    t = text("p7g.ps1")
    assert "[double]$MinFreeGB = 0)" in t
    assert "$script:cGuardGB = $MinFreeGB" in t
    assert "$MinFreeGB =" not in t.replace("[double]$MinFreeGB = 0", "")              # no variable of the name of the parameter (case-insensitive names)
    assert "if ($free -lt 8) { Say 'less than 8 GB free on C: stopped'; exit 3 }" in t   # the 8 GB of the start stay as they were
    assert "if ($MinFreeGB -gt 0 -and $free -lt $MinFreeGB)" in t


def test_every_wait_of_p7g_checks_the_free_space_of_c_every_30_seconds_and_aborts_the_session_cleanly():
    t = text("p7g.ps1")
    wait = t.split("function Wait-Until")[1].split("function ReadLines")[0]
    assert "-ge 30) { $lastDisk = $now; Test-CFreeGuard $what }" in wait
    guard = t.split("function Test-CFreeGuard")[1].split("function Wait-Until")[0]
    assert "if ($script:cGuardGB -le 0) { return }" in guard
    assert "Get-CFreeVerdict" in guard and "if ($v.Abort) { Stop-All" in guard             # Stop-All: producers and jobs killed, listing, compose stop, exit 1
    assert "Test-Uc1Guard $what; Test-Uc3Guard $what" in wait                              # the memory guards of 7g are as they were


def test_p7g_logs_c_free_at_the_end_of_the_session_before_the_cluster_is_stopped():
    t = text("p7g.ps1")
    end = t.split("# ---------------------------------------------------------------------------------------------- start of a session")[1]
    assert end.index("C: free {0} GB at the start") < end.index('compose.ps1" stop *> "$log`_compose_stop.txt"')


def test_the_driver_defaults_to_9_gb_passes_it_on_and_checks_before_every_session_and_at_the_start_of_the_block():
    t = text("p8d.ps1")
    assert "[double]$MinFreeGB = 9" in t
    assert t.count("'-LightListing', '-MinFreeGB', \"$MinFreeGB\")") == 2                  # the dry run and the real session of the block
    run_session = t.split("function Run-Session")[1].split("for ($i = 0; $i -lt $plan.Count; $i++) {\n    $p = $plan[$i]\n    $elapsed")[0]
    assert run_session.index("if ($cFree -lt $MinFreeGB)") < run_session.index("& powershell @a")      # checked before the session is started
    assert "is NOT started: C: free" in run_session and "Stop-Block" in run_session and "return $false" in run_session
    assert "C: free {2} GB (at the start {3} GB)" in run_session                             # at the end of the session
    assert 'Say "C: free $(Free-C) GB, guard $MinFreeGB GB"' in t


@pytest.mark.skipif(not POWERSHELL or not os.path.exists(os.path.join(ROOT, ".venv", "Scripts", "python.exe")), reason="needs PowerShell and the project venv")
def test_the_dry_run_prints_the_guard_and_hands_it_to_every_session(tmp_path):
    exp = tmp_path / "e.json"
    stations = [f"CI.S{i:02d}..HHZ" for i in range(40)]
    exp.write_text(json.dumps({"stations": stations, "days": {d: {"files": {s: 80_990 + i for i, s in enumerate(stations)}, "gaps": []} for d in ("2019-07-14", "2019-07-15")}}))
    man = tmp_path / "m.json"
    man.write_text(json.dumps({"files": [{"file": f"X{s}{2019195 + i}.ms", "seed_id": s, "ok": True} for i in range(2) for s in stations]}))
    r = subprocess.run([POWERSHELL, "-NoProfile", "-File", os.path.join(ROOT, "scripts", "p8d.ps1"), "-Days", "2019-07-14,2019-07-15", "-Tag", "t", "-ExpectedHead", "abcdef0",
                        "-Expected", str(exp), "-Manifest", str(man), "-DryRun"], capture_output=True, text=True, timeout=120, cwd=ROOT)
    assert r.returncode == 0, r.stdout + r.stderr
    assert "no session below 9 GB free on C:" in r.stdout
    sessions = [ln for ln in r.stdout.splitlines() if "scripts\\p7g.ps1" in ln]
    assert len(sessions) == 4 and all("-MinFreeGB 9" in ln for ln in sessions)
    assert not os.path.exists(os.path.join(ROOT, "out", "p8d", "t_block.txt"))
