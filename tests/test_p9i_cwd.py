"""Phase 9i: the demo scripts work from a PowerShell window opened in any folder.

Set-Location moves only the PowerShell location, not the .NET process folder; [IO.File] calls with a relative path resolve against the
latter. In the owner's rehearsal of 2026-12-25 (try 1, window opened in C:\\WINDOWS\\System32, then cd to the project) demo-run failed in
Read-OomScan (scripts/p7f-guard.ps1). Each of the six scripts now sets [Environment]::CurrentDirectory right after Set-Location. The
PowerShell tests start Windows PowerShell 5.1 with its process folder outside the repository (System32, only read) and a temporary root."""
import os
import shutil
import subprocess

import pytest

from conftest import ROOT

SCRIPTS = ("demo-run", "demo-hive", "demo-start", "demo-stop", "report-hive", "p8j-drill")
FIX = "[Environment]::CurrentDirectory = $root"
POWERSHELL = shutil.which("powershell")
OUTSIDE = os.path.join(os.environ.get("SystemRoot", r"C:\Windows"), "System32")


def lines_of(name):
    return open(os.path.join(ROOT, "scripts", name + ".ps1"), encoding="utf-8-sig").read().splitlines()


@pytest.mark.parametrize("name", SCRIPTS)
def test_the_net_folder_is_set_directly_after_set_location(name):
    lines = lines_of(name)
    at = [i for i, l in enumerate(lines) if l.strip() == "Set-Location $root"]
    assert len(at) == 1, name
    assert lines[at[0] + 1].strip().startswith(FIX), name
    assert sum(FIX in l for l in lines) == 1, name


def oom_scan(tmp_path, with_fix):
    """Read-OomScan on a RELATIVE path after Set-Location to a temporary root, from a process folder outside the repository."""
    root = tmp_path / "root"
    (root / "out").mkdir(parents=True)
    (root / "out" / "uc1.log").write_text("WARN x\njava.lang.OutOfMemoryError: Java heap space\n", encoding="ascii")
    fix = next(l.strip() for l in lines_of("demo-run") if l.strip().startswith(FIX))  # the line exactly as the scripts have it
    script = tmp_path / "probe.ps1"
    script.write_text("\n".join([
        "$ErrorActionPreference = 'Stop'",
        f"$root = '{root}'",
        "Set-Location $root",
        fix if with_fix else "# (no .NET folder line)",
        f". '{os.path.join(ROOT, 'scripts', 'p7f-guard.ps1')}'",
        "$r = Read-OomScan -Path 'out\\uc1.log'",
        "'FOUND=' + $r.Found",
    ]) + "\n", encoding="ascii")
    return subprocess.run([POWERSHELL, "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(script)],
                          capture_output=True, text=True, timeout=120, cwd=OUTSIDE)


@pytest.mark.skipif(not POWERSHELL or not os.path.isdir(OUTSIDE), reason="needs Windows PowerShell 5.1")
def test_read_oomscan_finds_a_relative_file_from_any_start_folder(tmp_path):
    assert not os.path.normcase(OUTSIDE).startswith(os.path.normcase(ROOT))
    out = oom_scan(tmp_path, with_fix=True)
    assert out.returncode == 0, out.stdout + out.stderr
    assert "FOUND=True" in out.stdout and not out.stderr.strip(), out.stdout + out.stderr


@pytest.mark.skipif(not POWERSHELL or not os.path.isdir(OUTSIDE), reason="needs Windows PowerShell 5.1")
def test_without_the_line_the_same_call_fails_so_the_test_sees_the_bug(tmp_path):
    out = oom_scan(tmp_path, with_fix=False)
    assert "FOUND=True" not in out.stdout
    assert out.returncode != 0 and ("DirectoryNotFoundException" in out.stderr or "FileNotFoundException" in out.stderr
                                    or "Could not find" in out.stderr), out.stdout + out.stderr
