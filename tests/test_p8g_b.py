"""Phase 8g run b: the switch -DockerAlreadyStopped of scripts/p8g-run.ps1 (static; the other 8g scripts stay as they were for run a)."""
import os
import subprocess

from conftest import ROOT


def text():
    with open(os.path.join(ROOT, "scripts", "p8g-run.ps1"), encoding="utf-8") as f:
        return f.read().replace("\r\n", "\n")


def test_the_switch_only_checks_that_the_engine_is_down_and_never_stops_docker():
    t = text()
    code = "\n".join(l for l in t.splitlines() if not l.lstrip().startswith("#"))
    assert "[switch]$DockerAlreadyStopped" in t
    guard = "if ($DockerAlreadyStopped -and $engine) {"
    assert guard in code and "exit 3" in code.split(guard)[1].split("\n")[0]
    assert "if ($DockerAlreadyStopped -and $RestartDocker)" in code
    # the only place that stops Docker is the -RestartDocker branch, which the switch excludes
    assert code.count("& docker desktop stop") == 1 and code.index("& docker desktop stop") > code.index("if ($RestartDocker) {")
    assert "$S.docker_engine_down_at_start = $true" in code and "quit by hand" in code
    # the engine is probed read-only, before anything is started
    assert code.index("& docker info *> $null") < code.index(guard) < code.index("T0: scripts")


def test_p8g_run_still_parses():
    cmd = "$e=$null; [void][System.Management.Automation.Language.Parser]::ParseFile('%s',[ref]$null,[ref]$e); $e.Count" % os.path.join(ROOT, "scripts", "p8g-run.ps1")
    out = subprocess.run(["powershell", "-NoProfile", "-Command", cmd], capture_output=True, text=True, timeout=120)
    assert out.stdout.strip() == "0", out.stdout + out.stderr
