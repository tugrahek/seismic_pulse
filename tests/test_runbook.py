"""Phase 8h: docs/runbook.md names only scripts, files and parameters that exist (static; nothing is run)."""
import os
import re
import subprocess

from conftest import ROOT

RUNBOOK = open(os.path.join(ROOT, "docs", "runbook.md"), encoding="utf-8").read()
WRAPPERS = ("compose.ps1", "replay.ps1", "spark-submit.ps1")      # they pass their arguments on (to docker compose, a replay tool, a Spark job)


def ps1_params(path):
    cmd = ("$e=$null;$t=$null;$a=[System.Management.Automation.Language.Parser]::ParseFile('%s',[ref]$t,[ref]$e); "
           "if($a.ParamBlock){$a.ParamBlock.Parameters | %% { $_.Name.VariablePath.UserPath }}") % path
    out = subprocess.run(["powershell", "-NoProfile", "-Command", cmd], capture_output=True, text=True, timeout=120).stdout.split()
    return {o.lower() for o in out}


def test_every_path_in_the_runbook_exists():
    paths = set(re.findall(r"(?:\.\\|\b)((?:scripts|src|docs|docker|conf|sql|tests)[\\/][\w./\\-]+\.(?:ps1|py|sh|json|yml|md|xml|lock|sql))", RUNBOOK))
    assert len(paths) > 20
    missing = [p for p in sorted(paths) if not os.path.exists(os.path.join(ROOT, p.replace("\\", "/")))]
    assert missing == []


def test_every_parameter_of_a_powershell_script_in_the_runbook_exists():
    seen, bad = 0, []
    cache = {}
    for line in RUNBOOK.splitlines():
        for m in re.finditer(r"\.\\scripts\\([\w-]+\.ps1)((?:\s+[^|`#\n]*)?)", line):
            name = m.group(1)
            if name in WRAPPERS:
                continue
            params = cache.setdefault(name, ps1_params(os.path.join(ROOT, "scripts", name)))
            for p in re.findall(r"(?<![\w-])-([A-Za-z]\w+)", m.group(2)):
                seen += 1
                if p.lower() not in params:
                    bad.append((name, p))
    assert seen > 20 and bad == []


def test_the_options_of_the_scorer_and_the_jobs_exist():
    for m in re.finditer(r"scorer\.py([^\n`]*)", RUNBOOK):
        src = open(os.path.join(ROOT, "course-assets-v1", "scorer", "scorer.py"), encoding="utf-8").read()
        for o in re.findall(r"(--[\w-]+)", m.group(1)):
            assert f'"{o}"' in src, o
    launch = open(os.path.join(ROOT, "src", "seismic", "launch.py"), encoding="utf-8").read()
    for m in re.finditer(r"spark-submit\.ps1 (\w+)([^\n`]*)", RUNBOOK):
        src = open(os.path.join(ROOT, "src", "jobs", m.group(1) + ".py"), encoding="utf-8").read() + launch
        for o in re.findall(r"(--[\w-]+)", m.group(2)):
            assert f'"{o}"' in src, (m.group(1), o)


def test_the_demo_section_is_left_for_8i_and_untested_steps_are_marked():
    demo = re.search(r"^## 8\. Demo\n(.*?)(?=^## |\Z)", RUNBOOK, re.S | re.M)
    assert demo and demo.group(1).strip() and "completed in 8i" not in demo.group(1) and all(
        s in demo.group(1) for s in ("demo-run.ps1", "demo-hive.ps1", "demo-stop.ps1"))
    assert RUNBOOK.count("not yet tested from a clean clone") >= 2
    for bad in ("down -v\n", "docker volume rm "):
        assert bad not in RUNBOOK.split("Never run")[1].split("\n", 1)[1]           # only named as something never to run
