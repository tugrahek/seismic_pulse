"""Phase 9e: the clean-clone fixes (static; nothing is run, no Maven, no Docker)."""
import os
import re
import subprocess

from conftest import ROOT


def read(*p):
    return open(os.path.join(ROOT, *p), encoding="utf-8").read()


def test_spark_jars_script_parses_and_copies_exactly_the_locked_jars():
    path = os.path.join(ROOT, "scripts", "spark-jars.ps1")
    cmd = ("$e=$null;$t=$null;$null=[System.Management.Automation.Language.Parser]::ParseFile('%s',[ref]$t,[ref]$e); $e.Count") % path
    out = subprocess.run(["powershell", "-NoProfile", "-Command", cmd], capture_output=True, text=True, timeout=120).stdout.strip()
    assert out == "0"
    s = read("scripts", "spark-jars.ps1")
    assert "docker\\spark\\jars.lock" in s and "docker\\spark\\pom.xml" in s and "cache\\jars" in s
    assert "'-DincludeScope=runtime'" in s and '"-DoutputDirectory=$all"' in s and '"-Dmaven.repo.local=$repo"' in s   # quoted for PowerShell
    assert "Get-FileHash" in s and "exit 1" in s
    lock = [l.split() for l in read("docker", "spark", "jars.lock").splitlines() if l and not l.startswith("#")]
    assert len(lock) == 5 and all(re.fullmatch(r"[0-9a-f]{64}", l[0]) and l[2].endswith(".jar") for l in lock)


def test_setup_documents_name_no_absolute_host_path_and_point_to_the_script():
    for doc in (("README.md",), ("docs", "runbook.md"), ("docs", "ROADMAP.md"), ("docker", "spark", "pom.xml")):
        assert not re.search(r"(?i)\b[cd]:\\(seismic_pulse|sp_clean|users)", read(*doc)), doc
    assert "spark-jars.ps1" in read("docs", "runbook.md") and "spark-jars.ps1" in read("README.md") and "spark-jars.ps1" in read("docker", "spark", "pom.xml")
    assert " ^\n" not in read("docker", "spark", "pom.xml")


def test_the_runbook_states_what_the_clean_clone_check_covered():
    rb = read("docs", "runbook.md")
    sec2 = rb.split("## 2. First-time setup from a clean clone", 1)[1].split("## 3.", 1)[0]
    assert "Tested from a clean clone on 2026-12-24" in sec2 and "Not tested from a clean clone:" in sec2
    # 9i, 9j: the measured result from the extracted submission archive with the Dev files only replaces the 9e clone result
    assert "From the extracted submission archive with only the Dev files of step 6" in sec2
    assert "1,289 passed, 15 skipped, 0 failed" in sec2 and "test_p8d_tiebreak.py" in sec2 and "1,261" not in sec2 and "1,280" not in sec2
    assert "Maven" in rb.split("## 2.", 1)[0]
