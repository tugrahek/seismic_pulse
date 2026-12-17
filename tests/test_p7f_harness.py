"""Phase 7f revision 3: harness only. (a) the samplers run for the length of the stage plus 10 minutes (they stopped after a fixed 3,600 s, which left the last
5 minutes of an hour run unsampled); (b) the UC1 memory guard aborts a session above 1,900 MiB. The helpers of scripts/p7f-guard.ps1 are run in Windows
PowerShell on simulated inputs."""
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


def run(expression: str):
    cmd = f". '{GUARD}'; {expression} | ConvertTo-Json -Compress"
    out = subprocess.run([POWERSHELL, "-NoProfile", "-NonInteractive", "-Command", cmd], capture_output=True, text=True, check=True).stdout
    return json.loads(out)


def text_of(*parts: str) -> str:
    with open(os.path.join(ROOT, *parts), encoding="utf-8") as f:
        return f.read()


@needs_powershell
def test_the_samplers_of_an_hour_run_cover_the_lead_the_hour_the_drain_and_a_10_minute_margin():
    seconds = run("Get-SamplerSeconds -Kind gate -Minutes 60 -LeadSeconds 300")
    assert seconds >= 300 + 60 * 60 + 600           # lead + replay + 10 minutes: the old fixed 3,600 s ended 5 minutes before the replay
    assert seconds > 3600 + 300


@needs_powershell
@pytest.mark.parametrize("kind", ["gate", "day1", "day2", "uc3", "serve"])
def test_every_stage_has_a_sampler_length_with_the_10_minute_margin_on_top_of_its_waits(kind):
    assert run(f"Get-SamplerSeconds -Kind {kind}") >= 600 + 3600 if kind != "gate" else run(f"Get-SamplerSeconds -Kind {kind} -Minutes 0 -LeadSeconds 0") >= 600 + 2740
    assert run(f"Get-SamplerSeconds -Kind {kind} -MarginSeconds 0") + 600 == run(f"Get-SamplerSeconds -Kind {kind}")


@needs_powershell
@pytest.mark.parametrize("text,mib,abort", [("1601MiB / 2GiB", 1601.0, False), ("1899.9MiB / 2GiB", 1899.9, False), ("1.86GiB / 2GiB", 1904.6, True),
                                            ("2047MiB / 2GiB", 2047.0, True), ("1900MiB / 2GiB", 1900.0, False)])
def test_the_uc1_guard_aborts_above_1900_mib_and_names_the_reading(text, mib, abort):
    v = run(f"Get-Uc1GuardVerdict -UsageText '{text}'")
    assert v["Abort"] is abort and v["Mib"] == mib
    assert (("UC1 memory guard" in v["Reason"]) and (f"{mib:g}" in v["Reason"])) if abort else v["Reason"] == ""


@needs_powershell
def test_no_reading_gives_no_verdict():
    v = run("Get-Uc1GuardVerdict -UsageText ''")
    assert v["Abort"] is False and v["Mib"] is None


def test_the_runner_passes_the_derived_length_to_both_samplers_has_no_fixed_one_and_checks_the_guard_in_every_wait():
    runner = text_of("scripts", "p7f.ps1")
    assert runner.count("'--max-seconds', \"$(Get-SamplerSeconds $Kind $Minutes $LeadSeconds)\"") == 2
    assert "3600)" not in runner.split("function Start-Sampler")[1].split("function Stop-Sampler")[0]
    wait = runner.split("function Wait-Until")[1].split("function ReadLines")[0]
    assert "Test-Uc1Guard $what" in wait and "-ge 15" in wait
    assert re.search(r"function Test-Uc1Guard.*Get-Uc1GuardVerdict.*Stop-All", runner, re.S)
    assert "[string]$ExpectedHead = 'a3398ad'" in runner and "$expectedHead = $ExpectedHead" in runner


@needs_powershell
def test_the_memory_error_scan_reads_only_new_bytes_and_finds_a_phrase_cut_by_two_reads(tmp_path):
    log = tmp_path / "job_out.txt"
    log.write_text("all fine\n" * 5, encoding="ascii")
    first = run(f"Read-OomScan -Path '{log}' -Position 0")
    assert first["Found"] is False and first["Position"] >= len(log.read_bytes()) - 32
    with open(log, "a", encoding="ascii") as f:
        f.write("java.lang.OutOf")                       # a read can end inside the phrase
    mid = run(f"Read-OomScan -Path '{log}' -Position {first['Position']}")
    assert mid["Found"] is False
    with open(log, "a", encoding="ascii") as f:
        f.write("MemoryError: Java heap space\n")
    last = run(f"Read-OomScan -Path '{log}' -Position {mid['Position']}")
    assert last["Found"] is True
    again = run(f"Read-OomScan -Path '{log}' -Position {len(log.read_bytes())}")
    assert again["Found"] is False and again["Position"] == len(log.read_bytes())


@needs_powershell
def test_the_scan_finds_gc_overhead_and_ignores_a_missing_log(tmp_path):
    log = tmp_path / "x_err.txt"
    log.write_text("java.lang.OutOfMemoryError: GC overhead limit exceeded\n".replace("OutOfMemoryError", "Error"), encoding="ascii")
    assert run(f"Read-OomScan -Path '{log}'")["Found"] is True
    assert run(f"Read-OomScan -Path '{tmp_path / 'missing.txt'}'")["Found"] is False


def test_the_events_line_is_written_with_retries():
    say = text_of("scripts", "p7f.ps1").split("function Say")[1].split("function My-Producers")[0]
    assert "$i -lt 25" in say and "-ErrorAction Stop" in say and "Start-Sleep -Milliseconds 200" in say
