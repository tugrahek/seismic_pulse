"""Phase 7f revision 2: the defaults of the live configuration (reference producers 768m, UC1 driver heap 640m) and the explicit way back to the earlier values."""
import os
import re

from conftest import ROOT


def text_of(*parts: str) -> str:
    with open(os.path.join(ROOT, *parts), encoding="utf-8") as f:
        return f.read()


def test_the_reference_producers_default_to_768m_and_512m_is_an_explicit_setting():
    ps = text_of("scripts", "replay.ps1")
    assert "$memory = if ($env:REPLAY_MEMORY) { $env:REPLAY_MEMORY } else { '768m' }" in ps
    assert "REPLAY_MEMORY=512m restores the earlier limit" in ps
    assert "'512m' }" not in ps


def test_uc1_defaults_to_a_640m_driver_heap_other_jobs_keep_896m_and_one_variable_restores_the_old_heap():
    ps = text_of("scripts", "spark-submit.ps1")
    line = "$driverMemory = if ($env:SPARK_DRIVER_MEMORY) { $env:SPARK_DRIVER_MEMORY } elseif ($job -eq 'uc1_triggers') { '640m' } else { '896m' }"
    assert line in ps
    assert "SPARK_DRIVER_MEMORY=896m restores the earlier heap of UC1" in ps
    assert "--driver-memory $driverMemory" in ps


def test_the_7f_runner_uses_both_defaults_and_stops_on_a_java_memory_error():
    runner = text_of("scripts", "p7f.ps1")
    # UC1 gets no heap setting from the runner: the default of spark-submit.ps1 applies
    assert re.search(r"Start-Spark \$script:jobName '' \(@\('uc1_triggers'\)", runner)
    assert "'896m'" not in runner and "'512m'" not in runner
    assert "Read-OomScan" in runner and "Find-Oom $what" in runner   # the scan itself is tested in test_p7f_harness.py
    assert "uc1 driver heap: default of spark-submit.ps1, producers: default of replay.ps1" in runner
