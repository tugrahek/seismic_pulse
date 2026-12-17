"""Phase 7f: the replay containers have a memory limit that one variable (REPLAY_MEMORY) overrides; the default itself is tested in test_p7f_defaults.py."""
import os

from conftest import ROOT


def text_of(*parts: str) -> str:
    with open(os.path.join(ROOT, *parts), encoding="utf-8") as f:
        return f.read()


def test_the_memory_limit_of_the_replay_container_comes_from_one_variable():
    ps = text_of("scripts", "replay.ps1")
    assert "$memory = if ($env:REPLAY_MEMORY) { $env:REPLAY_MEMORY } else {" in ps
    assert "--memory $memory --network seismic_default" in ps
    assert "--memory 512m" not in ps


def test_only_the_7f_runner_sets_the_variable_and_only_from_its_switch():
    runner = text_of("scripts", "p7f.ps1")
    assert "if ($ProducerMemory) { $env:REPLAY_MEMORY = $ProducerMemory }" in runner and "$env:REPLAY_MEMORY = $null" in runner
    assert "[string]$ProducerMemory = ''" in runner
