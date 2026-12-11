"""The trigger of a run: bounded reads what is there, live rolls its files every sink.live_trigger_seconds."""
import pytest

from seismic.config import Config

CONFIG = Config({"sink": {"live_trigger_seconds": 10, "max_records_per_file": 500000}})


def test_the_rule_file_sets_the_default_interval():
    assert CONFIG.trigger("live") == {"processingTime": "10 seconds"}


def test_an_interval_can_be_given_for_a_run():
    assert CONFIG.trigger("live", 60) == {"processingTime": "60 seconds"}


def test_a_bounded_run_ignores_the_interval():
    assert CONFIG.trigger("bounded") == CONFIG.trigger("bounded", 60) == {"availableNow": True}


@pytest.mark.parametrize("seconds", [0, -5])
def test_an_interval_below_one_second_is_refused(seconds):
    with pytest.raises(ValueError):
        CONFIG.trigger("live", seconds)
