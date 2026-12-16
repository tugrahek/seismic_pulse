"""Phase 6e: the figures and the memory write-up are drawn from the result files; the numbers they use are those files' numbers."""
import json
import os
import sys

import pytest

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "scripts"))
import p6e_memory  # noqa: E402
import p6e_plots  # noqa: E402

RESULTS = os.path.join(ROOT, "docs", "results")
needs_results = pytest.mark.skipif(not os.path.exists(os.path.join(RESULTS, "p6e-m64-b-latency.json")), reason="latency results are not present")


@needs_results
def test_the_lead_time_rows_are_the_result_values_and_the_five_second_case_is_four_seconds_later():
    results = p6e_plots.load_results(RESULTS)
    for label, res in results.items():
        event = p6e_plots.alerted_event(res, label)
        rows = p6e_plots.lead_rows(event)
        assert [r[1] for r in rows] == sorted(r[1] for r in rows)
        for city, l1, l5 in rows:
            assert l1 == event["lead_time_s"][city] and round(l1 - l5, 2) == 4.0


@needs_results
def test_the_figures_are_written(tmp_path):
    results = p6e_plots.load_results(RESULTS)
    p6e_plots.fig_lead_times(results, str(tmp_path / "a.png"))
    p6e_plots.fig_latency(results, str(tmp_path / "b.png"))
    assert (tmp_path / "a.png").stat().st_size > 10_000 and (tmp_path / "b.png").stat().st_size > 10_000


def test_an_event_without_an_alert_has_no_lead_time_row():
    res = {"events_m4_or_more": [{"magnitude": 6.4, "event_id": "E", "matched_row": {"alerted": False}}]}
    assert p6e_plots.alerted_event(res, "M6.4") is None


def test_memory_units_and_spacing():
    assert p6e_memory.mib("2014MiB") == 2014 and p6e_memory.mib("1.5GiB") == 1536 and p6e_memory.mib("1024KiB") == 1
    s = [("2026-12-14T22:00:00", 1.0), ("2026-12-14T22:00:04", 2.0), ("2026-12-14T22:00:08", 3.0)]
    assert p6e_memory.spacing_s(s) == 4.0
