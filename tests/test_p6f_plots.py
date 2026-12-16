"""Phase 6f: the figures are drawn from the committed result files; the points and the numbers in the titles are those files' values."""
import os
import sys

import pytest

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "scripts"))
import p6f_plots  # noqa: E402

RESULTS = os.path.join(ROOT, "docs", "results")
needs_results = pytest.mark.skipif(not all(os.path.exists(os.path.join(RESULTS, f)) for f in p6f_plots.FILES.values()),
                                   reason="result files are not present")


@needs_results
def test_the_points_are_the_result_rows():
    res = p6f_plots.load_results(RESULTS)
    v = p6f_plots.validation_points(res)
    assert len(v) == res["training"]["metrics"]["validation_2018"]["n"]
    assert all(abs((est - mag) - r["error"]) < 1e-9 for (mag, est), r in zip(v, res["training"]["validation_rows"]))
    for key in ("m71", "m64"):
        pts = p6f_plots.window_points(res, key)
        assert pts and all(m >= 4.0 for m, _, _ in pts)
        assert sum(1 for p in pts if p[2]) <= res[key]["predictions"]["alerted"]


@needs_results
def test_bins_are_ordered_and_alerts_never_exceed_the_rows():
    res = p6f_plots.load_results(RESULTS)
    table = res["bias"]["by_catalog_magnitude"]
    bins = p6f_plots.bins_of(table)
    assert bins == ["0.0-3.0", "3.0-3.5", "3.5-4.0", "4.0-4.5", "4.5-5.0", "5.0+"]
    assert all(table[b]["alerted"] <= table[b]["n"] for b in bins)
    assert sum(table[b]["n"] for b in bins) == res["bias"]["all_matched"]["n"]
    assert sum(table[b]["alerted"] for b in bins) <= res["bias"]["predictions"]


@needs_results
def test_latency_rows_are_in_seconds_and_the_median_is_not_above_the_p95():
    res = p6f_plots.load_results(RESULTS)
    rows = p6f_plots.latency_rows(res)
    assert len(rows) == 3
    for _, sm, sp, em, ep in rows:
        assert 0 < sm <= sp and 0 < em <= ep
    assert round(rows[1][1], 2) == 2.94 and round(rows[2][3], 2) == 3.84


@needs_results
def test_the_figures_are_written(tmp_path):
    res = p6f_plots.load_results(RESULTS)
    p6f_plots.fig_estimate_vs_catalog(res, str(tmp_path / "a.png"))
    p6f_plots.fig_error_by_bin(res, str(tmp_path / "b.png"))
    p6f_plots.fig_alerts_by_bin(res, str(tmp_path / "c.png"))
    p6f_plots.fig_latency_runs(res, str(tmp_path / "d.png"))
    for n in "abcd":
        assert (tmp_path / f"{n}.png").stat().st_size > 10_000
