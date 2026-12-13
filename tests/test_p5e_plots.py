"""Phase 5e: the figures of scripts/p5e_plots.py show only numbers that are in docs/results (recorded by `Shown`), the ROC area is the AUC
of the metrics module, the committed figures are small PNG files."""
import json
import os
import sys

import numpy as np
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "scripts"))
sys.path.insert(0, os.path.join(ROOT, "src"))
import p5e_plots as pl  # noqa: E402
from seismic import uc3_metrics  # noqa: E402

EXPORT = os.path.join(ROOT, "out", "export", "p5d-d1-after")
FIGURES = os.path.join(ROOT, "docs", "figures", "uc3")


def independent_lookup(path):
    """Reads the value again from the file itself, not through the module's own loader."""
    with open(os.path.join(ROOT, "docs", "results", pl.FILES[path[0]]), encoding="utf-8") as fh:
        node = json.load(fh)
    for part in path[1:]:
        node = node[part]
    return node


def check_log(sh):
    assert sh.log, "the figure shows no number from the results"
    for entry in sh.log:
        value = independent_lookup(tuple(entry["path"]))
        shown = f"{value:,.{entry['decimals']}f}" if entry["thousands"] else f"{value:.{entry['decimals']}f}"
        assert entry["text"] == shown, entry


def check_texts(fig, sh):
    shown = sh.tokens
    for text in pl.figure_texts(fig):
        for token in pl.numeric_tokens(text):
            assert token in shown, f"{token!r} in {text!r} is not a value of the result files"


def test_skill_and_log_loss_figure_shows_only_values_of_the_json():
    results = pl.load_results()
    sh = pl.Shown(results)
    fig = pl.fig_skill_logloss(sh)
    check_log(sh)
    check_texts(fig, sh)
    assert len(sh.log) == 8                                   # two sets x two years x (skill, log loss)
    pl.plt.close(fig)


def test_a_number_that_is_not_from_the_results_is_caught():
    results = pl.load_results()
    sh = pl.Shown(results)
    fig = pl.fig_skill_logloss(sh)
    fig.axes[0].set_title("Brier skill 0.123")
    with pytest.raises(AssertionError):
        check_texts(fig, sh)
    pl.plt.close(fig)


def test_cell_ids_and_magnitude_labels_are_names_not_numbers():
    assert pl.numeric_tokens("Ridgecrest cell 35.5_-118.0, the M6.4 and M7.1") == []
    assert pl.numeric_tokens("Brier 0.01477, 204,400 cell-slots, 140 cells, 2019-07-04 18:00") == ["0.01477", "204,400", "140"]


def test_roc_area_equals_auc_with_ties():
    rng = np.random.default_rng(3)
    p = np.round(rng.random(5000), 1)                         # many ties
    y = (rng.random(5000) < 0.1 + 0.5 * p).astype(int)
    fpr, tpr, area = pl.roc(p, y)
    assert abs(area - uc3_metrics.auc(p, y)) < 1e-12
    assert fpr[0] == 0 and tpr[0] == 0 and fpr[-1] == 1 and tpr[-1] == 1
    assert (np.diff(fpr) >= 0).all() and (np.diff(tpr) >= 0).all()


@pytest.fixture(scope="module")
def evaluation():
    if not os.path.isdir(os.path.join(EXPORT, "seismic", "side", "uc3_evaluation")):
        pytest.skip("export of the 5d run not present (out/export/p5d-d1-after)")
    return pl.load_evaluation(EXPORT)


def test_rows_of_the_export_reproduce_the_json(evaluation):
    results = pl.load_results()
    assert len(evaluation["p"]) == 408_800
    assert pl.verify(evaluation, results)["max_abs_difference"] < 1e-9


def test_every_figure_text_number_is_a_json_value(evaluation):
    results = pl.load_results()
    figures = pl.build_figures(evaluation, results)
    assert [name for name, _, _ in figures] == ["fig1_reliability_2019.png", "fig2_skill_and_log_loss.png", "fig3_roc_2019.png",
                                                "fig4_ridgecrest_cell_2019.png", "fig5_map_after_m64.png"]
    for name, fig, sh in figures:
        check_texts(fig, sh)
        if name != "fig4_ridgecrest_cell_2019.png":            # the Ridgecrest series shows no result number
            check_log(sh)
        pl.plt.close(fig)


def test_committed_figures_are_small_png_files():
    names = sorted(os.listdir(FIGURES))
    assert len(names) == 5
    for name in names:
        path = os.path.join(FIGURES, name)
        assert os.path.getsize(path) < 500_000, name
        with open(path, "rb") as fh:
            assert fh.read(8) == b"\x89PNG\r\n\x1a\n"
