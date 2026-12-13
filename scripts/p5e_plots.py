"""Phase 5e: the UC3 figures, drawn from results that exist already (nothing is retrained or rerun).

  python -B scripts/p5e_plots.py [--export out/export/p5d-d1-after] [--out docs/figures/uc3]

Inputs: docs/results/p5c-metrics-lit-p5c-fit-lit-c1.json and p5c-metrics-5a-p5c-fit-5a-c1.json (training run, both parameter sets),
docs/results/p5d-metrics-p5-backtest-d1.json and p5d-score-p5-backtest-d1.json (the acceptance run, scorer numbers), and the rows of
the run p5-backtest-d1 in the export of /seismic (side/uc3_evaluation: forecast, base rate and label per cell and slot).
Every number in a title, legend or annotation comes from one of the JSON files through `Shown`, which records each value and
how it was formatted (tests/test_p5e_plots.py checks the records against the files and the figures' texts against the records). The rows
of the export are recomputed into the same metrics first; a difference above 1e-9 stops the script before any figure is written.

Figures: 1 reliability 2019, 2 Brier skill and log loss per year and parameter set, 3 ROC 2019, 4 the Ridgecrest cell in 2019,
5 map of the 140 cells after the M6.4 of 2019-07-04."""
import argparse
import glob
import json
import os
import re
import sys
from datetime import datetime, timezone

import numpy as np

sys.dont_write_bytecode = True
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))
import matplotlib  # noqa: E402

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import matplotlib.dates as mdates  # noqa: E402
from matplotlib.colors import Normalize  # noqa: E402
from matplotlib.patches import Rectangle  # noqa: E402
import fastavro  # noqa: E402
from seismic import uc3_metrics  # noqa: E402

RESULTS = os.path.join(ROOT, "docs", "results")
FILES = {"c_lit": "p5c-metrics-lit-p5c-fit-lit-c1.json", "c_5a": "p5c-metrics-5a-p5c-fit-5a-c1.json",
         "d_metrics": "p5d-metrics-p5-backtest-d1.json", "d_score": "p5d-score-p5-backtest-d1.json"}
RUN = "p5-backtest-d1"
MODEL = "forecast_m3_7d"
RIDGECREST_CELL = "35.5_-118.0"
MAP_SLOT_MS = int(datetime(2019, 7, 4, 18, tzinfo=timezone.utc).timestamp() * 1000)   # first slot after the M6.4 of 2019-07-04 17:33 UTC
YEARS = (2018, 2019)
TOKEN = re.compile(r"\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+\.\d+|\b\d+(?= cells)")
COLOR = {"model": "#1f5fa8", "base": "#c4561a", "5a": "#5b8f3a", "grey": "#777777"}
MAX_BYTES = 500_000


def load_results(results_dir=RESULTS) -> dict:
    out = {}
    for key, name in FILES.items():
        with open(os.path.join(results_dir, name), encoding="utf-8") as fh:
            out[key] = json.load(fh)
    return out


def lookup(results: dict, path: tuple):
    node = results[path[0]]
    for part in path[1:]:
        node = node[part]
    return node


class Shown:
    """Formats a number of the result files for a figure text and remembers (path, decimals, text) of each one."""

    def __init__(self, results: dict):
        self.results = results
        self.log = []

    def f(self, *path, nd=3, thousands=False) -> str:
        value = lookup(self.results, path)
        text = f"{value:,.{nd}f}" if thousands else f"{value:.{nd}f}"
        self.log.append({"path": list(path), "decimals": nd, "thousands": thousands, "text": text})
        return text

    @property
    def tokens(self) -> set:
        return {entry["text"] for entry in self.log}


IDENTIFIER = re.compile(r"\b\d+\.\d_-\d+\.\d\b|\bM\d+\.\d\b")        # a cell id such as 35.5_-118.0, a magnitude label such as M6.4


def numeric_tokens(text: str) -> list:
    """The numbers a text claims: decimals, counts with thousands separators and 'N cells'; cell ids and magnitude labels are names."""
    return TOKEN.findall(IDENTIFIER.sub(" ", text))


def figure_texts(fig) -> list:
    """Titles, legend entries and annotations of a figure (what a reader takes as claims)."""
    texts = [t.get_text() for t in fig.texts]
    for ax in fig.axes:
        texts.append(ax.get_title())
        texts += [t.get_text() for t in ax.texts]
        legend = ax.get_legend()
        if legend is not None:
            texts += [t.get_text() for t in legend.get_texts()]
    return [t for t in texts if t]


# ---------------------------------------------------------------- data

def load_evaluation(export: str) -> dict:
    """Rows of the run p5-backtest-d1 in side/uc3_evaluation (latest label version per cell and slot), model forecast_m3_7d, no warm-up."""
    files = sorted(glob.glob(os.path.join(export, "seismic", "side", "uc3_evaluation", "dt=*", "*.avro")))
    if not files:
        raise SystemExit(f"no uc3_evaluation files under {export}")
    latest = {}
    for path in files:
        with open(path, "rb") as fh:
            for r in fastavro.reader(fh):
                if r["run_id"] != RUN or r["model_name"] != MODEL or r["is_warmup"] or r["label"] is None:
                    continue
                key = (r["entity_id"], r["event_ms"])
                if key not in latest or r["label_version"] > latest[key]["label_version"]:
                    latest[key] = r
    rows = list(latest.values())
    rows.sort(key=lambda r: (r["event_ms"], r["entity_id"]))
    return {"entity": np.array([r["entity_id"] for r in rows]), "event_ms": np.array([r["event_ms"] for r in rows], dtype=np.int64),
            "p": np.array([r["prediction"] for r in rows], dtype=np.float64), "base": np.array([r["baseline"] for r in rows], dtype=np.float64),
            "y": np.array([r["label"] for r in rows], dtype=np.int64)}


def year_of(event_ms) -> np.ndarray:
    return (np.asarray(event_ms, dtype="int64").astype("datetime64[ms]").astype("datetime64[Y]").astype(int) + 1970)


def year_rows(data: dict, year: int) -> dict:
    m = year_of(data["event_ms"]) == year
    return {k: v[m] for k, v in data.items()}


def verify(data: dict, results: dict) -> dict:
    """Recompute the metrics of both years from the rows; each must equal the JSON of the acceptance run to 1e-9."""
    worst = 0.0
    for year in YEARS:
        rows = year_rows(data, year)
        got = uc3_metrics.summary(rows["p"], rows["y"], rows["base"])
        want = results["d_metrics"]["host"][str(year)]
        for key in ("n", "positives", "brier", "brier_base_rate", "brier_skill", "log_loss", "log_loss_base_rate", "auc", "auc_base_rate"):
            diff = abs(got[key] - want[key])
            worst = max(worst, diff)
            if diff > 1e-9:
                raise SystemExit(f"{year} {key}: rows give {got[key]!r}, the JSON {want[key]!r}")
        for a, b in zip(got["reliability"], want["reliability"]):
            if a["n"] != b["n"] or (a["n"] and (abs(a["mean_forecast"] - b["mean_forecast"]) > 1e-9 or abs(a["observed"] - b["observed"]) > 1e-9)):
                raise SystemExit(f"{year} reliability bin {a['bin']} differs")
    return {"max_abs_difference": worst}


def roc(p, y):
    """ROC points (false positive rate, true positive rate) with tied scores as one step, and the trapezoid area."""
    order = np.argsort(-np.asarray(p), kind="stable")
    ps, ys = np.asarray(p)[order], np.asarray(y)[order]
    tp, fp = np.cumsum(ys), np.cumsum(1 - ys)
    last = np.r_[ps[1:] != ps[:-1], True]
    tpr = np.r_[0.0, tp[last] / tp[-1]]
    fpr = np.r_[0.0, fp[last] / fp[-1]]
    return fpr, tpr, float(np.sum((fpr[1:] - fpr[:-1]) * (tpr[1:] + tpr[:-1]) / 2.0))


# ---------------------------------------------------------------- figures

def base_axes(figsize=(7.0, 5.0)):
    fig, ax = plt.subplots(figsize=figsize)
    ax.grid(alpha=0.25, linewidth=0.6)
    return fig, ax


def fig_reliability(data, sh):
    rows = year_rows(data, 2019)
    model = uc3_metrics.reliability(rows["p"], rows["y"])
    base = uc3_metrics.reliability(rows["base"], rows["y"])
    fig, (ax, bx) = plt.subplots(2, 1, figsize=(7.0, 7.0), height_ratios=[3, 1.3], sharex=True)
    ax.plot([0, 1], [0, 1], color=COLOR["grey"], linestyle="--", linewidth=1, label="perfect calibration")
    for name, table, color, marker in (("model", model, COLOR["model"], "o"), ("base", base, COLOR["base"], "s")):
        pts = [(r["mean_forecast"], r["observed"]) for r in table if r["n"]]
        label = ("Model forecast_m3_7d.v1 (Brier " + sh.f("d_metrics", "host", "2019", "brier", nd=5)
                 if name == "model" else "Base rate (Brier " + sh.f("d_metrics", "host", "2019", "brier_base_rate", nd=5)) + ")"
        ax.plot(*zip(*pts), marker=marker, color=color, linewidth=1.2, markersize=6, label=label)
    ax.set_ylabel("observed frequency of M >= 3 within 7 days")
    ax.set_xlim(0, 1)
    ax.set_ylim(0, 1)
    ax.grid(alpha=0.25, linewidth=0.6)
    ax.legend(loc="upper left", fontsize=9)
    ax.set_title("Reliability, test year 2019 (10 bins; " + sh.f("d_metrics", "host", "2019", "n", nd=0, thousands=True)
                 + " cell-slots, Brier skill " + sh.f("d_metrics", "host", "2019", "brier_skill") + ")", fontsize=10)
    centers = np.arange(10) / 10 + 0.05
    bx.bar(centers - 0.02, [r["n"] for r in model], width=0.04, color=COLOR["model"], label="model")
    bx.bar(centers + 0.02, [r["n"] for r in base], width=0.04, color=COLOR["base"], label="base rate")
    bx.set_yscale("log")
    bx.set_ylabel("cell-slots per bin")
    bx.set_xlabel("forecast probability (bin of width 0.1)")
    bx.grid(alpha=0.25, linewidth=0.6)
    bx.legend(loc="upper right", fontsize=8)
    fig.tight_layout()
    return fig


def fig_skill_logloss(sh):
    sets = (("c_lit", "course-literal (v1)", COLOR["model"]), ("c_5a", "5a override (v1-5a)", COLOR["5a"]))
    periods = (("validation_2018", "2018 (validation)"), ("test_2019", "2019 (test)"))
    fig, (ax, bx) = plt.subplots(1, 2, figsize=(10.0, 4.8))
    width = 0.34
    for i, (key, name, color) in enumerate(sets):
        for j, (period, _) in enumerate(periods):
            x = j + (i - 0.5) * width
            skill = lookup(sh.results, (key, "metrics", period, "brier_skill"))
            ax.bar(x, skill, width=width * 0.92, color=color, label=name if j == 0 else None)
            ax.text(x, skill + 0.004, sh.f(key, "metrics", period, "brier_skill"), ha="center", va="bottom", fontsize=8)
            ll = lookup(sh.results, (key, "metrics", period, "log_loss"))
            lb = lookup(sh.results, (key, "metrics", period, "log_loss_base_rate"))
            bx.bar(x, ll, width=width * 0.92, color=color, label=name if j == 0 else None)
            bx.text(x, ll + 0.0008, sh.f(key, "metrics", period, "log_loss", nd=4), ha="center", va="bottom", fontsize=8)
            bx.plot([x - width * 0.46, x + width * 0.46], [lb, lb], color="black", linewidth=1.6,
                    label="own base rate" if (i == 0 and j == 0) else None)
    for a in (ax, bx):
        a.set_xticks([0, 1], [name for _, name in periods])
        a.grid(axis="y", alpha=0.25, linewidth=0.6)
        a.legend(fontsize=8, loc="upper right" if a is ax else "upper left")
    ax.set_ylim(0, 0.40)
    bx.set_ylim(0, 0.095)
    ax.set_title("Brier skill against the base rate (higher is better)", fontsize=10)
    bx.set_title("Log loss (lower is better; black line: the base rate's)", fontsize=10)
    fig.tight_layout()
    return fig


def fig_roc(data, sh):
    rows = year_rows(data, 2019)
    fig, ax = base_axes((6.0, 6.0))
    for name, score, color, key in (("Model", rows["p"], COLOR["model"], "auc"), ("Base rate", rows["base"], COLOR["base"], "auc_base_rate")):
        fpr, tpr, area = roc(score, rows["y"])
        want = lookup(sh.results, ("d_metrics", "host", "2019", key))
        if abs(area - want) > 1e-9:
            raise SystemExit(f"ROC area {area!r} differs from the JSON {want!r}")
        ax.plot(fpr, tpr, color=color, linewidth=1.6, label=f"{name}, AUC " + sh.f("d_metrics", "host", "2019", key))
    ax.plot([0, 1], [0, 1], color=COLOR["grey"], linestyle="--", linewidth=1, label="chance")
    ax.set_xlabel("false positive rate")
    ax.set_ylabel("true positive rate")
    ax.set_xlim(0, 1)
    ax.set_ylim(0, 1)
    ax.set_aspect("equal")
    ax.legend(loc="lower right", fontsize=9)
    ax.set_title("ROC, test year 2019 (" + sh.f("d_metrics", "host", "2019", "n", nd=0, thousands=True) + " cell-slots, "
                 + sh.f("d_metrics", "host", "2019", "positives", nd=0, thousands=True) + " positives)", fontsize=10)
    fig.tight_layout()
    return fig


def fig_ridgecrest(data, sh):
    rows = year_rows(data, 2019)
    m = rows["entity"] == RIDGECREST_CELL
    t = rows["event_ms"][m].astype("datetime64[ms]")
    p, base, y = rows["p"][m], rows["base"][m], rows["y"][m]
    zoom = (t >= np.datetime64("2019-06-27")) & (t <= np.datetime64("2019-07-18"))
    fig, axes = plt.subplots(2, 1, figsize=(9.0, 7.0))
    for ax, sel, title in ((axes[0], np.ones_like(zoom, dtype=bool), f"Cell {RIDGECREST_CELL}, every 6 hours of 2019"),
                           (axes[1], zoom, "Zoom: 2019-06-27 to 2019-07-18")):
        ax.plot(t[sel], p[sel], color=COLOR["model"], linewidth=1.3, label="model forecast")
        ax.plot(t[sel], base[sel], color=COLOR["base"], linewidth=1.3, label="base rate")
        hit = sel & (y == 1)
        ax.plot(t[hit], np.full(hit.sum(), -0.04), linestyle="none", marker="|", markersize=9, color="black",
                label="slot followed by an M >= 3 within 7 days")
        ax.set_ylim(-0.08, 1.02)
        ax.set_ylabel("probability (7 days, M >= 3)")
        ax.grid(alpha=0.25, linewidth=0.6)
        ax.set_title(title, fontsize=10)
        ax.legend(loc="upper left", fontsize=8)
        if sel is zoom:
            ax.xaxis.set_major_locator(mdates.DayLocator(interval=2))
            ax.xaxis.set_major_formatter(mdates.DateFormatter("%m-%d"))
    fig.tight_layout()
    return fig


def fig_map(data, sh):
    sel = data["event_ms"] == MAP_SLOT_MS
    cells = data["entity"][sel]
    p = data["p"][sel]
    n_cells = lookup(sh.results, ("c_lit", "zero_base_rate", "test_2019", "cells"))
    if len(cells) != n_cells:
        raise SystemExit(f"the map slot has {len(cells)} cells, the JSON says {n_cells}")
    fig, ax = plt.subplots(figsize=(7.0, 6.4))
    norm = Normalize(0.0, float(p.max()))
    cmap = plt.get_cmap("viridis")
    for cell, prob in zip(cells, p):
        lat, lon = (float(x) for x in cell.split("_"))
        ax.add_patch(Rectangle((lon, lat), 0.5, 0.5, facecolor=cmap(norm(prob)), edgecolor="white", linewidth=0.3))
        if cell == RIDGECREST_CELL:
            ax.add_patch(Rectangle((lon, lat), 0.5, 0.5, facecolor="none", edgecolor="red", linewidth=2.0))
            ax.annotate("Ridgecrest cell " + cell, (lon, lat + 0.5), xytext=(lon - 3.0, lat + 1.2), color="red", fontsize=8,
                        bbox={"facecolor": "white", "edgecolor": "red", "pad": 2}, arrowprops={"arrowstyle": "-", "color": "red"})
    lats = [float(c.split("_")[0]) for c in cells]
    lons = [float(c.split("_")[1]) for c in cells]
    ax.set_xlim(min(lons) - 0.2, max(lons) + 0.7)
    ax.set_ylim(min(lats) - 0.2, max(lats) + 0.7)
    ax.set_aspect(1.0 / np.cos(np.radians(float(np.mean(lats)))))
    ax.set_xlabel("longitude (cell corner, degrees)")
    ax.set_ylabel("latitude (cell corner, degrees)")
    ax.grid(alpha=0.2, linewidth=0.5)
    cbar = fig.colorbar(plt.cm.ScalarMappable(norm=norm, cmap=cmap), ax=ax, shrink=0.8)
    cbar.set_label("forecast probability of an M >= 3 within 7 days")
    ax.set_title("Forecast of the " + sh.f("c_lit", "zero_base_rate", "test_2019", "cells", nd=0) + " cells at 2019-07-04 18:00 UTC\n"
                 "(first slot after the M6.4; model forecast_m3_7d.v1)", fontsize=10)
    fig.tight_layout()
    return fig


def build_figures(data: dict, results: dict):
    """(file name, figure, Shown) for the five figures."""
    out = []
    for name, make in (("fig1_reliability_2019.png", lambda s: fig_reliability(data, s)),
                       ("fig2_skill_and_log_loss.png", lambda s: fig_skill_logloss(s)),
                       ("fig3_roc_2019.png", lambda s: fig_roc(data, s)),
                       ("fig4_ridgecrest_cell_2019.png", lambda s: fig_ridgecrest(data, s)),
                       ("fig5_map_after_m64.png", lambda s: fig_map(data, s))):
        sh = Shown(results)
        out.append((name, make(sh), sh))
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--export", default=os.path.join(ROOT, "out", "export", "p5d-d1-after"))
    ap.add_argument("--out", default=os.path.join(ROOT, "docs", "figures", "uc3"))
    args = ap.parse_args()
    results = load_results()
    data = load_evaluation(args.export)
    check = verify(data, results)
    print(f"rows {len(data['p']):,}; recomputed metrics equal the JSON (max abs difference {check['max_abs_difference']:.1e})")
    os.makedirs(args.out, exist_ok=True)
    status = 0
    for name, fig, sh in build_figures(data, results):
        unknown = [tok for text in figure_texts(fig) for tok in numeric_tokens(text) if tok not in sh.tokens]
        if unknown:
            print(f"{name}: numbers that are not from the results: {unknown}")
            status = 1
        path = os.path.join(args.out, name)
        fig.savefig(path, dpi=110, metadata={"Software": None})
        plt.close(fig)
        size = os.path.getsize(path)
        print(f"{name}: {size / 1024:.0f} KiB")
        if size >= MAX_BYTES:
            print(f"{name}: over {MAX_BYTES} bytes")
            status = 1
    return status


if __name__ == "__main__":
    sys.exit(main())
