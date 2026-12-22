"""Phase 8f: the three figures of the 14 days (docs/figures/p8e/*.png), made from docs/results/p8e-14day.json only (no other input, no number typed by hand).
Each figure has one y axis; the series are told apart by colour, marker and a direct label at the line end. Per-day runs, no state across midnight."""
from __future__ import annotations

import json
import os
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SRC = os.path.join(ROOT, "docs", "results", "p8e-14day.json")
OUT = os.path.join(ROOT, "docs", "figures", "p8e")
BLUE, ORANGE, AQUA = "#257de0", "#f47230", "#00b894"       # series slots 1-3 of the default palette
INK, MUTED, GRID = "#191919", "#666666", "#e6e6e6"
NOTE = "14 per-day live runs, 2019-07-04 to 2019-07-17 (no state across midnight)"


def setup(title, ylabel, days, ymax=None):
    fig, ax = plt.subplots(figsize=(9, 4.6), dpi=130)
    ax.set_title(title, loc="left", fontsize=12, color=INK)
    ax.set_ylabel(ylabel, color=INK)
    ax.set_xlabel("day (2019-07)", color=INK)
    ax.set_xticks(range(len(days)))
    ax.set_xticklabels([d[2:] for d in days], color=MUTED)
    ax.tick_params(axis="y", colors=MUTED)
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    for s in ("left", "bottom"):
        ax.spines[s].set_color("#bbbbbb")
    if ymax is not None:
        ax.set_ylim(0, ymax)
    fig.text(0.01, 0.01, NOTE, fontsize=8, color=MUTED)
    return fig, ax


def lines(path, title, ylabel, days, series, ymax=1.0):
    fig, ax = setup(title, ylabel, days, ymax)
    for label, ys, color, marker in series:
        ax.plot(range(len(days)), ys, color=color, linewidth=2, marker=marker, markersize=6, markeredgecolor="white", markeredgewidth=1)
        ax.annotate(f"{label} {ys[-1]:.2f}", (len(days) - 1, ys[-1]), xytext=(8, 0), textcoords="offset points", va="center", fontsize=9, color=INK)
    ax.set_xlim(-0.4, len(days) - 1 + 2.6)
    fig.tight_layout(rect=(0, 0.03, 1, 1))
    fig.savefig(path)
    plt.close(fig)


def bars(path, title, ylabel, days, series):
    top = max(max(ys) for _l, ys, _c in series)
    fig, ax = setup(title, ylabel, days, top * 1.12 or 1)
    w = 0.27
    for i, (label, ys, color) in enumerate(series):
        xs = [x + (i - 1) * w for x in range(len(days))]
        ax.bar(xs, ys, width=w - 0.03, color=color, label=label)
    ax.legend(frameon=False, loc="upper right", fontsize=9, labelcolor=INK)
    fig.tight_layout(rect=(0, 0.03, 1, 1))
    fig.savefig(path)
    plt.close(fig)


def main() -> int:
    with open(SRC, encoding="utf-8") as f:
        doc = json.load(f)
    days = list(doc["days"])
    d = doc["days"]
    os.makedirs(OUT, exist_ok=True)
    lines(os.path.join(OUT, "uc1_precision_recall_per_day.png"), "UC1: trigger precision and recall per day", "share (0 to 1)", days,
          [("precision", [d[m]["uc1"]["precision"] for m in days], BLUE, "o"), ("recall", [d[m]["uc1"]["recall"] for m in days], ORANGE, "s")])
    lines(os.path.join(OUT, "uc2_matched_rate_and_m25_recall_per_day.png"), "UC2: matched rate of the candidates and recall of M2.5 events per day", "share (0 to 1)", days,
          [("M2.5 recall", [d[m]["uc2"]["catalog_recall_m2_5_within_100km"] for m in days], ORANGE, "s"), ("matched rate", [d[m]["uc2"]["matched_rate"] for m in days], BLUE, "o")])
    bars(os.path.join(OUT, "uc4_hits_misses_false_alarms_per_day.png"), "UC4: alert hits, misses and false alarms per day", "events per day", days,
         [("hits", [d[m]["uc4_v1"]["hits"] for m in days], BLUE), ("misses", [d[m]["uc4_v1"]["misses"] for m in days], ORANGE),
          ("false alarms", [d[m]["uc4_v1"]["false_alarms"] for m in days], AQUA)])
    print("written", OUT)
    return 0


if __name__ == "__main__":
    sys.exit(main())
