"""Phase 6f: four more UC4 figures, drawn from the committed result files only (nothing is rerun, no row is recomputed).

  python -B scripts/p6f_plots.py [--out docs/figures/uc4]

Inputs (docs/results): p6c-uc4-training-c1.json (the 32 validation rows of 2018 and their bins), p6d-dev-day-bias-a.json and
p6d-scorer-uc4-p6-live-dev-a.json (run p6-live-dev-a: bias, MAE and alerts by catalog magnitude bin, the M >= 5 events, the scorer's
UC4 numbers), p6e-m71-a-latency.json and p6e-m64-b-latency.json (runs p6-lat-m71-a and p6-lat-m64-b: the M >= 4 events with a matched row,
the scorer's latencies). Every number in a title or an annotation is a value of those files; tests/test_p6f_plots.py checks that.

Figures: 3 estimate against catalog magnitude (2018 validation rows; M >= 4 events with a matched row of the two live windows),
4 bias and mean absolute error by catalog magnitude bin (2018 validation, Dev day), 5 alerts by catalog magnitude bin (Dev day),
6 scoring and end-to-end latency (median and 95th percentile) of the three UC4 runs. Lead time per city and the latency parts are
figures 1 and 2 (p6e_plots.py)."""
import argparse
import json
import os
import sys

sys.dont_write_bytecode = True
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
import matplotlib  # noqa: E402

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

RESULTS = os.path.join(ROOT, "docs", "results")
FILES = {"training": "p6c-uc4-training-c1.json", "bias": "p6d-dev-day-bias-a.json", "scorer_d": "p6d-scorer-uc4-p6-live-dev-a.json",
         "m71": "p6e-m71-a-latency.json", "m64": "p6e-m64-b-latency.json"}
COLOR = {"blue": "#1f5fa8", "orange": "#c4561a", "grey": "#777777", "green": "#2c7a4b"}
BIN_ORDER = ("0.0-3.0", "2.5-3.0", "3.0-3.5", "3.5-4.0", "4.0-4.5", "4.0+", "4.5-5.0", "5.0+")


def load_results(results_dir=RESULTS) -> dict:
    out = {}
    for key, f in FILES.items():
        with open(os.path.join(results_dir, f), encoding="utf-8") as fh:
            out[key] = json.load(fh)
    return out


def validation_points(res: dict) -> list:
    """[(catalog magnitude, estimate)] of the 2018 validation rows."""
    return [(r["magnitude"], r["prediction"]) for r in res["training"]["validation_rows"]]


def window_points(res: dict, key: str) -> list:
    """[(catalog magnitude, estimate, alerted)] of the M >= 4 events of a live window that have a matched row."""
    return [(e["magnitude"], e["matched_row"]["prediction"], e["matched_row"]["alerted"])
            for e in res[key]["events_m4_or_more"] if e.get("matched_row") and e["matched_row"].get("prediction") is not None]


def bins_of(by_bin: dict) -> list:
    """The bins of a by-magnitude table in ascending order."""
    return sorted(by_bin, key=lambda b: BIN_ORDER.index(b))


def fig_estimate_vs_catalog(res: dict, path: str):
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.8))
    t = res["training"]
    lo, hi = t["row_counts"]["train_magnitude_min_max"]
    ax = axes[0]
    v = validation_points(res)
    ax.plot([2.4, 4.6], [2.4, 4.6], color=COLOR["grey"], lw=1, label="estimate = catalog")
    ax.scatter([p[0] for p in v], [p[1] for p in v], s=22, color=COLOR["blue"], label=f"validation rows ({len(v)})")
    ax.axhline(4.0, color=COLOR["orange"], lw=1, ls="--", label="alert at M 4.0")
    ax.axvspan(hi, 4.6, color=COLOR["grey"], alpha=0.12, label=f"above the training maximum (M{hi})")
    m = t["metrics"]["validation_2018"]
    ax.set_title(f"2018 validation: MAE {m['mae']:.3f}, bias {m['bias']:+.3f} (run tag c1, model v1)", fontsize=9)
    ax.set_xlabel("catalog magnitude")
    ax.set_ylabel("estimated magnitude")
    ax.set_xlim(2.4, 4.6)
    ax.set_ylim(2.4, 4.6)
    ax.set_aspect("equal")
    ax.legend(fontsize=7, loc="upper left")
    ax.grid(alpha=0.3)
    ax = axes[1]
    ax.plot([3.9, 7.3], [3.9, 7.3], color=COLOR["grey"], lw=1, label="estimate = catalog")
    for key, name, color, marker in (("m71", "p6-lat-m71-a", COLOR["blue"], "o"), ("m64", "p6-lat-m64-b", COLOR["orange"], "s")):
        pts = window_points(res, key)
        ax.scatter([p[0] for p in pts], [p[1] for p in pts], s=34, color=color, marker=marker, label=f"{name}: M>=4 events with a matched row ({len(pts)})")
    ev = {e["magnitude"]: e["predictions"][0] for e in res["bias"]["events_m5_or_more"]}
    ax.scatter(list(ev), list(ev.values()), s=80, facecolors="none", edgecolors=COLOR["green"], linewidths=1.5, label="p6-live-dev-a: the M>=5 events")
    for mag, est in sorted(ev.items()):
        ax.annotate(f"M{mag} -> {est}", (mag, est), textcoords="offset points", xytext=(6, -12), fontsize=7)
    ax.axhline(4.0, color=COLOR["orange"], lw=1, ls="--")
    ax.set_title("live windows and the Dev day: large events are underestimated", fontsize=9)
    ax.set_xlabel("catalog magnitude")
    ax.set_ylabel("estimated magnitude")
    ax.set_xlim(3.9, 7.3)
    ax.set_ylim(3.4, 7.3)
    ax.legend(fontsize=7, loc="upper left")
    ax.grid(alpha=0.3)
    fig.tight_layout()
    fig.savefig(path, dpi=130)
    plt.close(fig)


def fig_error_by_bin(res: dict, path: str):
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.4))
    v = res["training"]["metrics"]["validation_2018"]
    d = res["bias"]
    for ax, title, table in ((axes[0], f"2018 validation rows (n {v['n']}; the 4.0+ bin holds one row)", v["by_magnitude_bin"]),
                             (axes[1], f"p6-live-dev-a, rows matched to a catalog event (n {d['all_matched']['n']})", d["by_catalog_magnitude"])):
        bins = bins_of(table)
        x = range(len(bins))
        ax.bar([i - 0.2 for i in x], [table[b]["bias"] for b in bins], width=0.38, color=COLOR["blue"], label="bias (estimate - catalog)")
        ax.bar([i + 0.2 for i in x], [table[b]["mae"] for b in bins], width=0.38, color=COLOR["orange"], label="mean absolute error")
        ax.set_xticks(list(x))
        ax.set_xticklabels([f"{b}\nn {table[b]['n']}" for b in bins], fontsize=8)
        ax.axhline(0, color=COLOR["grey"], lw=1)
        ax.set_title(title, fontsize=9)
        ax.set_xlabel("catalog magnitude bin")
        ax.set_ylabel("magnitude units")
        ax.grid(axis="y", alpha=0.3)
        ax.legend(fontsize=8, loc="lower left")
    fig.tight_layout()
    fig.savefig(path, dpi=130)
    plt.close(fig)


def fig_alerts_by_bin(res: dict, path: str):
    d = res["bias"]
    sc = res["scorer_d"]["uc4"]["v1"]
    table = d["by_catalog_magnitude"]
    bins = bins_of(table)
    fig, ax = plt.subplots(figsize=(8.2, 4.4))
    x = range(len(bins))
    alerted = [table[b]["alerted"] for b in bins]
    quiet = [table[b]["n"] - table[b]["alerted"] for b in bins]
    ax.bar(list(x), alerted, color=COLOR["orange"], label="alerted (estimate >= 4.0)")
    ax.bar(list(x), quiet, bottom=alerted, color=COLOR["blue"], label="not alerted")
    for i, b in enumerate(bins):
        ax.text(i, table[b]["n"] + 5, f"{table[b]['alerted']} of {table[b]['n']}", ha="center", fontsize=8)
    ax.set_xticks(list(x))
    ax.set_xticklabels(bins)
    ax.set_xlabel("catalog magnitude bin of the matched event")
    ax.set_ylabel("predictions matched to a catalog event")
    ax.set_title(f"p6-live-dev-a: alerts by catalog magnitude (scorer: {sc['hits']} hits, {sc['misses']} misses, {sc['false_alarms']} false alarms)", fontsize=9)
    ax.set_ylim(0, max(table[b]["n"] for b in bins) * 1.12)
    ax.grid(axis="y", alpha=0.3)
    ax.legend(fontsize=8, loc="upper right")
    fig.tight_layout()
    fig.savefig(path, dpi=130)
    plt.close(fig)


def latency_rows(res: dict) -> list:
    """[(label, scoring median, scoring p95, end-to-end median, end-to-end p95) in seconds] for the three UC4 runs."""
    out = []
    s = res["scorer_d"]["uc4"]["v1"]
    out.append(("p6-live-dev-a\n(max speed: not a latency)", s["scoring_latency_ms"]["median"] / 1000, s["scoring_latency_ms"]["p95"] / 1000,
                s["end_to_end_latency_ms"]["median"] / 1000, s["end_to_end_latency_ms"]["p95"] / 1000))
    for key, name in (("m71", "p6-lat-m71-a\n(speed 1)"), ("m64", "p6-lat-m64-b\n(speed 1)")):
        s = res[key]["scorer_latencies_ms"]["v1"]
        out.append((name, s["scoring"]["median"] / 1000, s["scoring"]["p95"] / 1000, s["end_to_end"]["median"] / 1000, s["end_to_end"]["p95"] / 1000))
    return out


def fig_latency_runs(res: dict, path: str):
    rows = latency_rows(res)
    fig, ax = plt.subplots(figsize=(9, 4.4))
    x = range(len(rows))
    w = 0.19
    for off, idx, name, color in ((-1.5, 1, "scoring, median", COLOR["blue"]), (-0.5, 2, "scoring, 95th percentile", "#7fa7d6"),
                                  (0.5, 3, "end to end, median", COLOR["orange"]), (1.5, 4, "end to end, 95th percentile", "#e3a67f")):
        vals = [r[idx] for r in rows]
        ax.bar([i + off * w for i in x], vals, width=w, color=color, label=name)
        for i, val in zip(x, vals):
            ax.text(i + off * w, val + 0.15, f"{val:.2f}", ha="center", fontsize=6.5)
    ax.set_xticks(list(x))
    ax.set_xticklabels([r[0] for r in rows], fontsize=8)
    ax.set_ylabel("seconds")
    ax.set_title("UC4 latency as the scorer reports it (scoring latency and end-to-end latency)", fontsize=8.5)
    ax.grid(axis="y", alpha=0.3)
    ax.legend(fontsize=8, loc="upper right")
    fig.tight_layout()
    fig.savefig(path, dpi=130)
    plt.close(fig)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", default=os.path.join(ROOT, "docs", "figures", "uc4"))
    ap.add_argument("--results", default=RESULTS)
    a = ap.parse_args()
    res = load_results(a.results)
    os.makedirs(a.out, exist_ok=True)
    fig_estimate_vs_catalog(res, os.path.join(a.out, "fig3_estimate_vs_catalog.png"))
    fig_error_by_bin(res, os.path.join(a.out, "fig4_error_by_magnitude_bin.png"))
    fig_alerts_by_bin(res, os.path.join(a.out, "fig5_alerts_by_magnitude_bin.png"))
    fig_latency_runs(res, os.path.join(a.out, "fig6_latency_by_run.png"))
    print("written to", a.out)


if __name__ == "__main__":
    main()
