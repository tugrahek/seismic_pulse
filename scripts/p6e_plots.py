"""Phase 6e: two figures of the latency windows, drawn from the result files (nothing is rerun).

  python -B scripts/p6e_plots.py [--out docs/figures/uc4]

Inputs: docs/results/p6e-m71-a-latency.json and p6e-m64-b-latency.json (events, lead times, latency components), written by check_p6e.py.
Every number in a title or annotation is a value of those files. The scorer's own lead times are in docs/results/p6e-scorer-*.json and equal them.

Figures: 1 lead time per city for the M7.1 and the M6.4 (L = 1 s measured, L = 5 s analytic, negative = the S wave came first),
2 where the time goes between the third station's trigger and the alert (median and 95th percentile of each part, both windows)."""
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
WINDOWS = {"M7.1": "p6e-m71-a-latency.json", "M6.4": "p6e-m64-b-latency.json"}
COLOR = {"l1": "#1f5fa8", "l5": "#c4561a", "grey": "#777777"}
PARTS = (("chunk_remainder_s", "chunk remainder (0 to 2 s)"), ("chunk_send_to_ready_s", "chunk sent to ready in UC1"),
         ("ready_to_emitted_s", "ready to row emitted (scoring latency)"), ("third_trigger_to_emitted_s", "third trigger to row emitted (total)"))


def load_results(results_dir=RESULTS) -> dict:
    out = {}
    for name, f in WINDOWS.items():
        with open(os.path.join(results_dir, f), encoding="utf-8") as fh:
            out[name] = json.load(fh)
    return out


def alerted_event(result: dict, label: str):
    """The event of the window with a lead time (M >= 6 and alerted), or None."""
    want = float(label[1:])
    for e in result["events_m4_or_more"]:
        if e["magnitude"] == want and e.get("lead_time_s"):
            return e
    return None


def lead_rows(event: dict) -> list:
    """[(city, lead L=1 s, lead L=5 s analytic)] ordered by the L = 1 s lead time."""
    return sorted(((c, v, event["lead_time_s_L5_analytic"][c]) for c, v in event["lead_time_s"].items()), key=lambda r: r[1])


def fig_lead_times(results: dict, path: str):
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.6), sharex=True)
    for ax, (label, res) in zip(axes, results.items()):
        e = alerted_event(res, label)
        if e is None:
            ax.text(0.5, 0.5, f"{label}: no alert, so no lead time", ha="center", va="center", transform=ax.transAxes)
            ax.set_axis_off()
            continue
        rows = lead_rows(e)
        y = range(len(rows))
        ax.barh([i + 0.2 for i in y], [r[1] for r in rows], height=0.38, color=COLOR["l1"], label="L = 1 s (measured)")
        ax.barh([i - 0.2 for i in y], [r[2] for r in rows], height=0.38, color=COLOR["l5"], label="L = 5 s (analytic, 4 s later)")
        ax.set_yticks(list(y))
        ax.set_yticklabels([r[0] for r in rows])
        ax.axvline(0, color=COLOR["grey"], lw=1)
        m = e["matched_row"]
        ax.set_title(f"{label} (catalog M{e['magnitude']}), estimate {m['prediction']:.2f}, alert {m['origin_to_row_s']:.1f} s after the origin", fontsize=9)
        ax.set_xlabel("lead time before the S wave (s)\nnegative: the S wave came first")
        ax.grid(axis="x", alpha=0.3)
        ax.legend(fontsize=8, loc="lower right")
    fig.tight_layout()
    fig.savefig(path, dpi=130)
    plt.close(fig)


def fig_latency(results: dict, path: str):
    fig, axes = plt.subplots(1, 2, figsize=(11, 3.8), sharex=True)
    for ax, (label, res) in zip(axes, results.items()):
        comp = res["components"]
        y = range(len(PARTS))
        for i, (key, text) in zip(y, PARTS):
            c = comp[key]
            ax.plot([c["min"], c["max"]], [i, i], color=COLOR["grey"], lw=1, alpha=0.6)
            ax.plot([c["median"]], [i], "o", color=COLOR["l1"])
            ax.plot([c["p95"]], [i], "D", color=COLOR["l5"])
        ax.set_yticks(list(y))
        ax.set_yticklabels([t for _, t in PARTS], fontsize=8)
        ax.invert_yaxis()
        n = comp["third_trigger_to_emitted_s"]["n"]
        ax.set_title(f"{label} window: {n} predictions, L = 1 s\n(dot median, diamond 95th percentile, line min to max)", fontsize=8)
        ax.set_xlabel("seconds (the fixed 3 s window is not drawn)")
        ax.grid(axis="x", alpha=0.3)
    fig.tight_layout()
    fig.savefig(path, dpi=130)
    plt.close(fig)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", default=os.path.join(ROOT, "docs", "figures", "uc4"))
    ap.add_argument("--results", default=RESULTS)
    a = ap.parse_args()
    results = load_results(a.results)
    os.makedirs(a.out, exist_ok=True)
    fig_lead_times(results, os.path.join(a.out, "fig1_lead_time_per_city.png"))
    fig_latency(results, os.path.join(a.out, "fig2_latency_breakdown.png"))
    print("written to", a.out)


if __name__ == "__main__":
    main()
