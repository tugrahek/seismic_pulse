"""The Ridgecrest cell 35.5_-118.0 from 2019-07-04 to 2019-07-17: forecast and base rate per 6-hourly slot, with the M6.4 and the M7.1 as
vertical lines at their origin times (report section 8). Host only, no cluster.

  python -B scripts/p9_ridgecrest_figure.py --build-data   reads the local export of run p5-backtest-d1 (out/export/p5d-d1-after, the
                                                            rows of scripts/p5e_plots.py) and writes the small committed data file
                                                            docs/results/p9-ridgecrest-cell-0704-0717.json
  python -B scripts/p9_ridgecrest_figure.py                 draws docs/figures/p9/ridgecrest_cell_0704_0717.png from that data file only

The slot values are the side/uc3_evaluation rows of p5-backtest-d1, model forecast_m3_7d (v1), latest label version per slot, no warm-up
(the same selection as figure 4). The origin times are the latest version of the two events in the course catalog feed
(course-assets-v1/data/catalog_feed.csv). The values the report quotes (0.017 at 2019-07-04 12:00, 0.574 at 18:00; ROADMAP 5e) are checked
before the data file is written."""
import argparse
import csv
import glob
import hashlib
import json
import os
import sys
from datetime import datetime, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(ROOT, "docs", "results", "p9-ridgecrest-cell-0704-0717.json")
FIGURE = os.path.join(ROOT, "docs", "figures", "p9", "ridgecrest_cell_0704_0717.png")
EXPORT = os.path.join(ROOT, "out", "export", "p5d-d1-after")
FEED = os.path.join(ROOT, "course-assets-v1", "data", "catalog_feed.csv")
RUN, MODEL, CELL = "p5-backtest-d1", "forecast_m3_7d", "35.5_-118.0"
START, END = "2019-07-04T00:00:00Z", "2019-07-18T00:00:00Z"          # 4 to 17 July inclusive: 56 slots
EVENTS = (("38443183", "M6.4"), ("38457511", "M7.1"))
QUOTED = {"2019-07-04T12:00:00Z": 0.017, "2019-07-04T18:00:00Z": 0.574}  # ROADMAP 5e, report section 8
COLOR = {"model": "#1f5fa8", "base": "#c4561a", "event": "#444444"}    # the colours of the UC3 figures (scripts/p5e_plots.py)


def ms(iso):
    return int(datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp() * 1000)


def iso(t):
    return datetime.fromtimestamp(t / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S") + "Z"


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def origins():
    """event id -> (label, origin time, magnitude) of the latest version in the course catalog feed."""
    latest = {}
    with open(FEED, encoding="utf-8") as f:
        for r in csv.DictReader(f):
            if r["event_id"] in dict(EVENTS):
                v = int(r["version"])
                if r["event_id"] not in latest or v > latest[r["event_id"]][0]:
                    latest[r["event_id"]] = (v, r["origin_time"], float(r["magnitude"]))
    return [{"event_id": e, "label": lab, "origin_utc": latest[e][1], "magnitude": latest[e][2], "catalog_version": latest[e][0]}
            for e, lab in EVENTS]


def build_data():
    import fastavro
    t0, t1 = ms(START), ms(END)
    files = sorted(glob.glob(os.path.join(EXPORT, "seismic", "side", "uc3_evaluation", "dt=2019-07-*", "*.avro")))
    latest = {}
    for path in files:
        with open(path, "rb") as fh:
            for r in fastavro.reader(fh):
                if (r["run_id"] != RUN or r["model_name"] != MODEL or r["entity_id"] != CELL or r["is_warmup"]
                        or r["label"] is None or not t0 <= r["event_ms"] < t1):
                    continue
                if r["event_ms"] not in latest or r["label_version"] > latest[r["event_ms"]]["label_version"]:
                    latest[r["event_ms"]] = r
    slots = [{"slot_utc": iso(t), "forecast": latest[t]["prediction"], "base_rate": latest[t]["baseline"], "label": latest[t]["label"],
              "model_version": latest[t]["model_version"]} for t in sorted(latest)]
    by = {s["slot_utc"]: s for s in slots}
    problems = [f"{k}: {by.get(k, {}).get('forecast')} against {v}" for k, v in QUOTED.items()
                if k not in by or abs(by[k]["forecast"] - v) > 0.0005]
    if len(slots) != 56:
        problems.append(f"{len(slots)} slots, expected 56")
    if problems:
        raise SystemExit("the export does not give the quoted values: " + "; ".join(problems))
    out = {"what": f"forecast and base rate of cell {CELL} per 6-hourly slot, 2019-07-04 00:00 to 2019-07-17 18:00 UTC",
           "run_id": RUN, "model_name": MODEL, "cell": CELL, "generated_by": "scripts/p9_ridgecrest_figure.py --build-data",
           "source": "out/export/p5d-d1-after (local export of /seismic), side/uc3_evaluation, latest label version per slot, no warm-up",
           "events": origins(), "slots": slots,
           "checks": {"slots": len(slots), "quoted_values_equal": True, "quoted": QUOTED},
           "sources_sha256": {os.path.relpath(p, ROOT).replace(os.sep, "/"): sha256(p) for p in files if "dt=2019-07-" in p} | {
               "course-assets-v1/data/catalog_feed.csv": sha256(FEED)}}
    with open(DATA, "w", encoding="utf-8", newline="\n") as f:
        json.dump(out, f, indent=1)
        f.write("\n")
    print(json.dumps(out["checks"]))


def draw():
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.dates as mdates
    import matplotlib.pyplot as plt

    with open(DATA, encoding="utf-8") as f:
        d = json.load(f)
    to_dt = lambda s: datetime.fromisoformat(s.replace("Z", "+00:00"))     # noqa: E731
    t = [to_dt(s["slot_utc"]) for s in d["slots"]]
    p = [s["forecast"] for s in d["slots"]]
    b = [s["base_rate"] for s in d["slots"]]
    fig, ax = plt.subplots(figsize=(9.0, 4.6))
    ax.plot(t, p, color=COLOR["model"], linewidth=2, marker="o", markersize=3)
    ax.plot(t, b, color=COLOR["base"], linewidth=2, marker="o", markersize=3)
    for i, e in enumerate(d["events"]):
        x = to_dt(e["origin_utc"])
        ax.axvline(x, color=COLOR["event"], linewidth=1.2, linestyle="--")
        ax.text(x, 1.035, (f"{e['label']} {x:%m-%d %H:%M} " if i == 0 else f" {e['label']} {x:%m-%d %H:%M}"), fontsize=8,
                color=COLOR["event"], ha="right" if i == 0 else "left", va="bottom")
    ax.text(t[-1], p[-1], "  forecast (v1)", color="#222222", fontsize=8, va="center")
    ax.text(t[-1], b[-1], "  base rate", color="#222222", fontsize=8, va="center")
    ax.set_ylim(0, 1.1)
    ax.set_xlim(t[0], t[-1])
    ax.set_ylabel("probability of an M >= 3 within 7 days")
    ax.set_xlabel("slot (UTC)")
    ax.xaxis.set_major_locator(mdates.DayLocator(interval=1))
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%m-%d"))
    ax.grid(alpha=0.25, linewidth=0.6)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    ax.set_title(f"Cell {d['cell']} (Ridgecrest), run {d['run_id']}: forecast and base rate every 6 hours, 4 to 17 July 2019",
                 fontsize=10, pad=18)
    fig.tight_layout()
    os.makedirs(os.path.dirname(FIGURE), exist_ok=True)
    fig.savefig(FIGURE, dpi=120)
    print(FIGURE)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--build-data", action="store_true")
    a = ap.parse_args()
    if a.build_data:
        build_data()
    else:
        draw()
    return 0


if __name__ == "__main__":
    sys.exit(main())
