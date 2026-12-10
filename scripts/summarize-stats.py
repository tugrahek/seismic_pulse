"""Peak memory per container and peak total from sample-stats.ps1 CSV files (rows: utc,container,'usage / limit').
  python scripts/summarize-stats.py out/logs/live_a1_stats.csv out/logs/live_b_stats.csv ..."""
import collections
import re
import sys

UNIT = {"B": 1, "KiB": 1024, "MiB": 1024 ** 2, "GiB": 1024 ** 3, "kB": 1000, "MB": 1000 ** 2, "GB": 1000 ** 3}


def to_bytes(text):
    m = re.match(r"([\d.]+)\s*([A-Za-z]+)", text.strip())
    return float(m.group(1)) * UNIT[m.group(2)]


for path in sys.argv[1:]:
    by_ts = collections.defaultdict(dict)
    peak = collections.defaultdict(float)
    limit = {}
    with open(path, encoding="utf-8-sig") as f:
        for line in f:
            parts = line.strip().split(",", 2)
            if len(parts) < 3 or " / " not in parts[2] or not parts[2][:1].isdigit():
                continue  # docker stats prints '-- / --' for a container that is just starting or stopping
            ts, name, usage = parts
            used, lim = usage.split(" / ")
            if re.match(r"seismic-(live|spark)", name):
                name = "spark-job"
            by_ts[ts][name] = max(by_ts[ts].get(name, 0), to_bytes(used))
            peak[name] = max(peak[name], to_bytes(used))
            limit[name] = lim
    totals = {ts: sum(v.values()) for ts, v in by_ts.items()}
    best = max(totals, key=totals.get) if totals else None
    print(f"{path}: samples={len(totals)} peak_total={totals[best] / 1024 ** 3:.2f} GiB at {best}")
    for n in sorted(peak):
        print(f"    {n:24s} peak {peak[n] / 1024 ** 2:8.0f} MiB (limit {limit[n]})")
