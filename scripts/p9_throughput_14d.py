"""UC1 throughput of the 14 bounded evidence runs at the defaults of the code (report section 14). Host only, reads existing logs.

Source: the events log of each bounded session (out/p7g/<tag>-bounded-<MMDD>_events.txt, written by scripts/p7g.ps1 in Phases 7g and 8d/8e).
Each session ran "defaults of the code, no switch", so UC1 ran at local[2] (SPARK_LOCAL_CORES unset; docs/results/phase7-summary.md, 7h
decision) on the 12 partitions of the day's waveform topic. The UC1 time is the harness stage "UC1 bounded": from the start of the UC1
container to its exit, so JVM, Spark and Python start-up are included. The live runs are not used: their UC1 follows the producers.

  python -B scripts/p9_throughput_14d.py            writes docs/results/p9-14day-uc1-throughput.json
"""
import hashlib
import json
import os
import re
import statistics
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(ROOT, "docs", "results", "p9-14day-uc1-throughput.json")
# day -> (session log, run id); tags as in the ROADMAP (7g tag c and d, 8d blocks e, f, h, i, j; g-bounded-0714 is the aborted p8-0714-bounded)
SESSIONS = {
    "0704": ("c-bounded-0704", "p7-exp1b-0704-bounded"), "0705": ("c-bounded-0705", "p7-exp1b-0705-bounded"),
    "0706": ("c-bounded-0706", "p7-exp1b-0706-bounded"), "0707": ("d-bounded-0707", "p7-exp1c-0707-bounded"),
    "0708": ("e-bounded-0708", "p8-0708-bounded"), "0709": ("e-bounded-0709", "p8-0709-bounded"),
    "0710": ("e-bounded-0710", "p8-0710-bounded"), "0711": ("f-bounded-0711", "p8-0711-bounded"),
    "0712": ("f-bounded-0712", "p8-0712-bounded"), "0713": ("f-bounded-0713", "p8-0713-bounded"),
    "0714": ("h-bounded-0714", "p8b-0714-bounded"), "0715": ("i-bounded-0715", "p8b-0715-bounded"),
    "0716": ("j-bounded-0716", "p8-0716-bounded"), "0717": ("j-bounded-0717", "p8-0717-bounded"),
}
CONSUMED = re.compile(r"UC1 bounded exit (\d+), consumed (\d+) of (\d+), (\d+) batch records")
STAGE = re.compile(r"stage (2019-07-\d\d) UC1 bounded: (\d+) s")
DEFAULTS = re.compile(r"kind bounded tag \w+ \(defaults of the code, no switch;")
FIGURES = re.compile(r"session figures \d+_bounded: (\{.*\})")


def sha256(path):
    with open(path, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


def parse(text):
    c, s = CONSUMED.search(text), STAGE.search(text)
    if not (c and s):
        raise ValueError("no UC1 bounded stage in the log")
    fig = FIGURES.search(text)
    peak = None
    if fig:
        m = re.search(r'"uc1_peak_mib": ([\d.]+)', fig.group(1))
        peak = float(m.group(1)) if m else None
    return {"exit": int(c.group(1)), "consumed": int(c.group(2)), "topic_messages": int(c.group(3)), "batches": int(c.group(4)),
            "uc1_seconds": int(s.group(2)), "defaults_of_the_code": bool(DEFAULTS.search(text)), "uc1_peak_mib": peak}


def build():
    days, sources = {}, {}
    for day, (name, run_id) in SESSIONS.items():
        path = os.path.join(ROOT, "out", "p7g", f"{name}_events.txt")
        with open(path, encoding="utf-8", errors="replace") as f:
            d = parse(f.read())
        d["run_id"] = run_id
        d["messages_per_second"] = round(d["consumed"] / d["uc1_seconds"], 1)
        days[day] = d
        sources[os.path.relpath(path, ROOT).replace(os.sep, "/")] = sha256(path)
    rates = [d["messages_per_second"] for d in days.values()]
    secs = [d["uc1_seconds"] for d in days.values()]
    return {
        "what": "UC1 bounded throughput of the 14 evidence days, 40 stations, at the defaults of the code (local[2], 12 partitions)",
        "generated_by": "scripts/p9_throughput_14d.py",
        "uc1_seconds_definition": "harness stage 'UC1 bounded': UC1 container start to exit, start-up included",
        "parallelism": "local[2] (code default; every session 'defaults of the code, no switch')",
        "days": days,
        "summary": {
            "days": len(days), "messages_total": sum(d["consumed"] for d in days.values()),
            "uc1_seconds_total": sum(secs), "uc1_seconds_median": statistics.median(secs), "uc1_seconds_min_max": [min(secs), max(secs)],
            "messages_per_second_median": statistics.median(rates), "messages_per_second_min_max": [min(rates), max(rates)],
            "batches_min_max": [min(d["batches"] for d in days.values()), max(d["batches"] for d in days.values())],
        },
        "checks": {
            "every_day_consumed_its_whole_topic": all(d["consumed"] == d["topic_messages"] for d in days.values()),
            "every_day_exit_0": all(d["exit"] == 0 for d in days.values()),
            "every_day_at_the_defaults_of_the_code": all(d["defaults_of_the_code"] for d in days.values()),
        },
        "note": "one run per day, sessions on different evenings with different host load (07-07: host busy, 818 s); no spread is claimed",
        "sources_sha256": sources,
    }


def main():
    r = build()
    with open(OUT, "w", encoding="utf-8", newline="\n") as f:
        json.dump(r, f, indent=1)
        f.write("\n")
    print(json.dumps({"summary": r["summary"], "checks": r["checks"]}))
    return 0 if all(r["checks"].values()) else 1


if __name__ == "__main__":
    sys.exit(main())
