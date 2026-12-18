"""Phase 8d prep: the plan of a block of whole days (live session, then bounded session per day), the prefix map of the serve stage, and the Hive filter.

Pure functions (tested on the host, no cluster); scripts/p8d.ps1 and scripts/p7g.ps1 call the command line.

  p8_plan.py plan --days 2019-07-08,2019-07-09,2019-07-10 --tag e --expected data/p8_expected.json [--manifest data/p8_manifest.json] [--json]
  p8_plan.py prefix-map --map "2019-07-04..2019-07-06=p7-exp1b-,2019-07-07=p7-exp1c-,2019-07-08..2019-07-17=p8-"     lines 'MMDD prefix'
  p8_plan.py prefixes --map ... [--uc3 p7-exp1c-]                                                                   the distinct prefixes, comma separated
  p8_plan.py like --map ... [--uc3 p7-exp1c-]                                                                       SQL condition on run_id for all of them
  p8_plan.py row-count --listing F --needle bounded/experiment_runs/part-p8-0708-live.parquet                       entries in the listing section of a listing

Names follow scripts/p7g.ps1: topics p6.p7g-<tag>-<MMDD>.waveform.chunks / .catalog.feed / .live.triggers / .bounded.triggers, run ids <prefix><MMDD>-live /
-bounded. The expected waveform message count of a day comes from the per-file chunk counts (scripts/p8_expected.py) with the source-missing station-days
as gaps; the live session checks it against the end offset of the waveform topic after the producer."""
from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import date, timedelta

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p8_expected as ex  # noqa: E402

PREFIX = "p8-"
NOMINAL_DAY_MIN = 16.3          # live + bounded session of a nominal day (Phase 8 plan)
START_LIMIT_MIN = 150           # a day is not started when the block has run for 2.5 h
BLOCK_LIMIT_MIN = 180           # a block is at most 3 h


def mmdd(day: str) -> str:
    date.fromisoformat(day)
    return day[5:].replace("-", "")


def day_plan(day: str, tag: str, expected: dict, prefix: str = PREFIX) -> dict:
    m = mmdd(day)
    e = ex.expected_for_day(expected, day)
    topic = f"p6.p7g-{tag}-{m}"
    return {"day": day, "mmdd": m, "live_run": f"{prefix}{m}-live", "bounded_run": f"{prefix}{m}-bounded",
            "wave_topic": f"{topic}.waveform.chunks", "catalog_topic": f"{topic}.catalog.feed",
            "live_triggers": f"{topic}.live.triggers", "bounded_triggers": f"{topic}.bounded.triggers",
            "expected_messages": e["messages"], "chunks": e["chunks"], "heartbeats": e["heartbeats"], "files": e["files"], "gaps": e["gaps"],
            "sessions": [f"live-{m}", f"bounded-{m}"]}


def block_plan(days: list[str], tag: str, expected: dict, prefix: str = PREFIX) -> list[dict]:
    if not days:
        raise ValueError("no days")
    parsed = [date.fromisoformat(d) for d in days]
    if len(set(days)) != len(days):
        raise ValueError("a day is listed twice")
    if any(b - a != timedelta(days=1) for a, b in zip(parsed, parsed[1:])):
        raise ValueError("a block is whole consecutive days")
    return [day_plan(d, tag, expected, prefix) for d in days]


def may_start_day(elapsed_min: float) -> bool:
    """A day (its live and bounded session) starts only while the block has run for less than 2.5 h, so that the block ends within 3 h."""
    return elapsed_min < START_LIMIT_MIN


def parse_prefix_map(spec: str) -> dict[str, str]:
    """'2019-07-04..2019-07-06=p7-exp1b-,2019-07-07=p7-exp1c-' -> {'0704': 'p7-exp1b-', ...} (MMDD keyed, as p7g.ps1 names its groups)."""
    out: dict[str, str] = {}
    for item in [x.strip() for x in spec.split(",") if x.strip()]:
        if "=" not in item:
            raise ValueError(f"no '=' in {item!r}")
        days, prefix = item.rsplit("=", 1)
        if not prefix:
            raise ValueError(f"empty prefix in {item!r}")
        if ".." in days:
            a, b = (date.fromisoformat(x) for x in days.split(".."))
            if b < a:
                raise ValueError(f"range backwards: {days}")
            span = [(a + timedelta(days=i)).isoformat() for i in range((b - a).days + 1)]
        else:
            span = [date.fromisoformat(days).isoformat()]
        for d in span:
            if mmdd(d) in out:
                raise ValueError(f"{d} is in the map twice")
            out[mmdd(d)] = prefix
    return out


def prefixes(mapping: dict[str, str], uc3: str = "") -> list[str]:
    seen = []
    for p in list(mapping.values()) + ([uc3] if uc3 else []):
        if p not in seen:
            seen.append(p)
    return seen


def like_condition(pfx: list[str]) -> str:
    """The Hive filter of the one GROUP BY run_id query per table: every run id of the experiment, whichever prefix it has."""
    if not pfx:
        raise ValueError("no prefix")
    for p in pfx:
        if not p or any(c in p for c in "'%_ \\"):
            raise ValueError(f"unsafe prefix {p!r}")
    return "(" + " OR ".join(f"run_id LIKE '{p}%'" for p in pfx) + ")"


def listing_entries(lines, needle: str) -> int:
    """Entries of /seismic whose path contains `needle`, counted in the listing section only. A full listing (scripts/list-seismic.sh) names every file twice:
    in '== listing' and again in '== checksums'; a light listing has the first section only. (B1, 07-10: the full listing after the last session made the
    driver count 2 entries for the experiment_runs row and stop.)"""
    n = 0
    for ln in lines:
        ln = ln.rstrip("\r\n")
        if ln.startswith("== checksums") or ln.startswith("== totals"):
            break
        if needle in ln and not ln.startswith("=="):
            n += 1
    return n


def format_plan(plan: list[dict], tag: str, expected_head: str = "<HEAD>") -> list[str]:
    lines = [f"block tag {tag}: {len(plan)} days, {2 * len(plan)} sessions (live, then bounded, one cluster session each), at most {BLOCK_LIMIT_MIN} min, "
             f"no day starts after {START_LIMIT_MIN} min, nominal {NOMINAL_DAY_MIN * len(plan):.0f} min"]
    for i, p in enumerate(plan):
        gap = f", gaps {','.join(p['gaps'])}" if p["gaps"] else ""
        lines.append(f"day {p['day']}: expected waveform messages {p['expected_messages']:,} (chunks {p['chunks']:,} + heartbeats {p['heartbeats']:,}; "
                     f"{p['files']} files{gap})")
        lines.append(f"  topics: {p['wave_topic']}  {p['catalog_topic']}  {p['live_triggers']}  {p['bounded_triggers']}")
        lines.append(f"  run ids: {p['live_run']}  {p['bounded_run']}")
        first, last = i == 0, i == len(plan) - 1
        lines.append(f"  session live-{p['mmdd']}: listing {'FULL (block start)' if first else 'light'} before, light after")
        lines.append(f"  session bounded-{p['mmdd']}: listing light before, {'FULL (block end)' if last else 'light'} after")
    return lines


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("plan"); p.add_argument("--days", required=True); p.add_argument("--tag", required=True); p.add_argument("--expected", required=True)
    p.add_argument("--manifest"); p.add_argument("--prefix", default=PREFIX); p.add_argument("--json", action="store_true")
    r = sub.add_parser("row-count"); r.add_argument("--listing", required=True); r.add_argument("--needle", required=True)
    for name in ("prefix-map", "prefixes", "like"):
        q = sub.add_parser(name); q.add_argument("--map", required=True)
        if name != "prefix-map":
            q.add_argument("--uc3", default="")
    a = ap.parse_args(argv[1:])
    if a.cmd == "plan":
        exp = ex.load_expected(a.expected)
        days = [d for d in a.days.split(",") if d]
        plan = block_plan(days, a.tag, exp, a.prefix)
        if a.manifest:
            with open(a.manifest, encoding="utf-8") as f:
                man = json.load(f)
            problems = [x for d in days for x in ex.check_against_manifest(exp, man, d)]
            if problems:
                print("\n".join(problems), file=sys.stderr)
                return 1
        print(json.dumps(plan) if a.json else "\n".join(format_plan(plan, a.tag)))
        return 0
    if a.cmd == "row-count":
        with open(a.listing, encoding="utf-8", errors="replace") as f:
            print(listing_entries(f, a.needle))
        return 0
    m = parse_prefix_map(a.map)
    if a.cmd == "prefix-map":
        print("\n".join(f"{k} {v}" for k, v in sorted(m.items())))
    elif a.cmd == "prefixes":
        print(",".join(prefixes(m, a.uc3)))
    elif a.cmd == "like":
        print(like_condition(prefixes(m, a.uc3)))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
