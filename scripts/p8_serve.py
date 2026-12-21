"""Phase 8e prep: the explicit list of the evidence run ids of the 14 days, the aborted run ids, and the check that every run id found in the export or in Hive is one of them.

Pure functions (tested on the host, no cluster); scripts/p7g.ps1 (serve stage) calls the command line.

  p8_serve.py map                                          the prefix map of the 14 days (EVIDENCE_MAP), for -PrefixMap
  p8_serve.py allowlist [--map M] [--uc3 P]                the evidence run ids, comma separated (28 day ids + the 2 UC3 ids)
  p8_serve.py require --ids a,b,c [--map M] [--uc3 P]      exit 1 if one of the ids is not in the allowlist (an aborted id, an unknown id)
  p8_serve.py classify --hive TSV [--map M] [--uc3 P]      a saved 'SELECT run_id, count(*) ... GROUP BY run_id': evidence / aborted, ignored / other / UNKNOWN; exit 1 on UNKNOWN
  p8_serve.py scan-export --export DIR [--map M] [--uc3 P] the same for the run ids named by the part files of an export; exit 1 on UNKNOWN

A run id is EVIDENCE when it is in the allowlist, ABORTED (reported separately as "aborted, ignored", never counted) when it is in ABORTED, UNKNOWN when it carries a prefix of
this experiment (p7-exp1b-, p7-exp1c-, p8-, p8b-) but is in neither list, and OTHER otherwise (the runs of the earlier phases, not part of the 14 days). UNKNOWN fails the stage:
nothing is skipped silently.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
from datetime import date, timedelta

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p8_plan as pl  # noqa: E402
import p7g_hive as hv  # noqa: E402

FIRST_DAY, LAST_DAY = "2019-07-04", "2019-07-17"
UC3_PREFIX = "p7-exp1c-"
# Evidence: 07-04 to 07-06 p7-exp1b- (Experiment 1, tag c), 07-07 p7-exp1c- (tag d, replaces the aborted p7-exp1b-0707-live), 07-08 to 07-13 p8- (blocks B1, B2), 07-14: live p8- (tag g),
# bounded p8b- (tag h, replaces the aborted p8-0714-bounded), 07-15 p8b- (tag i, replaces the aborted p8-0715-live), 07-16 and 07-17 p8-.
EVIDENCE_MAP = ("2019-07-04..2019-07-06=p7-exp1b-,2019-07-07=p7-exp1c-,2019-07-08..2019-07-13=p8-,2019-07-14=p8-,2019-07-14:bounded=p8b-,"
                "2019-07-15=p8b-,2019-07-16..2019-07-17=p8-")
# Run ids that left partial files in /seismic and are not evidence (docs/ROADMAP.md, "Aborted runs"): run id -> replacement
ABORTED = {
    "p6-lat-m64-a": "p6-lat-m64-b",
    "p7-exp1-0704-live": "p7-exp1b-0704-live",
    "p7-exp1-0704-bounded": "p7-exp1b-0704-bounded",
    "p7-exp1b-0707-live": "p7-exp1c-0707-live",
    "p8-0714-bounded": "p8b-0714-bounded",
    "p8-0715-live": "p8b-0715-live",
}
EXPERIMENT_PREFIXES = ("p7-exp1b-", "p7-exp1c-", "p8-", "p8b-")
PART = re.compile(r"part-(.+?-(?:live|bounded))(?:-[^/]*)?\.(?:avro|parquet)$")


def days() -> list[str]:
    a = date.fromisoformat(FIRST_DAY)
    return [(a + timedelta(days=i)).isoformat() for i in range((date.fromisoformat(LAST_DAY) - a).days + 1)]


def resolve(spec: str = EVIDENCE_MAP) -> dict[str, tuple[str, str]]:
    """{'0704': (live run id, bounded run id), ...} for the 14 days, as scripts/p7g.ps1 builds its groups: the prefix of the day for both, the bounded override for the bounded id."""
    base = pl.parse_prefix_map(spec)
    over = pl.parse_bounded_overrides(spec)
    out = {}
    for d in days():
        m = pl.mmdd(d)
        if m not in base:
            raise ValueError(f"{d} is not in the map")
        out[m] = (f"{base[m]}{m}-live", f"{over.get(m, base[m])}{m}-bounded")
    extra = set(base) - set(out)
    if extra:
        raise ValueError(f"days outside {FIRST_DAY}..{LAST_DAY} in the map: {sorted(extra)}")
    return out


def allowlist(spec: str = EVIDENCE_MAP, uc3: str = UC3_PREFIX) -> list[str]:
    ids = [r for pair in resolve(spec).values() for r in pair]
    if uc3:
        ids += [f"{uc3}uc3-live", f"{uc3}uc3-bounded"]
    if len(set(ids)) != len(ids):
        raise ValueError("a run id is in the allowlist twice")
    hit = sorted(set(ids) & set(ABORTED))
    if hit:
        raise ValueError(f"aborted run ids in the allowlist: {hit}")
    return ids


def classify_id(run_id: str, allow: set[str]) -> str:
    if run_id in allow:
        return "evidence"
    if run_id in ABORTED:
        return "aborted"
    if run_id.startswith(EXPERIMENT_PREFIXES):
        return "unknown"
    return "other"


def classify(counts: dict[str, int], spec: str = EVIDENCE_MAP, uc3: str = UC3_PREFIX) -> dict:
    """counts: run id -> rows (or files). Returns the groups; ok is False when an UNKNOWN id is present (the stage stops)."""
    allow = set(allowlist(spec, uc3))
    groups = {"evidence": {}, "aborted, ignored": {}, "other": {}, "UNKNOWN": {}}
    key = {"evidence": "evidence", "aborted": "aborted, ignored", "other": "other", "unknown": "UNKNOWN"}
    for r, n in sorted(counts.items()):
        groups[key[classify_id(r, allow)]][r] = n
    return {"ok": not groups["UNKNOWN"], **groups}


def export_run_ids(export_dir: str) -> dict[str, int]:
    """Files per run id in an export folder, from the names of the part files (part-<run id>-b000001.avro, -s<segment>.avro)."""
    out: dict[str, int] = {}
    for root, _dirs, files in os.walk(export_dir):
        for f in files:
            m = PART.match(f)
            if m:
                out[m.group(1)] = out.get(m.group(1), 0) + 1
    return out


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("map")
    for name in ("allowlist", "require", "classify", "scan-export"):
        q = sub.add_parser(name)
        q.add_argument("--map", default=EVIDENCE_MAP)
        q.add_argument("--uc3", default=UC3_PREFIX)
        if name == "require":
            q.add_argument("--ids", required=True)
        if name == "classify":
            q.add_argument("--hive", required=True)
        if name == "scan-export":
            q.add_argument("--export", required=True)
    a = ap.parse_args(argv[1:])
    if a.cmd == "map":
        print(EVIDENCE_MAP)
        return 0
    if a.cmd == "allowlist":
        print(",".join(allowlist(a.map, a.uc3)))
        return 0
    if a.cmd == "require":
        allow = set(allowlist(a.map, a.uc3))
        bad = [r for r in a.ids.split(",") if r and r not in allow]
        print(json.dumps({"ok": not bad, "not_in_allowlist": bad}))
        return 0 if not bad else 1
    counts = hv.read_counts(a.hive) if a.cmd == "classify" else export_run_ids(a.export)
    r = classify(counts, a.map, a.uc3)
    print(json.dumps(r))
    return 0 if r["ok"] else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
