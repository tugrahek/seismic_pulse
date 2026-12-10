"""Checks that publishing triggers changes nothing in the UC1 tables and that the derived topic is what UC2 relies on.
Runs on the host.

  check_publish.py --export out/export/<name> --on RUN --off RUN --dump out/p3/<topic>.jsonl \\
      --reference-export out/export/dev-a --reference-run RUN --out out/logs/<name>.json

Tables (compared row by row, leaving out run_id and emitted_wall_ms): the run with publishing, the run without and the
reference run must hold the same rows. Topic: its triggers are exactly the rows of the publishing run, each once; every
input partition reports a clock that never goes back and never overtakes one of its triggers; no trigger arrives at or
below the frontier, also when the topic is fed through the UC2 core."""
import argparse
import json
import os
import sys
from collections import Counter

sys.dont_write_bytecode = True  # the course package is read-only
from compare_uc1 import ASSETS, ROOT, canon, load  # noqa: E402

sys.path.insert(0, os.path.join(ASSETS, "seismohelpers", "python"))
sys.path.insert(0, os.path.join(ROOT, "src"))
from seismohelpers.io import CHUNK_MS  # noqa: E402
from seismic import config as cfgmod  # noqa: E402
from seismic import uc2  # noqa: E402

TABLES = ("triggers_avro", "station_health_avro")
KEY = ("seed_id", "kind", "trigger_event_ms", "peak_ratio")


def tables(export: str, run: str) -> dict:
    return {t: [r for r in load(export, t) if r["run_id"] == run] for t in TABLES}


def difference(a: list, b: list) -> dict:
    x, y = Counter(canon(a)), Counter(canon(b))
    return {"rows_a": len(a), "rows_b": len(b), "only_a": sum((x - y).values()), "only_b": sum((y - x).values())}


def check_topic(lines: list, rows: list, partitions: int) -> dict:
    messages = [m["value"] for m in sorted(lines, key=lambda m: (m["partition"], m["offset"]))]
    triggers = [m for m in messages if m["type"] == "trigger"]
    published = Counter(tuple(m[k] for k in KEY) for m in triggers)
    table = Counter(tuple(r[k] for k in KEY) for r in rows)
    clocks, lateness, backwards, overtaken, behind_frontier = {}, 0, 0, 0, 0
    for m in messages:
        if m["type"] == "progress":
            p = m["partition"]
            backwards += m["clock_ms"] < clocks.get(p, 0)
            clocks[p] = max(clocks.get(p, 0), m["clock_ms"])
            lateness = m["lateness_ms"]
        elif m["type"] == "trigger":
            bound = lateness + CHUNK_MS
            overtaken += m["partition"] in clocks and m["trigger_event_ms"] <= clocks[m["partition"]] - bound
            behind_frontier += len(clocks) == partitions and m["trigger_event_ms"] <= min(clocks.values()) - bound
    core = uc2.Uc2(uc2.Params.from_rules(cfgmod.load(os.path.join(ROOT, "conf", "rules.v1.json")).raw),
                   uc2.load_stations(os.path.join(ASSETS, "data", "stations.csv")), partitions)
    out = []
    for m in messages + [{"type": "end_of_input"}]:
        out += core.feed(m)
    result = {
        "messages": len(messages), "types": dict(Counter(m["type"] for m in messages)),
        "kafka_partitions_used": sorted({m["partition"] for m in lines}),
        "triggers": len(triggers), "table_rows": len(rows),
        "missing_from_topic": sum((table - published).values()), "not_in_table": sum((published - table).values()),
        "input_partitions_reporting": sorted(clocks), "clock_went_back": backwards,
        "triggers_overtaken_by_their_partition_clock": overtaken, "triggers_behind_frontier": behind_frontier,
        "uc2_core_late_triggers": sum(r["record_type"] == uc2.LATE_TRIGGER for r in out),
        "uc2_core_candidates": len({r["candidate_id"] for r in out if r["record_type"] == uc2.CANDIDATE}),
    }
    result["ok"] = (result["triggers"] > 0 and sorted(clocks) == list(range(partitions))
                    and result["kafka_partitions_used"] == [0] and not any(result[k] for k in (
                        "missing_from_topic", "not_in_table", "clock_went_back",
                        "triggers_overtaken_by_their_partition_clock", "triggers_behind_frontier",
                        "uc2_core_late_triggers")))
    return result


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    for name in ("--export", "--on", "--off", "--dump", "--reference-export", "--reference-run", "--out"):
        ap.add_argument(name, required=True)
    ap.add_argument("--partitions", type=int, default=12, help="partitions of the waveform topic")
    a = ap.parse_args()
    on, off = tables(a.export, a.on), tables(a.export, a.off)
    reference = tables(a.reference_export, a.reference_run)
    result = {"on": a.on, "off": a.off, "reference": a.reference_run, "tables": {}}
    ok = True
    for t in TABLES:
        pairs = {"on_vs_off": difference(on[t], off[t]), "on_vs_reference": difference(on[t], reference[t]),
                 "off_vs_reference": difference(off[t], reference[t])}
        same = all(d["rows_a"] and not d["only_a"] and not d["only_b"] for d in pairs.values())
        result["tables"][t] = {**pairs, "ok": same}
        ok &= same
    with open(a.dump, encoding="utf-8") as f:
        lines = [json.loads(line) for line in f]
    result["topic"] = check_topic(lines, on["triggers_avro"], a.partitions)
    result["ok"] = ok and result["topic"]["ok"]
    text = json.dumps(result, indent=1)
    print(text)
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        f.write(text + "\n")
    sys.exit(0 if result["ok"] else 1)


if __name__ == "__main__":
    main()
