"""Offline P-wave features of every station trigger of the Dev day (the UC4 feature hook of the UC1 core on real data). Runs in the
Linux replay image (ObsPy), writes under --out:

  dev_day_features.jsonl   one record per TRIGGER_ON: seed_id, trigger_event_ms, status, pd, tauc, wall fields
  dev_day_triggers.jsonl   every trigger and health record of the flag-off run (what Phase 2 produces), for comparison on the host
  report.json              counts, the flag-on against flag-off comparison, and the whole-trace check of one hour

The chunks are cut as the reference producer cuts them and fed in the producer's order (one heartbeat per event second, a chunk
when its end is reached) to two UC1 partitions side by side, one with the feature hook switched off and one with it on. One
partition holds all five stations; that changes when a chunk is released but not what the stations produce. The check hour
is read again as an unchunked trace (ObsPy) and every trigger's window is cut from it and given to dsp.pd_tauc directly.

  .\\scripts\\replay.ps1 uc4_offline_features --out /out/p6a --start 2019-07-06T00:00:00Z --hours 24 --check-hour 2019-07-06T03:00:00Z
"""
import argparse
import csv
import json
import os
import sys
import time
from collections import Counter
from datetime import datetime

sys.path.insert(0, "/work/src")

HOUR = 3_600_000


def iso_ms(text):
    return int(datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp() * 1000)


def station_files(assets, cache, date):
    dev = [s["seed_id"] for s in csv.DictReader(open(os.path.join(assets, "data", "stations.csv"), encoding="utf-8"))
           if s["dev_tier"] == "yes"]
    keys = {r["seed_id"]: r["s3_key"] for r in csv.DictReader(open(os.path.join(assets, "data", "manifest.csv")))
            if r["date"] == date and r["status"] != "missing"}
    return [(s, os.path.join(cache, os.path.basename(keys[s]))) for s in dev if s in keys]


def hour_stream(sh, files, h0):
    """(due_ms, order, seed, start, item) in the producer's order: a heartbeat before a chunk that ends at the same time."""
    out = [(h0 + 1000 * k, 0, "", 0, ("hb", h0 + 1000 * k)) for k in range(1, 3601)]
    for seed_id, path in files:
        for c in sh.miniseed_to_chunks(path, start_ms=h0, end_ms=h0 + HOUR):
            end = c["start_event_ms"] + len(c["samples"]) * 10
            out.append((end, 1, c["seed_id"], c["start_event_ms"], ("chunk", c)))
    out.sort(key=lambda x: x[:4])
    return out


def whole_trace_check(sh, dsp, files, sens, features, h0):
    """Every ON trigger of the hour: the tracker's Pd and tau_c against dsp.pd_tauc on the same window cut from the unchunked trace."""
    from obspy import UTCDateTime, read
    compared, equal, invalid, worst = 0, 0, 0, 0.0
    for seed_id, path in files:
        st = read(path, format="MSEED", starttime=UTCDateTime((h0 - 1000) / 1000), endtime=UTCDateTime((h0 + HOUR + 15_000) / 1000))
        st.merge(method=-1)
        if len(st) != 1:
            raise SystemExit(f"{seed_id}: {len(st)} traces around the check hour; this check needs gap-free data")
        tr = st[0]
        t0 = int(round(tr.stats.starttime.timestamp * 1000))
        counts = [int(v) for v in tr.data]
        for r in features:
            if r["seed_id"] != seed_id or not h0 <= r["trigger_event_ms"] < h0 + HOUR:
                continue
            idx, rest = divmod(r["trigger_event_ms"] - t0, 10)
            if rest:
                raise SystemExit(f"{seed_id}: trigger {r['trigger_event_ms']} is off the sample grid of the trace")
            pd, tauc = dsp.pd_tauc(dsp.counts_to_velocity(counts[idx:idx + 300], sens[seed_id]))
            if r["status"] != "ok":
                invalid += 1
                continue
            compared += 1
            equal += (pd == r["pd"] and tauc == r["tauc"])
            worst = max(worst, abs(pd - r["pd"]) / pd, abs(tauc - r["tauc"]) / tauc)
    return {"compared": compared, "equal": equal, "not_ok_in_hour": invalid, "max_relative_difference": worst}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--assets", default="/assets")
    ap.add_argument("--cache", default="/cache")
    ap.add_argument("--rules", default="/work/conf/rules.v1.json")
    ap.add_argument("--start", default="2019-07-06T00:00:00Z")
    ap.add_argument("--hours", type=int, default=24)
    ap.add_argument("--check-hour", default="2019-07-06T03:00:00Z")
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    sys.path.insert(0, os.path.join(a.assets, "seismohelpers", "python"))
    import seismohelpers as sh
    from seismohelpers import dsp
    from seismic import config as cfgmod
    from seismic import uc1, uc4

    started = time.perf_counter()
    params = uc1.Params.from_rules(cfgmod.load(a.rules).raw)
    sens = uc1.load_sensitivities(os.path.join(a.assets, "data", "stations.csv"))
    t0 = iso_ms(a.start)
    files = station_files(a.assets, a.cache, a.start[:10])
    off, on = uc1.Uc1Partition(params, sens), uc1.Uc1Partition(params, sens, uc4.FeatureParams())
    features, others, mismatched, first_mismatch, chunks = [], [], 0, None, 0
    for h in range(a.hours):
        for due, _, _, _, (kind, item) in hour_stream(sh, files, t0 + h * HOUR):
            if kind == "hb":
                got_off, got_on = off.heartbeat(item), on.heartbeat(item)
            else:
                chunks += 1
                got_off = off.chunk(item["seed_id"], item["start_event_ms"], item["samples"], item["sampling_rate"])
                got_on = on.chunk(item["seed_id"], item["start_event_ms"], item["samples"], item["sampling_rate"], wall_ms=due)
            same = [r for r in got_on if r["record_type"] != uc4.FEATURES]
            if same != got_off:
                mismatched += 1
                first_mismatch = first_mismatch or {"off": got_off[:3], "on": same[:3]}
            features += [r for r in got_on if r["record_type"] == uc4.FEATURES]
            others += got_off
        print(f"hour {h} done: {len(features)} features", file=sys.stderr, flush=True)
    end_ms = t0 + a.hours * HOUR
    flush = end_ms + 70_000  # past the incomplete limit of the last windows
    got_off, got_on = off.heartbeat(flush), on.heartbeat(flush)
    same = [r for r in got_on if r["record_type"] != uc4.FEATURES]
    mismatched += same != got_off
    features += [r for r in got_on if r["record_type"] == uc4.FEATURES]
    others += got_off

    triggers_on = [r for r in others if r["record_type"] == uc1.TRIGGER and r["kind"] == "TRIGGER_ON"]
    keys_features = Counter((r["seed_id"], r["trigger_event_ms"]) for r in features)
    keys_on = Counter((r["seed_id"], r["trigger_event_ms"]) for r in triggers_on)
    ok = [r for r in features if r["status"] == uc4.OK]
    report = {
        "start": a.start, "hours": a.hours, "stations": [s for s, _ in files], "chunks": chunks,
        "records_flag_off": dict(Counter(r["record_type"] for r in others)),
        "calls_where_flag_on_differs_from_flag_off": mismatched, "first_difference": first_mismatch,
        "trigger_on": len(triggers_on), "feature_records": len(features),
        "one_record_per_trigger": keys_features == keys_on, "status": dict(sorted(Counter(r["status"] for r in features).items())),
        "pending_windows_at_end": on.features.pending(),
        "valid_pd_range_m": [min(r["pd"] for r in ok), max(r["pd"] for r in ok)],
        "valid_tauc_range_s": [min(r["tauc"] for r in ok), max(r["tauc"] for r in ok)],
        "wall_order_ok": all(r["third_chunk_arrival_wall_ms"] <= r["ready_wall_ms"] for r in ok),
        "whole_trace_check": whole_trace_check(sh, dsp, files, sens, features, iso_ms(a.check_hour)),
        "seconds": round(time.perf_counter() - started, 1),
    }
    os.makedirs(a.out, exist_ok=True)
    with open(os.path.join(a.out, "dev_day_features.jsonl"), "w", encoding="utf-8", newline="\n") as f:
        f.writelines(json.dumps(r) + "\n" for r in features)
    with open(os.path.join(a.out, "dev_day_triggers.jsonl"), "w", encoding="utf-8", newline="\n") as f:
        f.writelines(json.dumps(r) + "\n" for r in others if r["record_type"] in (uc1.TRIGGER, uc1.HEALTH))
    with open(os.path.join(a.out, "report.json"), "w", encoding="utf-8", newline="\n") as f:
        json.dump(report, f, indent=1)
    print(json.dumps(report, indent=1))
    if mismatched or not report["one_record_per_trigger"]:
        sys.exit(1)


if __name__ == "__main__":
    main()
