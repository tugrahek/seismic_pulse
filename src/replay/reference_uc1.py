"""Offline reference for UC1 on real data, and the throughput of the UC1 core. Runs in the Linux replay image.

For each station it reads one window of the day's miniSEED file and
  1. cuts it into chunks exactly as the reference producer does, adds one heartbeat per event second, and feeds them to the
     UC1 core one by one, with the state dumped and loaded every --batch records (what one micro-batch costs); this is timed;
  2. runs the course helpers once over the same samples without any chunking (the reference);
and compares the ON/OFF times (must be exactly equal) and the ratio at each onset.

--events also writes, per station, the ON/OFF times of the helpers and of an independent detector built from ObsPy only
(bandpass, recursive_sta_lta, trigger_onset), and the end of the audio a Spark replay of this window releases, so that a
run's trigger table can be compared with both (src/replay/compare_uc1.py reference).

  python /work/src/replay/reference_uc1.py --start 2019-07-06T03:00:00Z --hours 1 --out /out/logs/uc1_reference.json
"""
import argparse
import csv
import json
import os
import platform
import sys
import time
from datetime import datetime

sys.path.insert(0, "/work/src")


def iso_ms(text):
    return int(datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp() * 1000)


def station_files(assets, cache, stations, date):
    sel = [s for s in csv.DictReader(open(os.path.join(assets, "data", "stations.csv"), encoding="utf-8"))
           if (s["dev_tier"] == "yes" if stations == "dev" else s["station"] in stations.split(","))]
    keys = {r["seed_id"]: r["s3_key"] for r in csv.DictReader(open(os.path.join(assets, "data", "manifest.csv")))
            if r["date"] == date and r["status"] != "missing"}
    return [(s["seed_id"], os.path.join(cache, os.path.basename(keys[s["seed_id"]]))) for s in sel if s["seed_id"] in keys]


def with_heartbeats(chunks, t0, t1):
    """The producer's order for one channel: heartbeat t goes out before the first chunk that ends after t."""
    out, next_hb = [], t0 + 1000
    for c in chunks:
        end = c["start_event_ms"] + len(c["samples"]) * 10
        while next_hb <= end and next_hb <= t1:
            out.append(("hb", next_hb))
            next_hb += 1000
        out.append(("chunk", c))
    out += [("hb", t) for t in range(next_hb, t1 + 1, 1000)]
    return out


def run_core(uc1, params, sens, records, flush_ms, batch):
    part = uc1.Uc1Partition(params, sens)
    out = []
    for i, (kind, r) in enumerate(records):
        if batch and i and i % batch == 0:
            part = uc1.Uc1Partition.load(part.dump(), params, sens)
        if kind == "hb":
            out += part.heartbeat(r)
        else:
            out += part.chunk(r["seed_id"], r["start_event_ms"], r["samples"], r["sampling_rate"])
    out += part.heartbeat(flush_ms)
    return out, part


def whole_trace_reference(sh, path, seed_id, sensitivity, first_ms, end_ms):
    from obspy import UTCDateTime, read
    st = read(path, format="MSEED", starttime=UTCDateTime((first_ms - 1000) / 1000), endtime=UTCDateTime((end_ms + 1000) / 1000))
    st.merge(method=-1)
    if len(st) != 1:
        raise SystemExit(f"{seed_id}: {len(st)} traces in the window; this reference needs gap-free data")
    tr = st[0]
    t0 = int(round(tr.stats.starttime.timestamp * 1000))
    i0, i1 = (first_ms - t0) // 10, (end_ms - t0) // 10
    samples = [int(v) for v in tr.data[i0:i1]]
    state = sh.stalta_init()
    ratios = sh.recursive_stalta(sh.bandpass(sh.counts_to_velocity(samples, sensitivity), sh.bandpass_init()), state)
    events = [(k, t, r) for k, t, r in sh.triggers(ratios, state, first_ms)]
    return samples, events


def obspy_events(samples, sensitivity, params, first_ms):
    """Independent of the course helpers: ObsPy's own band-pass, recursive STA/LTA (1 s / 30 s) and onset picking."""
    import numpy as np
    from obspy.signal.filter import bandpass
    from obspy.signal.trigger import recursive_sta_lta, trigger_onset
    x = bandpass(np.asarray(samples, dtype=np.float64) / sensitivity, 1.0, 20.0, df=100.0, corners=2, zerophase=False)
    events = []
    for on, off in trigger_onset(recursive_sta_lta(x, 100, 3000), params.on_threshold, params.off_threshold):
        # off is the last sample above the OFF threshold; our TRIGGER_OFF is the first sample below it
        events += [("TRIGGER_ON", first_ms + int(on) * 10), ("TRIGGER_OFF", first_ms + (int(off) + 1) * 10)]
    return events


def released_until(chunks, lateness_ms, final_clock_ms):
    """End of the last chunk a replay releases: a chunk leaves the reorder buffer when its end + lateness <= clock."""
    ends = [c["start_event_ms"] + len(c["samples"]) * 10 for c in chunks]
    return max(e for e in ends if e + lateness_ms <= final_clock_ms)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--assets", default="/assets")
    ap.add_argument("--cache", default="/cache")
    ap.add_argument("--rules", default="/work/conf/rules.v1.json")
    ap.add_argument("--stations", default="dev")
    ap.add_argument("--start", default="2019-07-06T03:00:00Z")
    ap.add_argument("--hours", type=int, default=1)
    ap.add_argument("--batch", type=int, default=8000, help="records between two state dump/load (0 = never)")
    ap.add_argument("--out")
    ap.add_argument("--events", help="write helper and ObsPy trigger times per station to this file")
    a = ap.parse_args()
    sys.path.insert(0, os.path.join(a.assets, "seismohelpers", "python"))
    import seismohelpers as sh
    from seismic import config as cfgmod
    from seismic import uc1

    params = uc1.Params.from_rules(cfgmod.load(a.rules).raw)
    sens = uc1.load_sensitivities(os.path.join(a.assets, "data", "stations.csv"))
    t0 = iso_ms(a.start)
    t1 = t0 + a.hours * 3_600_000
    result = {"window": [a.start, a.hours], "batch_records": a.batch, "python": platform.python_version(),
              "cpus": os.cpu_count(), "params": params.__dict__, "stations": {}}
    ok = True
    events = {}
    for seed_id, path in station_files(a.assets, a.cache, a.stations, a.start[:10]):
        chunks = list(sh.miniseed_to_chunks(path, start_ms=t0, end_ms=t1))
        n = sum(len(c["samples"]) for c in chunks)
        records = with_heartbeats(chunks, t0, t1)
        first = chunks[0]["start_event_ms"]
        end = chunks[-1]["start_event_ms"] + len(chunks[-1]["samples"]) * 10
        times = []
        for _ in range(3):
            started = time.perf_counter()
            out, part = run_core(uc1, params, sens, records, end + 10_000, a.batch)
            times.append(time.perf_counter() - started)
        got = [(r["kind"], r["trigger_event_ms"], r["peak_ratio"]) for r in out if r["record_type"] == uc1.TRIGGER]
        samples, want = whole_trace_reference(sh, path, seed_id, sens[seed_id], first, end)
        streamed = [s for c in chunks for s in c["samples"]]
        onset = {t: r for k, t, r in want if k == "TRIGGER_ON"}
        station = {
            "chunks": len(chunks), "samples": n, "state_bytes": len(part.dump()),
            "seconds_core": [round(x, 3) for x in times],
            "same_samples": samples == streamed,
            "triggers_core": len(got), "triggers_reference": len(want),
            "times_equal": [(k, t) for k, t, _ in got] == [(k, t) for k, t, _ in want],
            "max_onset_ratio_difference": max((abs(r - onset[t]) for k, t, r in got if k == "TRIGGER_ON" and t in onset),
                                              default=0.0),
            "health_rows": sum(1 for r in out if r["record_type"] == uc1.HEALTH),
            "late": part.channels[seed_id].too_late, "duplicates": part.channels[seed_id].duplicates,
            "resets": part.channels[seed_id].resets,
        }
        result["stations"][seed_id] = station
        if a.events:
            events[seed_id] = {"released_until_ms": released_until(chunks, params.lateness_ms, max(t1, end)),
                               "helpers": [(k, t) for k, t, _ in want],
                               "obspy": obspy_events(samples, sens[seed_id], params, first)}
        ok = ok and station["same_samples"] and station["times_equal"] and station["max_onset_ratio_difference"] <= 1e-9
        print(seed_id, json.dumps(station), file=sys.stderr, flush=True)
    per_hour = [sorted(s["seconds_core"])[1] / a.hours for s in result["stations"].values()]
    result["seconds_per_station_hour"] = {"median": round(sorted(per_hour)[len(per_hour) // 2], 3), "max": round(max(per_hour), 3)}
    result["extrapolated_day_seconds_5_stations_one_core"] = round(sum(per_hour) / len(per_hour) * 5 * 24, 1)
    result["all_equal"] = ok
    text = json.dumps(result, indent=1)
    print(text)
    if a.events:
        with open(a.events, "w", encoding="utf-8") as f:
            json.dump(events, f)
    if a.out:
        with open(a.out, "w", encoding="utf-8") as f:
            f.write(text + "\n")
    if not ok:
        sys.exit(1)


if __name__ == "__main__":
    main()
