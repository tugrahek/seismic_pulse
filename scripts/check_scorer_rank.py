"""Tiny hand-made export: does the course scorer read candidates_avro under rule_version=v1/dt=, and does it keep the
highest (state rank, catalog_version) row of a candidate (scorer.py lines 27-28, 37-60 and 129-138)? Runs on the host
with the unmodified scorer and writes only below the directory given, which must be new:

  check_scorer_rank.py out/p3/scorer-rank"""
import csv, json, os, subprocess, sys
from datetime import datetime, timezone

sys.dont_write_bytecode = True
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ASSETS = os.path.join(ROOT, "course-assets-v1")
sys.path.insert(0, os.path.join(ASSETS, "scorer"))
import scorer  # noqa: E402
import fastavro  # noqa: E402
import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

work = sys.argv[1]
assets, export = os.path.join(work, "assets"), os.path.join(work, "export")
os.makedirs(assets)
SEED, LAT, LON = "CI.CLC..HHZ", 35.7, -117.5
iso = lambda ms: datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
base = scorer.ms("2019-07-06T12:00:00Z")
t0 = {c: base + i * 600_000 for i, c in enumerate(("c1", "c2", "c3", "c4", "c5", "c8"))}
t0["c7"] = scorer.ms("2019-07-07T01:00:00Z")  # second dt partition

with open(os.path.join(assets, "stations.csv"), "w", newline="") as f:
    csv.writer(f).writerows([["seed_id", "lat", "lon"], [SEED, LAT, LON]])
# (event, candidate, version, origin before the trigger [ms], available after the trigger [s])
EVENTS = [("e1", "c1", 1, 20_000, 100), ("e2", "c1", 1, 1_000, 200),
          ("e3", "c2", 1, 20_000, 100), ("e3", "c2", 2, 20_000, 300), ("e4", "c2", 1, 1_000, 1000),
          ("e5", "c4", 1, 1_000, 90_000),
          ("e6", "c5", 1, 20_000, 100), ("e7", "c5", 1, 1_000, 200),
          ("e8", "c7", 1, 1_000, 100),
          ("e9", "c8", 1, 20_000, 100), ("e10", "c8", 1, 1_000, 200)]
with open(os.path.join(assets, "catalog_feed.csv"), "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["available_at", "event_id", "version", "origin_time", "lat", "lon", "depth_km", "magnitude", "mag_type", "is_slot_tick"])
    for e, c, v, before, after in sorted(EVENTS, key=lambda x: t0[x[1]] + x[4] * 1000):
        w.writerow([iso(t0[c] + after * 1000), e, v, iso(t0[c] - before), LAT, LON, 8, 2.0, "l", "false"])


def row(run, c, state, event=None, version=None):
    return {"run_id": run, "candidate_id": c, "state": state, "first_trigger_event_ms": t0[c], "stations": [SEED],
            "catalog_event_id": event, "catalog_version": version}


def rows(run):
    return {
        "part-a": [row(run, "c1", "PRELIMINARY"), row(run, "c1", "CONFIRMED"), row(run, "c1", "PENDING_VALIDATION"),
                   row(run, "c1", "MATCHED", "e1", 1), row(run, "c1", "REVISED", "e2", 1),
                   row(run, "c2", "MATCHED", "e3", 1), row(run, "c2", "REVISED", "e3", 2), row(run, "c2", "REVISED", "e4", 1),
                   row(run, "c3", "PRELIMINARY"), row(run, "c3", "DISCARDED"),
                   row(run, "c4", "PENDING_VALIDATION"), row(run, "c4", "UNMATCHED"), row(run, "c4", "MATCHED", "e5", 1),
                   row(run, "c5", "REVISED", "e6", 1), row(run, "c5", "REVISED", "e7", 1),
                   row(run, "c7", "MATCHED", "e8", 1),
                   row(run, "c8", "REVISED", "e9", 1)],
        "part-b": [row(run, "c8", "REVISED", "e10", 1)],
    }


def folder(kind, c_rows):
    dt = datetime.fromtimestamp(c_rows["first_trigger_event_ms"] / 1000, tz=timezone.utc).date().isoformat()
    d = os.path.join(export, "seismic", kind, "candidates_avro", "rule_version=v1", f"dt={dt}")
    os.makedirs(d, exist_ok=True)
    return d


with open(os.path.join(ASSETS, "contract", "avro", "candidates_avro.avsc"), encoding="utf-8") as f:
    schema = fastavro.parse_schema(json.load(f))
for part, records in rows("fx-live").items():
    for d in sorted({folder("live", r) for r in records}):
        with open(os.path.join(d, f"{part}.avro"), "wb") as out:
            fastavro.writer(out, schema, [r for r in records if folder("live", r) == d], codec="deflate")
for part, records in rows("fx-bounded").items():
    for d in sorted({folder("bounded", r) for r in records}):
        pq.write_table(pa.Table.from_pylist([r for r in records if folder("bounded", r) == d]), os.path.join(d, f"{part}.parquet"))

# expected by the rank rule: winner per candidate
WANT = {"c1": ("REVISED", "e2", 1), "c2": ("REVISED", "e3", 2), "c3": ("DISCARDED", None, None), "c4": ("MATCHED", "e5", 1),
        "c5": ("REVISED", "e6", 1), "c7": ("MATCHED", "e8", 1), "c8": ("REVISED", "e9", 1)}
# c2, c5, c8 show an older match than the best event: 3 of 6 agree (c1, c4, c7); their times are 200, 90000 and 100 s
WANT_UC2 = {"candidates": 7, "discarded_share": 1 / 7, "matched_rate": 1.0, "false_candidates_per_day": 0.0,
            "group_matches_agreeing_with_official": 0.5, "time_to_match_s": {"median": 200.0, "p95": 81020.0}}
result, ok = {}, True
for run in ("fx-live", "fx-bounded"):
    got = {k: (r["state"], r["catalog_event_id"], r["catalog_version"]) for k, r in
           scorer.final_candidates(export, run, scorer.ms("2019-07-06T00:00:00Z"), scorer.ms("2019-07-08T00:00:00Z")).items()}
    partitions = sorted({(r["rule_version"], r["dt"]) for r in scorer.load(export, "candidates_avro", run)})
    p = subprocess.run([sys.executable, "-B", os.path.join(ASSETS, "scorer", "scorer.py"), "--export", export, "--assets", assets,
                        "--run-id", run, "--uc", "2", "--start", "2019-07-06T00:00:00Z", "--end", "2019-07-08T00:00:00Z"],
                       capture_output=True, text=True, check=True, env=dict(os.environ, PYTHONDONTWRITEBYTECODE="1"))
    uc2 = json.loads(p.stdout)["uc2"]
    checks = {"winners_follow_rank_rule": got == WANT,
              "partitions_read": partitions == [("v1", "2019-07-06"), ("v1", "2019-07-07")],
              "scorer_output": all(
                  all(abs(uc2[k][q] - x) < 1e-6 for q, x in v.items()) if isinstance(v, dict) else abs(uc2[k] - v) < 1e-9
                  for k, v in WANT_UC2.items())}
    ok &= all(checks.values())
    result[run] = {"checks": checks, "winners": got, "scorer_uc2": uc2}
result["ok"] = ok
print(json.dumps(result, indent=1))
sys.exit(0 if ok else 1)
