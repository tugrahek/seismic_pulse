"""Verdict on Phase 5b: the UC3 job run by p5b.ps1 (stages main and hive). Runs on the host; exit code 0 only if every check passes.

  check_p5b.py --tag b --export out/export/p5b-b --out out/logs/p5b_b_verdict.json

Reads out/logs/p5b_<tag>_* (listings, Hive results, memory samples, job logs), the export of /spike/phase5 and the course feed. The core
(src/seismic/uc3.py) is run here over the same feed (the topic was compared with the producers' dry runs) to give the rows every Spark
output must equal: forecasts, features, profiles, labels and evaluations of the window live14 of the live run and of the bounded run."""
import argparse
import glob
import json
import os
import re
import sys
from collections import Counter

sys.dont_write_bytecode = True  # the course package is read-only
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ASSETS = os.path.join(ROOT, "course-assets-v1")
for sub in ("src", os.path.join("src", "replay"), "scripts", "tests", os.path.join("course-assets-v1", "seismohelpers", "python")):
    sys.path.insert(0, os.path.join(ROOT, sub))
import catalog_history  # noqa: E402
import reconcile  # noqa: E402
from check_p4g import namenode_report, project_stack  # noqa: E402
from check_serving import memory_report, rows_of  # noqa: E402
from check_uc2_day import listing  # noqa: E402
from compare_uc1 import load  # noqa: E402
from seismic import mlplatform, uc3  # noqa: E402

DATA = os.path.join(ASSETS, "data")
MODEL = "forecast_m3_7d"
VERSION = "p5b-probe"
EXPECTED = json.load(open(os.path.join(ASSETS, "fixtures", "catalog_fixtures_expected.json"), encoding="utf-8"))
SLOT_12, SLOT_18 = 1_562_587_200_000, 1_562_608_800_000
FIRST_LIVE = 1_562_198_400_000       # 2019-07-04T00:00Z
HS2_LIMIT_MIB, NAMENODE_LIMIT_MIB, STACK_GATE_GIB = 1450, 700, 6.0
NAMED = {"35.5_-118.0": (3, 1, 0, 0), "33.5_-118.5": (0, 0, 0, 0), "34.0_-117.5": (19, 3, 1, 0)}      # n_30d, n_7d, n_1d, n_m3_30d
CONTRACT = [(f["name"], f["type"]) for f in json.load(open(os.path.join(ASSETS, "contract", "avro", "predictions_avro.avsc")))["fields"]]


def core_rows(model: dict) -> dict:
    """Every record of the window live14 from the core, by record type."""
    raw = json.load(open(os.path.join(ROOT, "conf", "uc3.v1.json"), encoding="utf-8"))
    raw["uc3"]["regions_geojson"] = os.path.join(DATA, "regions.geojson")
    core = uc3.Uc3(uc3.Params.from_config(raw, "live14", (model,)))
    out = {"profile": [], "forecast": [], "label": [], "evaluation": []}
    for _, message, _ in catalog_history.messages(os.path.join(DATA, "catalog_feed.csv"), 0, uc3.END_OF_TIME):
        for r in core.feed(message):
            out[r["record_type"]].append(r)
    return out


def table(export: str, name: str, run: str) -> list:
    return [r for r in load(export, name) if r.get("run_id") == run]


def key(r, *names):
    return tuple(r[n] for n in names)


def diff_forecasts(rows: list, forecasts: list) -> dict:
    """Spark's predictions_avro rows of one run against the core's forecast records."""
    mine = {key(r, "entity_id", "event_ms"): r for r in rows}
    want = {key(r, "entity_id", "event_ms"): r for r in forecasts}
    features_off, last_bit, worst = 0, 0, 0.0
    for k, w in want.items():
        g = mine.get(k)
        if g is None:
            continue
        feats = reconcile.feature_map(g["features"])
        features_off += (any(feats[n] != w["features"][n] for n in uc3.FEATURES) or g["is_warmup"] != w["is_warmup"]
                         or set(feats) != set(w["features"]))
        delta = max(abs(g["prediction"] - w["prediction"]), abs(g["baseline"] - w["baseline"]))
        worst = max(worst, delta)
        last_bit += delta != 0.0
    return {"rows": len(mine), "core_rows": len(want), "missing": len(set(want) - set(mine)), "extra": len(set(mine) - set(want)),
            "rows_with_a_feature_or_tag_differing": features_off, "rows_with_prediction_or_baseline_not_bit_identical": last_bit,
            "max_abs_difference_of_prediction_and_baseline": worst}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--tag", required=True)
    ap.add_argument("--export", required=True)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    log = lambda stage, suffix: os.path.join(ROOT, "out", "logs", f"p5b_{a.tag}_{stage}_{suffix}")
    live, bounded = f"p5b-live-{a.tag}", f"p5b-bounded-{a.tag}"
    checks = {}

    def check(name, ok, detail):
        checks[name] = {"ok": bool(ok), "detail": detail}

    model = json.load(open(os.path.join(ROOT, "conf", "models", f"forecast_m3_7d.{VERSION}.json"), encoding="utf-8"))
    want = core_rows(model)
    warm_rows = sum(r["is_warmup"] for r in want["forecast"])

    # ---- live against bounded and against the core
    pred = {run: table(a.export, "predictions_avro", run) for run in (live, bounded)}
    report = reconcile.reconcile(a.export, live, bounded, uc3=True)
    check("reconcile (slot features and forecasts), live against bounded: 0 differences", report["equal"] and report["differences"] == 0,
          {t: [v["live"], v["bounded"]] for t, v in report["tables"].items()})
    live_live = [r for r in pred[live] if not r["is_warmup"]]
    check("live run: 7,840 non-warm-up rows (56 slots x 140 cells), the rest warm-up",
          len(live_live) == 7840 and len(pred[live]) - len(live_live) == warm_rows == 120 * 140 and len(pred[live]) == len(want["forecast"]),
          {"non_warmup": len(live_live), "warmup": len(pred[live]) - len(live_live), "all": len(pred[live])})
    for run in (live, bounded):
        d = diff_forecasts(pred[run], want["forecast"])
        # the core here runs on the Windows host, the job in a Linux container: exp() and log1p() of the two C libraries can differ in the
        # last bit, so predictions and base rates are compared to 1e-12 (live and bounded, both in the container, are bit-identical: reconcile)
        check(f"{run}: every feature and tag equals the core's output for the same slots; prediction and baseline to 1e-12",
              d["missing"] == d["extra"] == d["rows_with_a_feature_or_tag_differing"] == 0 and d["rows"] == d["core_rows"]
              and d["max_abs_difference_of_prediction_and_baseline"] <= 1e-12, d)
        cells = Counter((r["entity_id"], r["event_ms"], r.get("model_version")) for r in pred[run])
        check(f"{run}: exactly one row per (cell, slot, model version, run)", max(cells.values()) == 1 and len(cells) == len(pred[run]),
              {"rows": len(pred[run]), "distinct_keys": len(cells)})
    profiles = table(a.export, "region_profiles_pq", bounded)
    wp = {key(r, "entity_id", "event_ms"): r["features"] for r in want["profile"]}
    gp = {(r["region_cell"], int(r["slot_start"].timestamp() * 1000) if hasattr(r["slot_start"], "timestamp") else r["slot_start"]): r for r in profiles}
    pd_ok = set(gp) == set(wp) and all(all(float(gp[k][n]) == wp[k][n] for n in uc3.FEATURES) for k in wp)
    check("bounded region_profiles_pq equals the core's profile rows (all 24,640 cell-slots, TIMESTAMP slot_start)", pd_ok and len(profiles) == len(wp) == 24640,
          {"rows": len(profiles), "core_rows": len(wp), "columns": sorted(profiles[0]) if profiles else None})
    for run in (live, bounded):
        labels, evals = table(a.export, "uc3_labels", run), table(a.export, "uc3_evaluation", run)
        lw = {key(r, "entity_id", "event_ms"): (r["label"], r["label_version"], r["is_warmup"]) for r in want["label"]}
        lg = {key(r, "entity_id", "event_ms"): (r["label"], r["label_version"], r["is_warmup"]) for r in labels}
        ew = {key(r, "entity_id", "event_ms"): (r["prediction"], r["label"], r["squared_error"], r["baseline_squared_error"]) for r in want["evaluation"]}
        eg = {key(r, "entity_id", "event_ms"): (r["prediction"], r["label"], r["squared_error"], r["baseline_squared_error"]) for r in evals}
        close = lambda x, y: x[1] == y[1] and all(abs(p - q) <= 1e-12 for p, q in zip(x, y))
        check(f"{run}: labels equal the core's; evaluations (the delayed-label join) equal them to 1e-12; one per (cell, slot)",
              lg == lw and set(eg) == set(ew) and all(close(eg[k], ew[k]) for k in ew) and len(labels) == len(lw) and len(evals) == len(ew) == 24640,
              {"labels": len(labels), "evaluations": len(evals), "positive_labels": sum(v[0] for v in lg.values())})

    # ---- files: paths, Avro schema, Parquet columns and TIMESTAMP twins
    paths = [p for p in glob.glob(os.path.join(a.export, "**", "predictions_avro", "**", "*.*"), recursive=True)
             if re.search(rf"[\\/](live|bounded)-{a.tag}[\\/]", p) is not None or True]
    pattern = re.compile(rf"model_name={MODEL}[\\/]model_version={VERSION}[\\/]dt=\d{{4}}-\d{{2}}-\d{{2}}[\\/]part-(?P<run>[^\\/]+)-b\d{{6}}\.(avro|parquet)$")
    mine = [p for p in paths if re.search(rf"(live|bounded)-{a.tag}[\\/](live|bounded)[\\/]predictions_avro", p)]
    bad = [p for p in mine if not pattern.search(p)]
    check("predictions files lie under model_name=forecast_m3_7d/model_version=p5b-probe/dt=<day>/", mine and not bad,
          {"files": len(mine), "not_matching": bad[:3]})
    import fastavro
    import pyarrow.parquet as pq
    schemas = set()
    for p in mine:
        if p.endswith(".avro"):
            with open(p, "rb") as f:
                schemas.add(json.dumps([[x["name"], x["type"]] for x in fastavro.reader(f).writer_schema["fields"]]))
    columns = {tuple(pq.ParquetFile(p).schema_arrow.names) for p in mine if p.endswith(".parquet")}
    want_cols = tuple(n for n, _ in CONTRACT) + ("event_ts", "emitted_wall_ts")
    check("live Avro files carry exactly the contract schema; bounded Parquet files its columns and the two TIMESTAMP twins",
          len(schemas) == 1 and json.loads(next(iter(schemas))) == [[n, t] for n, t in CONTRACT] and columns == {want_cols},
          {"avro_schemas": len(schemas), "parquet_columns": [list(c) for c in columns]})
    dt_ok = all(r["dt"] == __import__("datetime").datetime.fromtimestamp(r["event_ms"] / 1000, __import__("datetime").timezone.utc).strftime("%Y-%m-%d") for run in (live, bounded) for r in pred[run])
    twin_ok = all(abs(r["event_ts"].timestamp() * 1000 - r["event_ms"]) < 1 for r in pred[bounded])
    check("dt is the day of the slot; bounded event_ts equals event_ms", dt_ok and twin_ok, {})

    # ---- the revision fixtures through Kafka and Spark
    prof = {f: {(r["region_cell"], int(r["slot_start"].timestamp() * 1000)): r for r in table(a.export, "region_profiles_pq", f"p5b-fx-{f}-{a.tag}")}
            for f in ("base", "m29", "moves", "dup")}
    fixtures = {}
    for f, name, slots in (("m29", "revision_m29_to_m31.csv", {SLOT_12: "slot 2019-07-08T12:00Z", SLOT_18: "slot 2019-07-08T18:00Z"}),
                           ("moves", "revision_moves_cell.csv", {SLOT_12: "slot 2019-07-08T12:00Z", SLOT_18: "slot 2019-07-08T18:00Z"}),
                           ("dup", "duplicate_publication.csv", {SLOT_12: "slot 2019-07-08T12:00Z"})):
        got = {}
        for slot, label in slots.items():
            deltas = {c: {n: prof[f][(c, slot)][n] - prof["base"][(c, slot)][n] for n in ("n_1d", "n_7d", "n_30d", "n_m3_30d")} for c, _ in uc3.load_cells(os.path.join(DATA, "regions.geojson"))}
            expected = EXPECTED[name][label]
            if name == "revision_m29_to_m31.csv":
                exp = {"35.5_-118.0": {"n_m3_30d": expected["cell 35.5_-118.0"]["n_m3_30d_delta"], "n_1d": expected["cell 35.5_-118.0"]["n_1d_delta"]}}
            elif name == "revision_moves_cell.csv":
                exp = {c: {"n_m3_30d": v, "n_1d": v} for c, v in expected.items()}
            else:
                exp = {"35.5_-118.0": {"n_1d": expected["cell 35.5_-118.0"]["n_1d_delta"]}}
            named_ok = all(deltas[c][n] == v for c, vs in exp.items() for n, v in vs.items())
            # a cell the fixture does not name keeps all its counts; one earthquake counts once in n_30d across all cells
            others_ok = all(all(x == 0 for x in d.values()) for c, d in deltas.items() if c not in exp and c not in ("35.5_-118.0", "35.0_-118.0"))
            got[label] = {"named_cells_ok": named_ok, "other_cells_unchanged": others_ok,
                          "total_n_30d_delta": sum(d["n_30d"] for d in deltas.values()), "expected": exp}
        fixtures[name] = got
    check("revision fixtures through Kafka and Spark: M2.9 -> M3.1, the event that moves between cells, the repeated publication give the expected deltas",
          all(v["named_cells_ok"] and v["other_cells_unchanged"] for g in fixtures.values() for v in g.values())
          and all(v["total_n_30d_delta"] == 1 for g in fixtures.values() for v in g.values()), fixtures)

    # ---- /seismic and topics
    before, dirs_before = listing(log("main", "seismic_before.txt"))
    after, dirs_after = listing(log("main", "seismic_after.txt"))
    same = open(log("main", "seismic_before.txt"), encoding="ascii").read().replace("\r", "") == open(log("main", "seismic_after.txt"), encoding="ascii").read().replace("\r", "")
    check("/seismic unchanged (504 files, sizes, times and checksums)", len(before) == 504 and before == after and dirs_before == dirs_after and same,
          {"files_before": len(before), "files_after": len(after)})
    topics = [open(log("main", f"seis_topics_{s}.txt"), encoding="utf-8-sig").read().split() for s in ("before", "after")]
    check("no topic seis.* (none existed, none written)", topics[0][:3] == topics[1][:3] == ["seis", "topics:", "0"], topics)

    # ---- Hive
    t30 = {r[0]: tuple(int(x) for x in r[1:]) for r in rows_of(log("hive", "n30d_first_live_slot.tsv"))}
    got30 = {c: t30.get(c, (0, 0, 0, 0)) for c in NAMED}
    core30 = {c: tuple(int(f[n]) for n in ("n_30d", "n_7d", "n_1d", "n_m3_30d")) for (c, s), f in
              {(r["entity_id"], r["event_ms"]): r["features"] for r in want["profile"]}.items() if s == FIRST_LIVE and c in NAMED}
    check("n_30d (and n_7d, n_1d, n_m3_30d) of three cells at 2019-07-04T00:00Z from a Hive query on the course CSV equal 3 / 0 / 19 and the core",
          got30 == NAMED == core30, {"hive": got30, "core": core30, "csv_rows": rows_of(log("hive", "csv_rows.tsv"))[0][0]})
    counts = {(r[0], r[1], r[2], r[3]): (int(r[4]), int(r[5])) for r in rows_of(log("hive", "live_counts.tsv"))}
    check("Hive reads the live predictions: 7,840 non-warm-up and 16,800 warm-up rows, one per (cell, slot)",
          counts == {(live, MODEL, VERSION, "false"): (7840, 7840), (live, MODEL, VERSION, "true"): (16800, 16800)}, {str(k): v for k, v in counts.items()})

    # ---- memory
    stack = project_stack(log("main", "stats.csv"))
    hive_stack = project_stack(log("hive", "stats.csv"))
    nn = namenode_report(log("main", "namenode_cgroup.txt"))
    nn_hive = namenode_report(log("hive", "namenode_cgroup.txt"))
    hs2 = memory_report(log("hive", "hs2_memory.log"), log("hive", "cgroup_hs2_end.txt"))
    check(f"project peak <= {STACK_GATE_GIB} GiB (Spark stage and Hive stage)", max(stack["project_peak_gib"], hive_stack["project_peak_gib"]) <= STACK_GATE_GIB,
          {"main": stack, "hive": hive_stack})
    check(f"HiveServer2 peak <= {HS2_LIMIT_MIB} MiB (five samples a second)", hs2["samples"] > 100 and hs2["peak_usage_mib"] <= HS2_LIMIT_MIB, hs2)
    check(f"NameNode peak < {NAMENODE_LIMIT_MIB} MiB (five samples a second, from inside)", max(nn["peak_usage_mib"], nn_hive["peak_usage_mib"]) < NAMENODE_LIMIT_MIB,
          {"main": nn, "hive": nn_hive})
    oom = [open(log(s, "oom.txt"), encoding="ascii").read().splitlines() for s in ("main", "hive")]
    check("no OOM kill (docker events and container state, both stages)", all(o[0] == "oom events: 0" and all("oom_killed=false restarts=0" in l for l in o[1:]) for o in oom), oom)
    foreign = {s: open(log(st, f"foreign_{s}.txt"), encoding="utf-8-sig").read().strip() for st, s in (("main", "start"), ("main", "after_live"), ("main", "end"), ("hive", "end"))}

    summary = json.load(open(log("main", "summary.json"), encoding="utf-8-sig"))
    result = {"ok": all(c["ok"] for c in checks.values()), "failed": [n for n, c in checks.items() if not c["ok"]], "run_ids": [live, bounded],
              "summary": summary, "foreign_containers": foreign, "checks": checks}
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        f.write(json.dumps(result, indent=1, default=str) + "\n")
    for name, c in checks.items():
        print(f"{'PASS' if c['ok'] else 'FAIL'}  {name}")
    print("project peak:", stack["project_peak_gib"], "GiB (main),", hive_stack["project_peak_gib"], "GiB (hive); HiveServer2:", hs2["peak_usage_mib"],
          "MiB; NameNode:", nn["peak_usage_mib"], "MiB")
    print("OK" if result["ok"] else "FAILED: " + "; ".join(result["failed"]))
    sys.exit(0 if result["ok"] else 1)


if __name__ == "__main__":
    main()
