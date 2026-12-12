"""Phase 5c acceptance: the trained model loads in the 5b live job and produces forecasts.

  python -B scripts/p5c_check_live.py --tag c1 --export out/export/p5c-live-c1/live --model forecast_m3_7d.v1 --out docs/results/p5c-live-check-p5c-live-c1.json

Reads the Avro files the live job (run p5c-live-<tag>, the unchanged 5b job with --model conf/models/<model>.json) wrote to /spike, and checks, for
the first live slot (2019-07-04T00:00Z, 140 cells) and for every row of the run:
  - model_name / model_version in the folder path and in the rows are those of the model file
  - prediction = mlplatform.score(model file, the row's own features) to 1e-12, and the features equal the core's features of that slot
  - the rows of the slot: 140, one per cell, not warm-up; 0 < prediction < 1
Exit code 0 only if everything holds."""
import argparse
import json
import os
import sys

sys.dont_write_bytecode = True
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "scripts"))
import check_uc3_core as core_check  # noqa: E402
from seismic import mlplatform, uc3  # noqa: E402

FIRST_LIVE = core_check.FIRST_LIVE


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--tag", required=True)
    ap.add_argument("--export", required=True)
    ap.add_argument("--model", required=True, help="model file name without .json, in conf/models")
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    run = f"p5c-live-{a.tag}"
    model = mlplatform.validate(json.load(open(os.path.join(ROOT, "conf", "models", f"{a.model}.json"), encoding="utf-8")))
    rows = core_check.scorer.load(a.export, "predictions_avro", run)
    raw = json.load(open(os.path.join(ROOT, "conf", "uc3.v1.json"), encoding="utf-8"))
    raw["uc3"]["regions_geojson"] = os.path.join(core_check.DATA, "regions.geojson")
    params = uc3.Params.from_config(raw, "live14", (model,))
    core = uc3.Uc3(params)
    want = {}
    for _, m, _ in core_check.catalog_history.messages(os.path.join(core_check.DATA, "catalog_feed.csv"), 0, uc3.END_OF_TIME):
        for r in core.feed(m):
            if r["record_type"] == "forecast" and r["event_ms"] >= FIRST_LIVE - 6 * 3_600_000:
                want[(r["entity_id"], r["event_ms"])] = r
    checks = {}

    def check(name, ok, detail):
        checks[name] = {"ok": bool(ok), "detail": detail}
        print(("PASS " if ok else "FAIL ") + name, flush=True)

    check("the run wrote forecasts of this model only (folder names and rows)",
          rows and all(r["model_name"] == model["model_name"] and r["model_version"] == model["model_version"] for r in rows),
          {"rows": len(rows), "model_name": model["model_name"], "model_version": model["model_version"]})
    worst = max(abs(r["prediction"] - mlplatform.score(model, r["features"])) for r in rows)
    check("every prediction equals mlplatform.score(model file, the row's features) to 1e-12", worst <= 1e-12, {"rows": len(rows), "max_abs_difference": worst})
    slot = [r for r in rows if r["event_ms"] == FIRST_LIVE]
    delta = 0.0
    for r in slot:
        w = want[(r["entity_id"], FIRST_LIVE)]
        delta = max(delta, abs(r["prediction"] - w["prediction"]), abs(r["baseline"] - w["baseline"]),
                    *[abs(r["features"][n] - w["features"][n]) for n in uc3.FEATURES])
    check("first live slot 2019-07-04T00:00Z: 140 cells, one row each, not warm-up, 0 < prediction < 1, and equal to the core's forecasts (<= 1e-12)",
          len(slot) == len({r["entity_id"] for r in slot}) == 140 and not any(r["is_warmup"] for r in slot)
          and all(0.0 < r["prediction"] < 1.0 for r in slot) and delta <= 1e-12,
          {"rows": len(slot), "max_abs_difference_to_core": delta,
           "ridgecrest_35.5_-118.0": next((r["prediction"], r["baseline"], r["features"]["n_30d"]) for r in slot if r["entity_id"] == "35.5_-118.0")})
    non_warm = [r for r in rows if not r["is_warmup"]]
    check("non-warm-up rows: 56 slots x 140 cells", len(non_warm) == 56 * 140, {"non_warmup_rows": len(non_warm), "all_rows": len(rows)})
    ok = all(c["ok"] for c in checks.values())
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        f.write(json.dumps({"ok": ok, "run_id": run, "model": f"{model['model_name']}/{model['model_version']}", "checks": checks}, indent=1) + "\n")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
