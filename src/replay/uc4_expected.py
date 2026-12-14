"""The rows a UC4 run over the Dev hour must hold, from the offline feature table of uc4_offline_features.py: the UC2 core and the
UC4 join (uc4.step) fed the triggers and feature records of the hour in bulk, then end_of_input. Runs in the Linux replay image, so
that the logarithms and sums are those of the Spark job's Python.

  python /work/src/replay/uc4_expected.py --triggers /out/p6a/hour/dev_day_triggers.jsonl --features /out/p6a/hour/dev_day_features.jsonl \
      --model /work/conf/models/eew_magnitude.p6b-placeholder.json --out /out/p6b/expected_hour.jsonl

One JSON line per record: the candidate rows (record_type candidate), the predictions, the training rows and the unscored candidates;
wall clock fields are left out."""
import argparse
import json
import sys

sys.path.insert(0, "/work/src")
sys.path.insert(0, "/assets/seismohelpers/python")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--triggers", required=True)
    ap.add_argument("--features", required=True)
    ap.add_argument("--model", required=True)
    ap.add_argument("--rules", default="/work/conf/rules.v1.json")
    ap.add_argument("--uc4-config", default="/work/conf/uc4.v1.json")
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    from seismic import config as cfgmod
    from seismic import uc2, uc4, uc4_groups
    rules = cfgmod.load(a.rules).raw
    params4 = uc4.Params.from_config(cfgmod.load(a.uc4_config).raw, int(rules["uc2"]["window_ms"]))
    stations = uc2.load_stations("/assets/data/stations.csv")
    with open(a.model, encoding="utf-8") as f:
        model = json.load(f)
    with open(a.triggers, encoding="utf-8") as f:
        triggers = [json.loads(line) for line in f]
    with open(a.features, encoding="utf-8") as f:
        features = [json.loads(line) for line in f]
    log = [{"type": "trigger", "seed_id": r["seed_id"], "kind": r["kind"], "trigger_event_ms": r["trigger_event_ms"]}
           for r in sorted((r for r in triggers if r["record_type"] == "trigger"), key=lambda r: (r["trigger_event_ms"], r["seed_id"], r["kind"]))]
    log += [{"type": "trigger_features", **{k: r[k] for k in ("seed_id", "trigger_event_ms", "status", "pd", "tauc",
                                                              "third_chunk_arrival_wall_ms", "ready_wall_ms")}} for r in features]
    log.append({"type": "end_of_input"})
    core2, core4 = uc4_groups.GroupTracingUc2(uc2.Params.from_rules(rules), stations, 1), uc4.Uc4(params4, stations, model)
    out = []
    for m in log:
        out += uc4.step(core2, core4, m, None)
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        for r in out:
            if r["record_type"] in (uc2.CANDIDATE, uc4.PREDICTION, uc4.TRAINING_ROW, uc4.UNSCORED):
                f.write(json.dumps({k: v for k, v in r.items() if k not in ("emitted_wall_ms",)}, sort_keys=True) + "\n")
    print(json.dumps({"records": len(out), "candidates": sum(r["record_type"] == uc2.CANDIDATE and r["state"] == uc2.PRELIMINARY for r in out),
                      "predictions": sum(r["record_type"] == uc4.PREDICTION for r in out),
                      "unscored": sum(r["record_type"] == uc4.UNSCORED for r in out)}))


if __name__ == "__main__":
    main()
