"""Error of the UC4 predictions of one run by catalog magnitude (host, reads an export with the course scorer's own matching).

  p6d_bias.py --export out/export/p6dacc-a --run-id p6-live-dev-a --start 2019-07-06T00:00:00Z --end 2019-07-07T00:00:00Z --out F

A prediction is paired with the catalog event its candidate is matched to at the end of the run (the scorer's `matches`); predictions of
candidates without a match are counted apart. Bins by catalog magnitude; the events of M >= 5 are listed with their predictions."""
import argparse
import json
import os
import sys
from collections import defaultdict

sys.dont_write_bytecode = True
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ASSETS = os.path.join(ROOT, "course-assets-v1")
sys.path.insert(0, os.path.join(ASSETS, "seismohelpers", "python"))
sys.path.insert(0, os.path.join(ASSETS, "scorer"))
import scorer  # noqa: E402

BINS = ((0, 3.0), (3.0, 3.5), (3.5, 4.0), (4.0, 4.5), (4.5, 5.0), (5.0, 99))


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--export", required=True)
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--start", required=True)
    ap.add_argument("--end", required=True)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    t0, t1 = scorer.ms(a.start), scorer.ms(a.end)
    data = os.path.join(ASSETS, "data")
    catalog = scorer.final_catalog(data)
    _, cands, matches = scorer.uc2(a.export, data, a.run_id, t0, t1, catalog, scorer.stations(data))
    preds = [r for r in scorer.load(a.export, "predictions_avro", a.run_id) if r["model_name"] == "eew_magnitude" and t0 <= r["event_ms"] < t1]
    rows, unmatched = [], 0
    for r in preds:
        e = matches.get(r["entity_id"])
        if not e:
            unmatched += 1
            continue
        rows.append((catalog[e]["magnitude"], r["prediction"], r["alerted"], e))
    out = {"run_id": a.run_id, "model_versions": sorted({r["model_version"] for r in preds}), "predictions": len(preds), "matched_to_a_catalog_event": len(rows),
           "unmatched_candidates": unmatched, "by_catalog_magnitude": {}}
    for lo, hi in BINS:
        sel = [r for r in rows if lo <= r[0] < hi]
        if sel:
            err = [p - m for m, p, _, _ in sel]
            out["by_catalog_magnitude"][f"{lo:.1f}-{hi:.1f}" if hi < 99 else f"{lo:.1f}+"] = {
                "n": len(sel), "mae": sum(map(abs, err)) / len(err), "bias": sum(err) / len(err), "alerted": sum(bool(r[2]) for r in sel)}
    err = [p - m for m, p, _, _ in rows]
    out["all_matched"] = {"n": len(rows), "mae": sum(map(abs, err)) / len(err), "bias": sum(err) / len(err)}
    out["events_m5_or_more"] = [{"event_id": e, "magnitude": m, "predictions": [round(p, 2) for m2, p, _, e2 in rows if e2 == e], "alerted": [bool(al) for m2, p, al, e2 in rows if e2 == e]}
                                for e, m in sorted({(r[3], r[0]) for r in rows if r[0] >= 5.0}, key=lambda x: -x[1])]
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        json.dump(out, f, indent=1)
        f.write("\n")
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
