"""Synthetic input of the schema-evolution test of Phase 4f (no real predictions): Avro files in the layout of predictions_avro,
once with the contract schema (old files) and once with the same record plus one more field, `calibration`, a union
["string", "null"] whose default is "uncalibrated" (new files). Written below <out>/files/ in the folder layout of the table;
<out>/set_literal.hql sets the new schema as avro.schema.literal of the scratch table. Also prints the expected row counts as JSON.
  python -B scripts/p4_evo.py --out out/p4f_evo
Folder (partition)                                   files
  model_name=evo_synthetic/model_version=1/dt=2019-07-06   old (20 rows)
  model_name=evo_synthetic/model_version=2/dt=2019-07-06   new (10 rows, one with calibration null)
  model_name=evo_synthetic/model_version=1/dt=2019-07-07   old (5 rows) and new (5 rows) in the same folder
"""
import argparse
import copy
import json
import os
import sys

import fastavro

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CONTRACT = os.path.join(ROOT, "course-assets-v1", "contract", "avro", "predictions_avro.avsc")
NEW_FIELD = {"name": "calibration", "type": ["string", "null"], "default": "uncalibrated"}
BASE_MS = 1562382000000   # 2019-07-06T03:00:00Z


def new_schema(old: dict) -> dict:
    new = copy.deepcopy(old)
    new["fields"].append(dict(NEW_FIELD))
    return new


def rows(run_id: str, entity_prefix: str, n: int, offset_ms: int, calibration=...):
    out = []
    for i in range(n):
        row = {"run_id": run_id, "entity_id": f"{entity_prefix}-{i:02d}", "features": {"a": float(i), "b": 0.5},
               "prediction": 0.1 * i, "baseline": None if i % 5 == 0 else 0.05, "alerted": i % 2 == 0, "is_warmup": i < 2,
               "event_ms": BASE_MS + offset_ms + 1000 * i, "third_chunk_arrival_wall_ms": None, "ready_wall_ms": None,
               "emitted_wall_ms": BASE_MS + offset_ms + 1000 * i + 500}
        if calibration is not ...:
            row["calibration"] = calibration(i)
        out.append(row)
    return out


def write(path: str, schema: dict, records: list) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as f:
        fastavro.writer(f, fastavro.parse_schema(schema), records, codec="deflate")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    old = json.load(open(CONTRACT))
    new = new_schema(old)
    base = os.path.join(args.out, "files", "model_name=evo_synthetic")
    p1 = os.path.join(base, "model_version=1", "dt=2019-07-06")
    p2 = os.path.join(base, "model_version=2", "dt=2019-07-06")
    p3 = os.path.join(base, "model_version=1", "dt=2019-07-07")
    write(os.path.join(p1, "old-1.avro"), old, rows("p4f-evo-old", "e1", 20, 0))
    write(os.path.join(p2, "new-1.avro"), new, rows("p4f-evo-new", "e2", 10, 60_000, lambda i: None if i == 0 else f"isotonic-{i}"))
    write(os.path.join(p3, "old-2.avro"), old, rows("p4f-evo-old", "e3", 5, 86_400_000))
    write(os.path.join(p3, "new-2.avro"), new, rows("p4f-evo-new", "e4", 5, 86_460_000, lambda i: f"isotonic-{i}"))
    literal = json.dumps(new, separators=(",", ":"))
    if "'" in literal:
        sys.exit("the schema contains a single quote")
    with open(os.path.join(args.out, "set_literal.hql"), "w", newline="\n") as f:
        f.write(f"ALTER TABLE spike.predictions_evo SET TBLPROPERTIES ('avro.schema.literal'='{literal}');\n")
    print(json.dumps({"rows_total": 40, "rows_old_files": 25, "rows_new_files": 15, "rows_new_with_null_calibration": 1,
                      "partitions": 3, "old_fields": len(old["fields"]), "new_fields": len(new["fields"])}))


if __name__ == "__main__":
    main()
