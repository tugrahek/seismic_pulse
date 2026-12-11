"""Phase 4f: the synthetic files of the schema-evolution test. Old files carry the contract schema, new ones one more field;
reading old files with the new schema as reader schema fills the default (what Hive's AvroSerDe does with avro.schema.literal)."""
import json
import os
import sys

import fastavro

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "scripts"))
import p4_evo  # noqa: E402


def read(path, reader=None):
    with open(path, "rb") as f:
        return list(fastavro.reader(f, reader_schema=reader))


def test_files_and_default(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["p4_evo.py", "--out", str(tmp_path)])
    p4_evo.main()
    summary = json.loads(capsys.readouterr().out)
    base = tmp_path / "files" / "model_name=evo_synthetic"
    old = base / "model_version=1" / "dt=2019-07-06" / "old-1.avro"
    new = base / "model_version=2" / "dt=2019-07-06" / "new-1.avro"
    mixed = sorted(os.listdir(base / "model_version=1" / "dt=2019-07-07"))
    assert mixed == ["new-2.avro", "old-2.avro"]
    old_rows, new_rows = read(old), read(new)
    assert len(old_rows) == 20 and len(new_rows) == 10
    assert "calibration" not in old_rows[0] and new_rows[0]["calibration"] is None and new_rows[1]["calibration"] == "isotonic-1"
    reader = p4_evo.new_schema(json.load(open(p4_evo.CONTRACT)))
    assert {r["calibration"] for r in read(old, reader)} == {"uncalibrated"}
    assert summary["rows_total"] == 40 and summary["new_fields"] == summary["old_fields"] + 1
    literal = (tmp_path / "set_literal.hql").read_text()
    assert literal.startswith("ALTER TABLE spike.predictions_evo SET TBLPROPERTIES ('avro.schema.literal'='{") and literal.endswith("');\n")
    assert '"default":"uncalibrated"' in literal and "\n" not in literal.rstrip("\n")
