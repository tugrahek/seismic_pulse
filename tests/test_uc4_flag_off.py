"""UC1 with the UC4 feature hooks switched off is the UC1 of Phase 2: the same records and the same stored state, byte for byte.

tests/data/uc1_flag_off_golden.json holds SHA-256 hashes of the state text (dump()) and of the output records, taken from the
UC1 core before the hooks existed, at the middle and at the end of each course ordering fixture for L = 1 s and 5 s.

  python -B -m pytest -q -p no:cacheprovider tests/test_uc4_flag_off.py
"""
import hashlib
import json
import os

import pytest

from conftest import ROOT
from seismic import config as cfgmod
from seismic import uc1

ASSETS = os.path.join(ROOT, "course-assets-v1")
GOLDEN = os.path.join(ROOT, "tests", "data", "uc1_flag_off_golden.json")
RULES = cfgmod.load(os.path.join(ROOT, "conf", "rules.v1.json")).raw
SENS = uc1.load_sensitivities(os.path.join(ASSETS, "data", "stations.csv"))
CASES = ("in_order", "reversed", "duplicated", "jittered_5s", "gapped_6s")
LATENESS = (1000, 5000)


def fixture(case):
    with open(os.path.join(ASSETS, "fixtures", f"ordering_{case}.jsonl"), encoding="utf-8") as f:
        records = [json.loads(line) for line in f]
    end = max(r["start_event_ms"] + len(r["samples"]) * 10 for r in records if "samples" in r)
    return records + [{"type": "heartbeat", "event_ms": end + 10_000}]


def digest(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def snapshot() -> dict:
    """{case/L: {mid_state, mid_out, end_state, end_out}} of the UC1 core, fed record by record."""
    result = {}
    for case in CASES:
        records = fixture(case)
        for lateness in LATENESS:
            p = uc1.Uc1Partition(uc1.Params.from_rules(RULES, lateness), SENS)
            out, entry = [], {}
            for i, r in enumerate(records):
                if r.get("type") == "heartbeat":
                    out += p.heartbeat(r["event_ms"])
                else:
                    out += p.chunk(r["seed_id"], r["start_event_ms"], r["samples"], r["sampling_rate"])
                if i == len(records) // 2:
                    entry["mid_state"], entry["mid_out"] = digest(p.dump()), digest(json.dumps(out, sort_keys=True))
            entry["end_state"], entry["end_out"] = digest(p.dump()), digest(json.dumps(out, sort_keys=True))
            result[f"{case}/L={lateness}"] = entry
    return result


def test_flag_off_state_and_records_equal_the_phase_2_core():
    with open(GOLDEN, encoding="utf-8") as f:
        golden = json.load(f)
    assert sorted(golden) == sorted(f"{c}/L={n}" for c in CASES for n in LATENESS)
    assert snapshot() == golden


def test_golden_covers_real_output():
    """The golden hashes are not of empty runs: the in-order fixture really produces a trigger pair."""
    records = fixture("in_order")
    p = uc1.Uc1Partition(uc1.Params.from_rules(RULES, 1000), SENS)
    out = []
    for r in records:
        out += (p.heartbeat(r["event_ms"]) if r.get("type") == "heartbeat"
                else p.chunk(r["seed_id"], r["start_event_ms"], r["samples"], r["sampling_rate"]))
    assert [r["kind"] for r in out if r["record_type"] == uc1.TRIGGER] == ["TRIGGER_ON", "TRIGGER_OFF"]


if __name__ == "__main__":  # python -B tests/test_uc4_flag_off.py > tests/data/uc1_flag_off_golden.json (once, before the hooks)
    import sys
    sys.path.insert(0, os.path.join(ROOT, "src"))
    sys.path.insert(0, os.path.join(ASSETS, "seismohelpers", "python"))
    print(json.dumps(snapshot(), indent=1, sort_keys=True))
