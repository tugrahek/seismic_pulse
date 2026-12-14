"""The UC2 core and the UC4 join together, fed the way the Spark operator feeds them (uc4.step, one message of one ordered log at a
time): a log with the shape UC1 publishes (triggers, then the features a few seconds later, progress records after them) gives
the same candidates as UC2 alone and the same rows as the join fed in bulk, with the frontier moving through the whole day.

  python -B -m pytest -q -p no:cacheprovider tests/test_uc4_step.py
"""
import os
import random
import sys

import pytest

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "src", "replay"))
import check_uc4_oracle as oracle  # noqa: E402
from seismic import uc2, uc4  # noqa: E402

EXPORT = os.path.join(ROOT, "out", "export", "p4g-a")
FEATURES = os.path.join(ROOT, "out", "p6a", "dev_day_features.jsonl")
MODEL = {"model_name": "eew_magnitude", "model_version": "t", "type": "linear", "feature_version": "f1",
         "features": list(uc4.FEATURE_NAMES), "coefficients": [0.9, 0.3, -0.2], "intercept": 7.0}
needs_day = pytest.mark.skipif(not (os.path.isdir(EXPORT) and os.path.exists(FEATURES)),
                               reason="needs out/export/p4g-a and out/p6a/dev_day_features.jsonl (local, rebuildable)")


def published_log(triggers, features, rng, lateness=1000):
    """What UC1 would have published: a trigger when it is released, its features once the 3 s window is released (longer or
    shorter than that by a random amount), and every 10 s of event time one progress record that follows both."""
    events = [(r["trigger_event_ms"] + 1000 + rng.randrange(0, 1500), 0, oracle.trigger_message(r)) for r in triggers]
    events += [(r["trigger_event_ms"] + 3000 + 1000 + rng.randrange(0, 2500), 1, oracle.feature_message(r)) for r in features]
    events.sort(key=lambda e: e[:2])
    log, next_clock = [], 10_000 * (events[0][0] // 10_000)
    for t, _, m in events:
        while next_clock <= t:
            log.append({"type": "progress", "partition": 0, "clock_ms": next_clock, "lateness_ms": lateness})
            next_clock += 10_000
        log.append(m)
    log.append({"type": "progress", "partition": 0, "clock_ms": next_clock, "lateness_ms": lateness})
    return log


@needs_day
@pytest.mark.parametrize("seed", (1, 2))
def test_step_over_the_dev_day_equals_the_join_in_bulk(seed):
    triggers = [r for r in oracle.load(EXPORT, "triggers_avro") if r["run_id"] == "p4-live-dev-a" and r["kind"] == "TRIGGER_ON"]
    features = oracle.read_jsonl(FEATURES)
    log = published_log(triggers, features, random.Random(seed))
    core2 = uc2.Uc2(uc2.Params.from_rules(oracle.RULES), oracle.STATIONS, 1)
    core4 = uc4.Uc4(oracle.uc4_params(), oracle.STATIONS, MODEL)
    out = []
    for i, m in enumerate(log + [{"type": "end_of_input"}]):
        if i % 2000 == 1999:  # the state is stored and loaded between micro-batches
            core2 = uc2.Uc2.load(core2.dump(), core2.params, oracle.STATIONS, 1)
            core4 = uc4.Uc4.load(core4.dump(), oracle.uc4_params(), oracle.STATIONS, MODEL)
        out += uc4.step(core2, core4, m, wall_ms=i)
    candidates = [r for r in out if r["record_type"] == uc2.CANDIDATE and r["state"] == uc2.PRELIMINARY]
    assert len(candidates) == 986 and not [r for r in out if r["record_type"] == uc2.LATE_TRIGGER]
    rows = [r for r in out if r["record_type"] in (uc4.PREDICTION, uc4.UNSCORED)]
    assert sorted(r.get("entity_id", r.get("candidate_id")) for r in rows) == sorted(c["candidate_id"] for c in candidates)
    assert all(r["record_type"] == uc4.PREDICTION for r in rows) and not core4.waiting
    prelim, _ = oracle.association(triggers)
    bulk = oracle.run_join([oracle.trigger_message(r) for r in triggers] + [oracle.feature_message(r) for r in features] + prelim, MODEL)

    def content(records):
        keep = []
        for r in records:
            if r["record_type"] in (uc4.PREDICTION, uc4.TRAINING_ROW, uc4.UNSCORED):
                keep.append({k: v for k, v in r.items() if k != "emitted_wall_ms"})
        return oracle.canonical(keep)

    assert content(out) == content(bulk)
    assert len(core4.dump()) < 5000  # the frontier moved all day: nothing is left in the state
