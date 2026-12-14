"""reconcile.py --uc4: predictions, the UC4 feature rows and the unscored rows of a live and a bounded run (in-memory tables)."""
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src", "replay"))
import reconcile  # noqa: E402


def prediction(run, cid, value, wall=1, alerted=False, features=None):
    return {"run_id": run, "model_name": "eew_magnitude", "model_version": "v1", "entity_id": cid, "event_ms": 5, "prediction": value, "alerted": alerted,
            "features": features or {"mean_log_pd": -5.0, "mean_tauc": 1.0}, "emitted_wall_ms": wall, "ready_wall_ms": wall, "third_chunk_arrival_wall_ms": wall}


def audit(run, cid, consistent=True):
    return {"run_id": run, "candidate_id": cid, "stations": ["A", "B", "C"], "member_trigger_event_ms": [1, 2, 3], "consistent": consistent,
            "features": [("mean_log_pd", -5.0), ("mean_tauc", 1.0)]}


def tables(live, bounded):
    t = {"predictions_avro": live[0] + bounded[0], "uc4_features": live[1] + bounded[1], "uc4_unscored": live[2] + bounded[2]}
    return t


def sides(rows_live, rows_bounded):
    t = tables(rows_live, rows_bounded)
    a, b = reconcile.uc4_sides(t, "L"), reconcile.uc4_sides(t, "B")
    return {k: reconcile.compare(a[k], b[k]) for k in a}


def test_equal_runs_with_different_wall_clock_columns_have_no_difference():
    r = sides(([prediction("L", "c1", 3.1, wall=5)], [audit("L", "c1")], []), ([prediction("B", "c1", 3.1, wall=99)], [audit("B", "c1")], []))
    assert all(reconcile.total(v) == 0 for v in r.values())


def test_a_prediction_feature_alert_or_member_that_differs_is_found():
    base = ([prediction("L", "c1", 3.1)], [audit("L", "c1")], [])
    for other, table in ((([prediction("B", "c1", 3.2)], [audit("B", "c1")], []), "predictions"),
                         (([prediction("B", "c1", 3.1, alerted=True)], [audit("B", "c1")], []), "predictions"),
                         (([prediction("B", "c1", 3.1, features={"mean_log_pd": -5.1, "mean_tauc": 1.0})], [audit("B", "c1")], []), "predictions"),
                         (([prediction("B", "c1", 3.1)], [audit("B", "c1", consistent=False)], []), "uc4_features"),
                         (([prediction("B", "c1", 3.1), prediction("B", "c2", 3.0)], [audit("B", "c1")], []), "predictions")):
        r = sides(base, other)
        assert reconcile.total(r[table]) == 1, table


def test_a_run_without_predictions_cannot_be_compared_and_no_unscored_rows_is_fine():
    with pytest.raises(reconcile.NothingToCompare):
        reconcile.uc4_sides(tables(([], [], []), ([prediction("B", "c1", 3.0)], [], [])), "L")
    r = sides(([prediction("L", "c1", 3.1)], [audit("L", "c1")], []), ([prediction("B", "c1", 3.1)], [audit("B", "c1")], []))
    assert r["uc4_unscored"]["live"] == r["uc4_unscored"]["bounded"] == 0
