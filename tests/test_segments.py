"""One experiment_runs row per run out of the rows of its jobs (segments.merge)."""
from datetime import datetime

import pytest

from seismic import segments

RUN = "p4-live-dev-a"


def segment(job, start, end, lateness=None, **changed):
    row = {"run_id": RUN, "track": "A-spark", "run_kind": "live", "assets_version": "course-assets-v1",
           "code_commit": "abc1234", "rule_version": "v1", "feature_version": "none", "model_versions": "none",
           "source_offsets": f'{{"end": {{"{job}": {{"0": 10}}}}, "input_rows": 10, "start": "earliest"}}',
           "replay_speed": "max", "replay_offset_ms": 234514719377,
           "reorder_lateness_ms": lateness,
           "start_time": datetime(2026, 12, 11, 20, start), "end_time": datetime(2026, 12, 11, 20, end)}
    return {**row, **changed}


UC1, UC2 = segment("p2.waveform", 10, 16, lateness=1000), segment("p3.triggers", 11, 17)


def test_two_jobs_make_one_row():
    row = segments.merge(RUN, [UC1, UC2])
    assert row["run_id"] == RUN and row["reorder_lateness_ms"] == 1000 and row["replay_offset_ms"] == 234514719377
    assert row["start_time"] == datetime(2026, 12, 11, 20, 10) and row["end_time"] == datetime(2026, 12, 11, 20, 17)
    assert row["source_offsets"] == "[" + ",".join(sorted([UC1["source_offsets"], UC2["source_offsets"]])) + "]"


def test_the_order_of_the_rows_does_not_matter_and_a_second_merge_is_the_same():
    assert segments.merge(RUN, [UC1, UC2]) == segments.merge(RUN, [UC2, UC1]) == segments.merge(RUN, [UC1, UC2])


def test_one_segment_keeps_its_offsets_as_they_are():
    assert segments.merge(RUN, [UC1])["source_offsets"] == UC1["source_offsets"]


@pytest.mark.parametrize("column, value", [("code_commit", "def5678"), ("replay_offset_ms", 1), ("run_kind", "bounded"),
                                           ("rule_version", "v2"), ("reorder_lateness_ms", 5000)])
def test_conflicting_segments_fail(column, value):
    with pytest.raises(segments.ConflictingSegments, match=column):
        segments.merge(RUN, [UC1, {**UC2, column: value}])


def test_empty_and_foreign_rows_fail():
    with pytest.raises(segments.ConflictingSegments):
        segments.merge(RUN, [])
    with pytest.raises(segments.ConflictingSegments, match="other runs"):
        segments.merge(RUN, [UC1, {**UC2, "run_id": "p4-other"}])


def test_a_value_missing_in_some_segments_is_taken_from_the_others():
    row = segments.merge(RUN, [{**UC1, "replay_offset_ms": None, "reorder_lateness_ms": None}, UC2])
    assert row["replay_offset_ms"] == 234514719377 and row["reorder_lateness_ms"] is None
