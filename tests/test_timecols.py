"""The TIMESTAMP twins of the bounded Parquet tables: which columns get one, and that Avro is left alone."""
import pytest

from seismic import timecols


@pytest.mark.parametrize("column, twin", [("trigger_event_ms", "trigger_event_ts"), ("emitted_wall_ms", "emitted_wall_ts"),
                                          ("clock_ms", "clock_ts"), ("minute_event_ms", "minute_event_ts")])
def test_twin_replaces_the_ms_suffix(column, twin):
    assert timecols.twin(column) == twin


@pytest.mark.parametrize("column", ["chunks", "trigger_event_ts", "ms", "emitted_wall_msx"])
def test_only_millisecond_columns_have_a_twin(column):
    with pytest.raises(ValueError):
        timecols.twin(column)


def test_durations_get_no_twin_and_every_table_has_distinct_twins():
    every = [c for columns in timecols.POINTS_IN_TIME.values() for c in columns]
    assert not set(every) & set(timecols.DURATIONS)
    for table, columns in timecols.POINTS_IN_TIME.items():
        assert len(set(timecols.twins(table))) == len(columns) and not set(timecols.twins(table)) & set(columns)
    assert timecols.twins("side/candidate_transitions_avro") == ()


class Frame:
    """Stands in for a DataFrame: Avro output must be returned as it is, without touching Spark."""
    def withColumn(self, *args):
        raise AssertionError("an Avro table must not get a TIMESTAMP column")


def test_avro_tables_are_not_changed():
    frame = Frame()
    for table in timecols.POINTS_IN_TIME:
        assert timecols.add_twins(table, frame, "avro") is frame
