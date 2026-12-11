"""sql/serving.sql against the course DDL: the Parquet tables must declare exactly what their Avro twins declare."""
import os
import re

import pytest

from seismic import timecols

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TABLE = re.compile(r"CREATE EXTERNAL TABLE (?:IF NOT EXISTS )?([\w.]+) \((.*?)\)\s*(?:PARTITIONED BY \((.*?)\)\s*)?"
                   r"STORED AS (\w+)\s*LOCATION '([^']*)'", re.S)


def read(*parts):
    with open(os.path.join(ROOT, *parts), encoding="utf-8") as f:
        return f.read()


def tables(sql):
    columns = lambda text: [line.strip().rstrip(",") for line in text.strip().splitlines()]
    return {name: {"columns": columns(body), "partitions": partitions, "format": fmt, "location": location}
            for name, body, partitions, fmt, location in TABLE.findall(sql)}


CONTRACT = tables(read("course-assets-v1", "contract", "contract.hql"))
SERVING = tables(read("sql", "serving.sql"))


def test_serving_declares_the_three_bounded_copies():
    assert set(SERVING) == {"triggers_pq", "candidates_pq", "station_health_pq"}


@pytest.mark.parametrize("name", ["triggers", "candidates", "station_health"])
def test_bounded_table_matches_its_contract_table(name):
    ours, theirs = SERVING[f"{name}_pq"], CONTRACT[f"{name}_avro"]
    twins = [f"{column} TIMESTAMP" for column in timecols.twins(f"{name}_avro")]
    assert twins and ours["columns"] == theirs["columns"] + twins and ours["partitions"] == theirs["partitions"]
    assert ours["format"] == "PARQUET"
    assert ours["location"] == theirs["location"].replace("/seismic/live/", "/seismic/bounded/")


def test_runs_view_keeps_the_contract_columns():
    view = read("sql", "serving.sql").split("CREATE VIEW experiment_runs_by_run AS")[1]
    declared = [column.split()[0] for column in CONTRACT["experiment_runs"]["columns"]]
    assert declared[0] == "run_id" and re.findall(r"\bAS (\w+)", view) == declared[1:] + ["segments"]


def test_every_view_is_dropped_before_it_is_created():
    sql = read("sql", "serving.sql")
    views = re.findall(r"CREATE VIEW (\w+) AS", sql)
    assert len(views) == 4 and "IF NOT EXISTS" not in sql.split("CREATE VIEW")[1]
    for view in views:
        assert sql.index(f"DROP VIEW IF EXISTS {view};") < sql.index(f"CREATE VIEW {view} AS")


@pytest.mark.parametrize("name", ["triggers", "candidates", "station_health"])
def test_twins_are_every_point_in_time_of_the_contract_table(name):
    milliseconds = [c.split()[0] for c in CONTRACT[f"{name}_avro"]["columns"] if c.split()[0].endswith("_ms")]
    assert sorted(timecols.POINTS_IN_TIME[f"{name}_avro"]) == sorted(set(milliseconds) - set(timecols.DURATIONS))
    assert all(c.split()[0] not in timecols.twins(f"{name}_avro") for c in CONTRACT[f"{name}_avro"]["columns"])


@pytest.mark.parametrize("view, table", [("triggers_pq_v", "triggers_pq"), ("candidates_pq_v", "candidates_pq"),
                                         ("station_health_pq_v", "station_health_pq")])
def test_view_lists_every_column_of_its_table_and_fills_the_twins(view, table):
    body = read("sql", "serving.sql").split(f"CREATE VIEW {view} AS")[1].split(";")[0]
    selected = re.findall(r"\b(?:\w\.(\w+)|AS (\w+))", body.split("FROM")[0])
    names = [a or b for a, b in selected]
    columns = [c.split()[0] for c in SERVING[table]["columns"]] + [p.split()[0] for p in SERVING[table]["partitions"].split(",")]
    assert sorted(set(names)) == sorted(columns) and "coalesce" in body
