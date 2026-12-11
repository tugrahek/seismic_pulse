"""sql/serving.sql against the course DDL: the Parquet tables must declare exactly what their Avro twins declare."""
import os
import re

import pytest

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
    assert ours["columns"] == theirs["columns"] and ours["partitions"] == theirs["partitions"]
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
