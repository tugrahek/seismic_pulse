"""The replay check of the table writer (TableWriter._check_same): a batch that is processed again must find the files it wrote before
holding the same rows. Spark cannot run EXCEPT on a MAP column, so a top-level map (predictions_avro.features) is compared as its
entries sorted by key. These tests need Spark: pytest skips them where pyspark is missing (the Windows host); they run in the engine
image with their own runner, no pytest needed there:

  docker run --rm --network none --memory 1g -e PYTHONPATH=/work/src:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip \
      -v <repo>/src:/work/src:ro -v <repo>/tests:/t:ro seismic-spark:4.0.2 /opt/spark/bin/spark-submit --master local[1] /t/test_sinks_map_check.py
"""
import os
import shutil
import sys
import tempfile
import traceback

try:
    import pytest
    pyspark = pytest.importorskip("pyspark")
except ImportError:  # the engine image has no pytest
    pytest = None

if "pyspark" not in sys.modules:
    import pyspark  # noqa: F401  (a plain import error here is the right failure outside pytest)

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

try:
    from seismic import sinks
except ImportError:  # run from the repository without the path set up (conftest does it under pytest)
    sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src"))
    from seismic import sinks

_SPARK = None
WORK = None


def spark():
    global _SPARK
    if _SPARK is None:
        _SPARK = (SparkSession.builder.master("local[1]").appName("sinks-map-check").config("spark.ui.enabled", "false")
                  .config("spark.sql.shuffle.partitions", "2").config("spark.local.dir", tempfile.gettempdir())
                  .config("spark.sql.avro.compression.codec", "deflate").getOrCreate())
        _SPARK.sparkContext.setLogLevel("ERROR")
    return _SPARK


def writer():
    return sinks.TableWriter(spark(), "/tmp/sinks-map-check/out", "/tmp/sinks-map-check/staging", "r1")


def frame(rows, with_map=True):
    """rows: (id, map as ordered key/value pairs, prediction, emitted_wall_ms)."""
    s = spark()
    if not with_map:
        return s.createDataFrame([(i, p, w) for i, _, p, w in rows], "entity_id string, prediction double, emitted_wall_ms long")
    out = None
    for i, m, p, w in rows:
        one = s.range(1).select(F.lit(i).alias("entity_id"),
                                F.create_map(*[x for kv in m for x in (F.lit(kv[0]), F.lit(float(kv[1])))]).alias("features"),
                                F.lit(float(p)).alias("prediction"), F.lit(int(w)).alias("emitted_wall_ms"))
        out = one if out is None else out.unionByName(one)
    return out


_COUNTER = [0]


def written(df, name, fmt):
    _COUNTER[0] += 1
    path = os.path.join(WORK, f"{_COUNTER[0]:04d}-{name}")
    df.coalesce(1).write.format(fmt).save(path)
    return path


def same(a, b, fmt="avro", **kw):
    """_check_same(a, b) as the writer calls it: no exception when the two hold the same rows."""
    writer()._check_same(written(frame(a, **kw), "new", fmt), written(frame(b, **kw), "old", fmt), fmt)


def differs(a, b, fmt="avro", **kw):
    try:
        same(a, b, fmt, **kw)
    except RuntimeError as e:
        assert "exists with other rows" in str(e), e
        return str(e)
    raise AssertionError("the check accepted rows that differ")


ROWS = [("c1", [("mean_log_pd", -6.5), ("mean_tauc", 0.4), ("pd_1", 1e-7)], 3.1, 100),
        ("c2", [("mean_log_pd", -5.0), ("mean_tauc", 1.2), ("pd_1", 2e-6)], 5.4, 200)]


def test_map_table_replayed_with_equal_rows_passes():
    for fmt in ("avro", "parquet"):
        same(ROWS, ROWS, fmt)


def test_the_wall_clock_column_may_differ_as_before():
    later = [(i, m, p, w + 7777) for i, m, p, w in ROWS]
    same(ROWS, later)


def test_same_rows_with_a_different_map_key_order_pass():
    reordered = [(i, list(reversed(m)), p, w) for i, m, p, w in ROWS]
    same(ROWS, reordered)
    same(ROWS, reordered, "parquet")


def test_one_changed_map_value_fails():
    changed = [ROWS[0], (ROWS[1][0], [ROWS[1][1][0], ("mean_tauc", 1.2000000000000002), ROWS[1][1][2]], ROWS[1][2], ROWS[1][3])]
    message = differs(ROWS, changed)
    assert "1 missing, 1 extra" in message


def test_a_missing_map_key_fails():
    fewer = [ROWS[0], (ROWS[1][0], ROWS[1][1][:2], ROWS[1][2], ROWS[1][3])]
    differs(ROWS, fewer)


def test_an_extra_or_a_missing_row_fails():
    extra = ROWS + [("c3", [("mean_log_pd", -4.0)], 6.0, 300)]
    assert "1 missing, 0 extra" in differs(extra, ROWS)
    assert "0 missing, 1 extra" in differs(ROWS, extra)


def test_a_table_without_a_map_column_is_checked_as_before():
    plain = [(i, None, p, w) for i, _, p, w in ROWS]
    same(plain, plain, with_map=False)
    same(plain, [(i, None, p, w + 5) for i, _, p, w in plain], with_map=False)  # wall clock apart
    differs(plain, [(plain[0][0], None, plain[0][2] + 1e-9, 1), plain[1]], with_map=False)
    differs(plain, plain[:1], with_map=False)
    # the same data path as before: no map entries step is added to the plan of such a table
    df = frame(plain, with_map=False)
    comparable = sinks.TableWriter._comparable(df, ["entity_id", "prediction"])
    assert "map_entries" not in comparable._jdf.queryExecution().analyzed().toString()


def test_the_map_form_keeps_exact_values():
    """Entries sorted by key are compared whole: a value that differs in the last bit is a difference."""
    a = [("c1", [("k", 0.1 + 0.2)], 1.0, 1)]
    b = [("c1", [("k", 0.3)], 1.0, 1)]
    differs(a, b)


def main():
    global WORK
    WORK = tempfile.mkdtemp(prefix="sinks-map-check-")
    tests = [(n, f) for n, f in sorted(globals().items()) if n.startswith("test_") and callable(f)]
    failed = 0
    for name, f in tests:
        try:
            f()
            print(f"PASSED {name}", flush=True)
        except Exception:
            failed += 1
            print(f"FAILED {name}", flush=True)
            traceback.print_exc()
    shutil.rmtree(WORK, ignore_errors=True)
    print(f"SINKS_MAP_CHECK passed={len(tests) - failed} failed={failed}", flush=True)
    sys.exit(1 if failed else 0)


if pytest is not None:
    @pytest.fixture(autouse=True, scope="module")
    def _work():
        global WORK
        WORK = tempfile.mkdtemp(prefix="sinks-map-check-")
        yield
        shutil.rmtree(WORK, ignore_errors=True)


if __name__ == "__main__":
    main()
