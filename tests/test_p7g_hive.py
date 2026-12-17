"""Phase 7g prep: batched partition registration and the partition count check (scripts/p7g_hive.py), the /seismic listing diff (scripts/p7g_listing_diff.py)
and the run subsets (scripts/p7g_subset.py)."""
import json
import os
import sys

import pytest

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "scripts"))
import p7g_hive as hv  # noqa: E402
import p7g_listing_diff as ld  # noqa: E402
import p7g_subset as sub  # noqa: E402


# ---- batch logic
def test_msck_runs_in_batches_set_before_the_repair_and_validation_stays_strict_unless_asked():
    s = hv.msck_statement("default.triggers_avro", 100)
    assert s == "SET hive.msck.repair.batch.size=100; MSCK REPAIR TABLE default.triggers_avro"
    assert "path.validation" not in s
    assert hv.msck_statement("spike.x", 50, skip_validation=True) == \
        "SET hive.msck.repair.batch.size=50; SET hive.msck.path.validation=skip; MSCK REPAIR TABLE spike.x"
    assert s.index("batch.size") < s.index("MSCK")


@pytest.mark.parametrize("bad", [0, -5])
def test_a_batch_size_below_one_is_refused(bad):
    with pytest.raises(ValueError):
        hv.msck_statement("t", bad)


@pytest.mark.parametrize("total,size,n", [(0, 100, 0), (1, 100, 1), (100, 100, 1), (101, 100, 2), (730, 100, 8), (730, 3000, 1)])
def test_number_of_batches(total, size, n):
    assert hv.batches(total, size) == n


# ---- count check
def tree(base, folders, name="part-x-b000000.avro"):
    for f in folders:
        d = base.joinpath(*f.split("/"))
        d.mkdir(parents=True, exist_ok=True)
        (d / name).write_bytes(b"x")


def test_expected_partitions_counts_the_folders_at_the_depth_that_hold_a_data_file(tmp_path):
    tree(tmp_path, ["rule_version=v1/dt=2019-07-04", "rule_version=v1/dt=2019-07-05", "rule_version=v1/dt=2019-07-06"])
    (tmp_path / "rule_version=v1" / "dt=2019-07-07").mkdir()                  # an empty folder is no partition of the export
    (tmp_path / "rule_version=v1" / "dt=2019-07-05" / "part-y.avro").write_bytes(b"x")   # a second file in a folder is still one partition
    tree(tmp_path, ["notapartition/dt=2019-07-08"])                           # a level without name=value
    assert hv.expected_partitions(str(tmp_path), 2) == 3
    assert hv.expected_partitions(str(tmp_path), 1) == 0
    assert hv.expected_partitions(str(tmp_path / "missing"), 2) == 0


def test_the_partitions_of_show_partitions_output_are_counted_without_header_and_saved_query():
    lines = ["hive> SHOW PARTITIONS t", "partition", "rule_version=v1/dt=2019-07-04", "rule_version=v1/dt=2019-07-05", ""]
    assert hv.count_show_partitions(lines) == 2
    assert hv.count_show_partitions(["hive> SHOW PARTITIONS t", "partition"]) == 0


def test_a_count_equal_to_the_expected_one_is_accepted_after_a_clean_msck_and_after_a_failed_one():
    ok = hv.verdict(True, 730, 730)
    assert ok["action"] == "accept" and ok["ok"] is True
    late = hv.verdict(False, 730, 730)        # the RetryException of 5d: raised after the partitions were registered
    assert late["action"] == "accept" and late["ok"] is True and "after the work" in late["note"] and "not repeated" in late["note"]


@pytest.mark.parametrize("msck_ok,expected,actual", [(False, 730, 400), (True, 730, 400), (False, 730, 0), (True, 10, 11)])
def test_a_count_that_differs_stops_and_never_asks_for_a_retry(msck_ok, expected, actual):
    v = hv.verdict(msck_ok, expected, actual)
    assert v["action"] == "stop" and v["ok"] is False
    assert "retry" in v["note"] and "no retry" in v["note"]
    assert set(v) == {"action", "ok", "expected", "actual", "msck_ok", "note"}      # nothing like a 'repeat' action exists


def test_the_cli_verdict_exit_code_follows_the_count(capsys):
    assert hv.main(["x", "verdict", "--msck-ok", "0", "--expected", "5", "--actual", "5"]) == 0
    assert json.loads(capsys.readouterr().out)["action"] == "accept"
    assert hv.main(["x", "verdict", "--msck-ok", "1", "--expected", "5", "--actual", "4"]) == 1


def test_hive_counts_are_read_and_compared_per_run_id(tmp_path):
    f = tmp_path / "q.tsv"
    f.write_text("hive> SELECT run_id, count(*) FROM t GROUP BY run_id\nrun_id\t_c1\np7-exp1-0704-live\t34810\np7-exp1-0705-live\t12\n", encoding="ascii")
    got = hv.read_counts(str(f))
    assert got == {"p7-exp1-0704-live": 34810, "p7-exp1-0705-live": 12}
    rows = hv.compare_counts(got, {"p7-exp1-0704-live": 34810, "p7-exp1-0705-live": 13, "p7-exp1-0706-live": 0}, ["p7-exp1-0704-live", "p7-exp1-0705-live", "p7-exp1-0706-live"])
    assert [r["equal"] for r in rows] == [True, False, True]       # a run id on neither side counts 0 on both


def test_the_msck_statement_and_expected_count_of_the_cli(capsys, tmp_path):
    tree(tmp_path, ["a=1/b=2"])
    assert hv.main(["x", "statements", "--table", "default.t", "--batch", "7"]) == 0
    assert capsys.readouterr().out.strip() == "SET hive.msck.repair.batch.size=7; MSCK REPAIR TABLE default.t"
    assert hv.main(["x", "expected", "--export", str(tmp_path), "--depth", "2"]) == 0
    assert capsys.readouterr().out.strip() == "1"


# ---- the listing diff
BEFORE = """== listing
drwxr-xr-x 0 2026-12-09 10:49 /seismic/live
drwxr-xr-x 0 2026-12-10 21:51 /seismic/live/triggers_avro
-rw-r--r-- 100 2026-12-10 21:51 /seismic/live/triggers_avro/part-old-b000000.avro
== checksums
/seismic/live/triggers_avro/part-old-b000000.avro\tMD5-of-0MD5-of-512CRC32C\t00000200aa
== totals (dirs, files, bytes)
          2          1          100 /seismic
"""


def listing(extra_lines="", changed=None, drop_old=False, folder_time="2026-12-10 21:51", checksum="00000200aa"):
    old = "" if drop_old else f"-rw-r--r-- {changed or 100} 2026-12-10 21:51 /seismic/live/triggers_avro/part-old-b000000.avro\n"
    sums = "" if drop_old else f"/seismic/live/triggers_avro/part-old-b000000.avro\tMD5-of-0MD5-of-512CRC32C\t{checksum}\n"
    return ("== listing\ndrwxr-xr-x 0 2026-12-09 10:49 /seismic/live\n" f"drwxr-xr-x 0 {folder_time} /seismic/live/triggers_avro\n" + old + extra_lines +
            "== checksums\n" + sums + "== totals\n")


NEW = "-rw-r--r-- 55 2026-12-17 22:00 /seismic/live/triggers_avro/part-p7-exp1-0704-live-b000000.avro\n"


def run_diff(before, after, prefix="p7-exp1-"):
    return ld.diff(ld.parse(before.splitlines()), ld.parse(after.splitlines()), prefix)


def test_a_new_file_of_the_new_run_is_added_and_a_folder_time_change_is_not_a_change():
    r = run_diff(BEFORE, listing(NEW, folder_time="2026-12-17 22:00"))
    assert r["ok"] and r["new_files"] == 1 and r["removed"] == [] and r["changed"] == [] and r["foreign"] == []
    assert r["added"] == [{"table": "/seismic/live/triggers_avro", "run_id": "p7-exp1-0704-live", "files": 1}]
    assert r["checksums_before"] == 1 and r["checksums_after"] == 1


@pytest.mark.parametrize("kwargs,field", [({"drop_old": True}, "removed"), ({"changed": 101}, "changed"), ({"checksum": "00000200bb"}, "changed")])
def test_a_removed_or_changed_old_file_fails_the_diff(kwargs, field):
    r = run_diff(BEFORE, listing(**kwargs))
    assert not r["ok"] and r[field]


def test_a_new_file_that_belongs_to_no_new_run_is_foreign():
    r = run_diff(BEFORE, listing("-rw-r--r-- 5 2026-12-17 22:00 /seismic/live/triggers_avro/part-p6-other-b000000.avro\n"))
    assert not r["ok"] and len(r["foreign"]) == 1 and r["new_files"] == 0


def test_the_cli_returns_1_on_a_difference_and_2_without_a_listing_before(tmp_path):
    b, a, o = tmp_path / "b.txt", tmp_path / "a.txt", tmp_path / "o.json"
    b.write_text(BEFORE, encoding="utf-8")
    a.write_text(listing(NEW), encoding="utf-8")
    assert ld.main(["x", "--before", str(b), "--after", str(a), "--new-prefix", "p7-exp1-", "--out", str(o)]) == 0
    assert json.loads(o.read_text(encoding="utf-8"))["new_files"] == 1
    a.write_text(listing(changed=7), encoding="utf-8")
    assert ld.main(["x", "--before", str(b), "--after", str(a), "--new-prefix", "p7-exp1-"]) == 1
    b.write_text("", encoding="utf-8")
    assert ld.main(["x", "--before", str(b), "--after", str(a), "--new-prefix", "p7-exp1-"]) == 2


# ---- subsets
def test_a_subset_holds_only_the_files_of_the_given_run_ids_with_the_same_folders(tmp_path):
    exp = tmp_path / "seismic"
    for rel in ["live/triggers_avro/rule_version=v1/dt=2019-07-04/part-p7-exp1-0704-live-b000000.avro",
                "live/triggers_avro/rule_version=v1/dt=2019-07-04/part-p7-exp1-0704-bounded-b000000.parquet",
                "live/triggers_avro/rule_version=v1/dt=2019-07-04/part-p6-old-b000000.avro",
                "live/triggers_avro/rule_version=v1/dt=2019-07-04/part-p7-exp1-0705-live-b000000.avro",
                "bounded/experiment_runs/part-p7-exp1-0704-live.parquet",
                "bounded/experiment_runs/part-p7-exp1-0704-live2.parquet"]:
        p = exp / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(b"12345")
    out = tmp_path / "sub" / "0704" / "seismic"
    files, size = sub.make_subset(str(exp), ["p7-exp1-0704-live", "p7-exp1-0704-bounded"], str(out))
    names = sorted(os.path.relpath(os.path.join(b, n), out).replace(os.sep, "/") for b, _d, ns in os.walk(out) for n in ns)
    assert files == 3 and size == 15
    assert names == ["bounded/experiment_runs/part-p7-exp1-0704-live.parquet",
                     "live/triggers_avro/rule_version=v1/dt=2019-07-04/part-p7-exp1-0704-bounded-b000000.parquet",
                     "live/triggers_avro/rule_version=v1/dt=2019-07-04/part-p7-exp1-0704-live-b000000.avro"]
    with pytest.raises(FileExistsError):
        sub.make_subset(str(exp), ["p7-exp1-0704-live"], str(out))
