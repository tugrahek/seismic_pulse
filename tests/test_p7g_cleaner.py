"""Phase 7g revision 2: UC1 sets spark.cleaner.periodicGC.interval to 1 minute by default (Spark's own default is 30 minutes) and --cleaner-periodic-gc-interval 30min is
the way back; the periodic collections of a run are counted from its GC log."""
import os
import re
import sys

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "scripts"))
import p7g_session_stats as st  # noqa: E402


def job_text() -> str:
    with open(os.path.join(ROOT, "src", "jobs", "uc1_triggers.py"), encoding="utf-8") as f:
        return f.read()


def test_the_periodic_gc_interval_is_one_minute_by_default_and_reaches_the_spark_conf():
    job = job_text()
    assert re.search(r'^CLEANER_PERIODIC_GC = "1min"$', job, re.M)
    assert re.search(r'add_argument\("--cleaner-periodic-gc-interval", default=CLEANER_PERIODIC_GC,', job)      # a run without the switch gets the constant
    assert '"spark.cleaner.periodicGC.interval": args.cleaner_periodic_gc_interval}' in job
    conf = job.split("conf = {")[1].split("if args.changelog_checkpointing")[0]
    assert "spark.cleaner.periodicGC.interval" in conf and "RocksDBStateStoreProvider" in conf               # the same conf dict as the state store settings


def test_the_way_back_is_the_switch_with_sparks_own_default_and_is_documented():
    job = job_text()
    assert "--cleaner-periodic-gc-interval 30min restores Spark's default" in job
    assert job.count("30min") >= 2 and "No space left on device" in job and "changes no output" in job


def test_no_other_job_sets_the_interval():
    for name in os.listdir(os.path.join(ROOT, "src", "jobs")):
        if name.endswith(".py") and name != "uc1_triggers.py":
            with open(os.path.join(ROOT, "src", "jobs", name), encoding="utf-8") as f:
                assert "periodicGC" not in f.read(), name
    with open(os.path.join(ROOT, "src", "seismic", "session.py"), encoding="utf-8") as f:
        assert "periodicGC" not in f.read()


def test_the_periodic_collections_are_the_system_gc_pauses_of_the_log():
    log = ["[10.0s] GC(5) Pause Full (System.gc()) 300M->120M(640M) 150.2ms",
           "[11.0s] GC(6) Pause Young (Normal) (G1 Evacuation Pause) 24M->18M(35M) 3.980ms",
           "[70.0s] GC(90) Pause Full (System.gc()) 310M->118M(640M) 140.9ms",
           "[75.0s] GC(91) Pause Full (G1 Compaction Pause) 600M->500M(640M) 900.0ms"]
    assert st.periodic_gc_count(log) == 2          # a full collection for another reason is not a periodic one
    assert st.job_figures(log)["gc_pauses"] == 4   # job_figures is unchanged: all four are pauses
