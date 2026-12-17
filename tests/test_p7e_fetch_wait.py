"""Phase 7e: the UC1 source consumers' fetch wait is 10 ms by default, and --kafka-fetch-max-wait-ms 500 (Kafka's own default) is the way back."""
import os
import re

from conftest import ROOT


def job_text() -> str:
    with open(os.path.join(ROOT, "src", "jobs", "uc1_triggers.py"), encoding="utf-8") as f:
        return f.read()


def test_the_fetch_wait_default_is_ten_milliseconds_and_reaches_the_kafka_source():
    job = job_text()
    assert re.search(r"^FETCH_MAX_WAIT_MS = 10$", job, re.M)
    # the switch defaults to the constant, so a run without the switch passes 10 ms to the source
    assert re.search(r'add_argument\("--kafka-fetch-max-wait-ms", type=int,\s+default=FETCH_MAX_WAIT_MS,', job)
    assert '{"kafka.fetch.max.wait.ms": str(args.kafka_fetch_max_wait_ms)} if args.kafka_fetch_max_wait_ms is not None else None' in job
    assert ".options(**(kafka_options or {}))" in job


def test_the_way_back_is_the_switch_with_kafkas_own_default_and_is_documented():
    job = job_text()
    assert "--kafka-fetch-max-wait-ms 500 is Kafka's own default" in job
    assert "--kafka-fetch-max-wait-ms 500 restores Kafka's default" in job


def test_only_uc1_sets_the_fetch_wait():
    for name in os.listdir(os.path.join(ROOT, "src", "jobs")):
        if name.endswith(".py") and name != "uc1_triggers.py":
            with open(os.path.join(ROOT, "src", "jobs", name), encoding="utf-8") as f:
                assert "fetch.max.wait" not in f.read(), name
