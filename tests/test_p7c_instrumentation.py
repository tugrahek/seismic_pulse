"""Phase 7c: the instrumentation is off by default and its readers parse what the container prints (made-up input, no cluster)."""
import os
import sys

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "scripts"))
import p7c_flagoff  # noqa: E402
import p7c_sample  # noqa: E402


def text_of(*parts: str) -> str:
    with open(os.path.join(ROOT, *parts), encoding="utf-8") as f:
        return f.read()


def test_the_progress_log_is_a_switch_that_is_off_by_default():
    launch = text_of("src", "seismic", "launch.py")
    assert 'ap.add_argument("--progress-log", action="store_true"' in launch
    assert "def __init__(self, full: bool = False):" in launch and "if self.full:" in launch
    assert launch.count('_ProgressPrinter(getattr(args, "progress_log", False))') == 2


def test_the_java_options_are_unchanged_without_the_variable():
    ps = text_of("scripts", "spark-submit.ps1")
    assert "$javaOptions = '-Duser.language=en -Duser.country=US'" in ps
    assert 'if ($env:SPARK_EXTRA_JAVA_OPTIONS) { $javaOptions = "$javaOptions $($env:SPARK_EXTRA_JAVA_OPTIONS)" }' in ps
    assert "--driver-java-options $javaOptions" in ps


def test_docker_stats_lines_become_mib():
    stats = p7c_sample.parse_stats("a,1.5GiB / 2GiB\nb,512MiB / 1GiB\nc,1024KiB / 1GiB\n")
    assert stats == {"a": 1536.0, "b": 512.0, "c": 1.0}


def test_the_in_container_reading_is_split_into_memory_processes_and_tmp():
    text = "\n".join([
        "---current", "1000000", "---stat", "anon 600000", "file 300000", "shmem 1000", "pgfault 5", "---proc",
        "9@2000@1500@1200@/opt/java/openjdk/bin/java -Xmx896m org.apache.spark.deploy.SparkSubmit",
        "40@900@800@700@python3 -m pyspark.daemon pyspark.worker",
        "41@500@400@300@python3 /work/src/jobs/uc1_triggers.py --mode live",
        "50@10@10@10@sh -c echo", "---tmp", "300\t/tmp", "200\t/tmp/spark-local"])
    d = p7c_sample.parse_detail(text)
    assert d["current"] == 1000000 and d["stat"] == {"anon": 600000, "file": 300000, "shmem": 1000}
    assert [p["kind"] for p in d["procs"]] == ["jvm", "python_worker", "python_driver"]
    assert d["procs"][0]["pss_kb"] == 1500 and d["procs"][0]["anon_kb"] == 1200
    assert d["tmp_kb"] == {"/tmp": 300, "/tmp/spark-local": 200}


def test_the_flag_off_comparison_ignores_only_the_run_id_and_the_wall_clock():
    a = [{"run_id": "x", "seed_id": "s", "emitted_wall_ms": 1, "peak_ratio": 4.5}, {"run_id": "x", "seed_id": "t", "emitted_wall_ms": 2, "peak_ratio": 5.0}]
    b = [{"run_id": "y", "seed_id": "t", "emitted_wall_ms": 9, "peak_ratio": 5.0}, {"run_id": "y", "seed_id": "s", "emitted_wall_ms": 8, "peak_ratio": 4.5}]
    assert p7c_flagoff.digest(a) == p7c_flagoff.digest(b)
    assert p7c_flagoff.digest(a) != p7c_flagoff.digest([dict(b[0], peak_ratio=5.1), b[1]])
