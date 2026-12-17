"""Phase 7f: the stage times, the raw cgroup counters and the one-sided gate of the 40-station measurements are read as stated."""
import os
import sys

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "scripts"))
import p7f_report as report  # noqa: E402


def test_stage_seconds_are_read_from_the_runners_lines():
    lines = ["14:00:00 stage producers: 912 s", "14:01:00 UC1 exit 0, consumed 3 of 3", "14:02:00 stage UC1 bounded: 407 s"]
    assert report.stage_seconds(lines) == {"producers": 912, "UC1 bounded": 407}


def test_the_raw_cgroup_files_are_read_in_mib_with_the_event_counters(tmp_path):
    path = tmp_path / "hs2.txt"
    path.write_text("== memory.current\n1610612736\n== memory.peak\n1610612736\n== memory.max\n1610612736\n== memory.events\nlow 0\nhigh 0\nmax 36\noom 0\noom_kill 0\n", encoding="ascii")
    out = report.cgroup(str(path))
    assert out["memory.current"] == 1536.0 and out["memory.max"] == 1536.0 and out["memory.events"]["max"] == 36 and out["memory.events"]["oom"] == 0
    assert report.cgroup(str(tmp_path / "missing.txt")) == {}


def test_the_one_sided_gate_passes_a_fall_and_fails_a_rise_and_keeps_the_strict_reading_beside_it():
    live = {"peak_mib": 1500.0, "lag_s": {"median": 1.5, "p95": 2.9}, "slope_mib_per_10_min_over_last_minutes": {"minutes": 20, "value": -30.0},
            "floor_of_3_minute_buckets_over_last_minutes": {"slope_mib_per_10_min": -93.0}}
    falling = report.one_sided_gate(live, 1700.0, 5000.0)
    assert falling["pass"] and not falling["strict_reading_pass"]
    live["floor_of_3_minute_buckets_over_last_minutes"]["slope_mib_per_10_min"] = 25.0
    assert not report.one_sided_gate(live, 1700.0, 5000.0)["pass"]
    live["floor_of_3_minute_buckets_over_last_minutes"]["slope_mib_per_10_min"] = 0.0
    assert not report.one_sided_gate(live, 1700.0, 6000.0)["stack_below_5_5_gib"]


def test_the_vm_readings_are_bucketed_and_split_by_slow_and_normal_batches(tmp_path):
    import json

    def sample(t, avail, swap, mem_some, cpu):
        return {"t": t, "meminfo_kb": {"MemAvailable": avail * 1024, "SwapTotal": 4096 * 1024, "SwapFree": (4096 - swap) * 1024, "Cached": 500 * 1024, "Dirty": 1024},
                "psi": {"mem_some_avg10": mem_some, "mem_full_avg10": 0.0, "cpu_some_avg10": 1.0, "io_some_avg10": 0.0, "io_full_avg10": 0.0},
                "vm_cpu_percent": cpu, "host_cpu_percent": cpu + 5}
    path = tmp_path / "vm.jsonl"
    path.write_text("\n".join(json.dumps(s) for s in [sample("2026-01-01T00:00:10Z", 900, 0, 0.0, 20), sample("2026-01-01T00:00:20Z", 800, 0, 0.5, 30),
                                                      sample("2026-01-01T00:05:10Z", 120, 700, 35.0, 90)]) + "\n", encoding="utf-8")
    zero = report.r.epoch("2026-01-01T00:00:00Z")
    vm = report.vm_timeline(str(path), zero)
    assert vm[0]["mem_available_min_mib"] == 800 and vm[0]["psi_memory_some_avg10_max"] == 0.5 and vm[0]["vm_cpu_percent_mean"] == 25.0
    assert vm[300]["swap_used_max_mib"] == 700 and vm[300]["host_cpu_percent_mean"] == 95.0
    split = report.slow_vs_normal({0: {"median": 1.4}, 300: {"median": 9.0}}, vm)
    assert split["slow_buckets"]["buckets"] == [300] and split["slow_buckets"]["mem_available_min_mib"] == 120
    assert split["normal_buckets"]["buckets"] == [0] and split["normal_buckets"]["swap_used_max_mib"] == 0


def test_the_vm_sample_block_is_parsed():
    import p7f_vmsample as vm
    block = ["@@ 1797512193.5", "MemTotal:        8130408 kB", "MemAvailable:    7322052 kB", "@mem", "some avg10=1.50 avg60=0.06 avg300=0.01 total=1", "full avg10=0.25 avg60=0 avg300=0 total=1",
             "@cpu", "some avg10=2.00 avg60=0 avg300=0 total=1", "@io", "some avg10=3.00 avg60=0 avg300=0 total=1", "@stat", "cpu  100 0 50 800 50 0 0 0 0 0"]
    s = vm.parse_block(block)
    assert s["meminfo_kb"]["MemAvailable"] == 7322052 and s["psi"]["mem_some_avg10"] == 1.5 and s["psi"]["mem_full_avg10"] == 0.25
    assert s["psi"]["cpu_some_avg10"] == 2.0 and s["psi"]["io_some_avg10"] == 3.0 and s["vm_cpu_ticks"] == {"idle": 850, "total": 1000}
