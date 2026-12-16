"""Phase 7b: the analysis of the existing UC1 logs. The helpers on made-up input; the committed result against itself and the committed inputs."""
import json
import os
import sys

import pytest

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "scripts"))
import p7b_uc1_analysis as p7b  # noqa: E402

RESULT = os.path.join(ROOT, "docs", "results", "p7b-uc1-analysis.json")
needs_logs = pytest.mark.skipif(not all(os.path.exists(os.path.join(p7b.LOGS, s[k])) for s in p7b.RUNS.values() for k in ("stats", "batches")),
                                reason="the local run logs are not present")


def result() -> dict:
    with open(RESULT, encoding="utf-8") as f:
        return json.load(f)


def test_fit_line_and_correlation_on_an_exact_line():
    f = p7b.fit_line([1, 2, 3, 4], [12, 14, 16, 18])
    assert (round(f["a"], 9), round(f["b"], 9), round(f["r2"], 9), f["n"]) == (10, 2, 1, 4)
    assert round(p7b.pearson([1, 2, 3], [3, 2, 1]), 9) == -1
    assert p7b.fit_line([5, 5, 5], [1, 2, 3])["b"] == 0


def test_log_and_sampler_lines_are_read_in_the_same_clock(tmp_path):
    (tmp_path / "out.txt").write_text('noise\nBATCH {"batch": 0, "rows": 3, "ts": "2026-12-14T22:00:00.000Z", "ms": 1500}\n', encoding="utf-8")
    (tmp_path / "s.csv").write_text("2026-12-14T22:00:04,c1,1.5GiB / 2GiB\n2026-12-14T22:00:04,other,10MiB / 2GiB\n", encoding="utf-8")
    batch = p7b.read_batches(str(tmp_path / "out.txt"))[0]
    sample = p7b.read_series(str(tmp_path / "s.csv"), "c1")
    assert batch[1] == 3 and batch[3] == 1500
    assert sample == [(batch[2] + 4, 1536.0)]


def test_a_sawtooth_on_a_level_floor_has_no_slope():
    samples = [(float(t), 1000.0 + (t % 60)) for t in range(0, 3600, 4)]
    m = p7b.memory_summary(samples, 0.0, 3600.0)
    assert m["floor_slope_mib_per_min_after_30_percent"] == 0 and m["peak_mib"] == 1056
    assert m["sawtooth_mib_mean_max_minus_min_per_tenth"] == 56


def test_a_steady_climb_shows_in_the_floor_slope():
    samples = [(float(t), 1000.0 + t / 60 * 3) for t in range(0, 3600, 4)]
    assert p7b.memory_summary(samples, 0.0, 3600.0)["floor_slope_mib_per_min_after_30_percent"] == pytest.approx(3, abs=0.01)


def test_the_result_agrees_with_the_committed_memory_file_and_names_its_sources():
    d = result()
    with open(os.path.join(p7b.RESULTS, "p6e-memory-limit.json"), encoding="utf-8") as f:
        mem = json.load(f)
    for name, spec in p7b.RUNS.items():
        run = d["runs"][name]
        for key in ("stats", "batches"):
            assert len(d["sources"][f"out/logs/{spec[key]}"]["sha256"]) == 64
        if spec["memory_json_key"]:
            st = mem["stages"][spec["memory_json_key"]]
            assert run["batch"]["batches"] == st["uc1_batches"]["batches"]
            assert run["batch"]["ms_median_of_all_batches_with_the_first"] == st["uc1_batches"]["duration_ms_median"]
            assert run["from_p6e_memory_limit_json"]["uc1_peak_mib"] == st["uc1"]["peak_mib"]
    assert "p6-lat-m64-a" not in d["runs"] and "p6-lat-m64-a" in d["excluded_runs"]
    assert set(d["probe_design_7c"]["hypotheses"]) >= {"H1_tmpfs", "H2_jvm_heap", "H3_python", "H4_rocksdb_native", "H5_page_cache"}
    assert all(s["minutes"] <= 40 for s in d["probe_design_7c"]["sessions_at_most_40_minutes_each"])


def test_the_cost_per_message_bound_and_the_stability_limit_follow_from_the_runs():
    d = result()
    c = d["across_runs"]
    bound = max(d["runs"][k]["batch"]["ms_median"] / d["runs"][k]["batch"]["rows_median"] for k in ("p6-live-dev-a", "p4-live-dev-a"))
    assert c["b_times_lambda_at_40_stations_with_the_day_bound"] == pytest.approx(bound / 1000 * c["messages_per_second_at_40_stations_if_proportional"], abs=1e-3)
    assert c["stability_limit_b_ms_per_message_at_40_stations"] == pytest.approx(1000 / c["messages_per_second_at_40_stations_if_proportional"], abs=0.01)


@needs_logs
def test_the_committed_runs_are_what_the_logs_give():
    with open(os.path.join(p7b.RESULTS, "p6e-memory-limit.json"), encoding="utf-8") as f:
        mem = json.load(f)
    d = result()
    for name, spec in p7b.RUNS.items():
        assert json.loads(json.dumps(p7b.one(name, spec, mem))) == d["runs"][name]
