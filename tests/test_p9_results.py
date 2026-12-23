"""Phase 9: the result files generated after the runs (model registry, UC4 exclusions, 14-day throughput, Ridgecrest slots, recall
denominators). Checks on the committed files; a regeneration check only where the local sources exist (they are not committed)."""
import json
import os
import subprocess
import sys

import pytest

from conftest import ROOT

RES = os.path.join(ROOT, "docs", "results")
REPORT = open(os.path.join(ROOT, "docs", "report", "report.md"), encoding="utf-8").read()
PY = sys.executable


def load(name):
    with open(os.path.join(RES, name), encoding="utf-8") as f:
        return json.load(f)


def run(*args):
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    return subprocess.run([PY, "-B", *args], cwd=ROOT, capture_output=True, text=True, timeout=300, env=env)


def test_the_model_registry_file_equals_a_fresh_build_from_the_model_files():
    r = run("scripts/p9_model_registry.py", "--check")
    assert r.returncode == 0, r.stdout + r.stderr
    lines = open(os.path.join(RES, "p9-model-registry.tsv"), encoding="utf-8").read().splitlines()
    assert len(lines) == 1 + len(os.listdir(os.path.join(ROOT, "conf", "models")))
    status = {tuple(l.split("\t")[:2]): l.split("\t")[-1] for l in lines[1:]}
    assert [k for k, v in status.items() if v == "default"] == [("eew_magnitude", "v1"), ("forecast_m3_7d", "v1")]
    assert "generated from the versioned JSON model files after the runs" in REPORT


def test_the_uc4_exclusions_add_up_to_the_committed_funnel():
    x = load("p9-uc4-exclusions.json")
    assert x["totals"] == {"member_trigger_not_on_a_pick": 269, "event_within_90s_of_another_event": 8,
                           "members_confirm_different_events": 1, "membership_rule_differs_from_uc2": 0, "incomplete": 60}
    c = x["checks"]
    assert c["totals_equal_the_committed_funnel"] and c["corrected_6c_reasons_equal_the_6d_rows_per_candidate"] and not c["candidates_that_differ"]
    assert c["usable_rows"] == load("p6c-uc4-training-c1.json")["row_counts"]["rows_usable"] == 533
    assert sum(x["excluded_by_magnitude_bin_all_reasons"].values()) == 278 == sum(x["excluded_by_first_station_all_reasons"].values())
    assert sum(x["incomplete_by_magnitude_bin"].values()) == 60
    assert "Not\nreported: the excluded events" not in REPORT and "p9-uc4-exclusions.json" in REPORT


@pytest.mark.skipif(not os.path.isdir(os.path.join(ROOT, "out", "p6c", "rows-c1")), reason="local 6c rows not present")
def test_the_uc4_exclusions_regenerate_identically_from_the_local_rows():
    before = open(os.path.join(RES, "p9-uc4-exclusions.json"), encoding="utf-8").read()
    r = run("scripts/p9_uc4_exclusions.py")
    assert r.returncode == 0, r.stdout + r.stderr
    assert open(os.path.join(RES, "p9-uc4-exclusions.json"), encoding="utf-8").read() == before


def test_the_14_day_throughput_covers_the_bounded_evidence_runs_at_the_default_setting():
    t = load("p9-14day-uc1-throughput.json")
    assert all(t["checks"].values()) and t["summary"]["days"] == 14 and "local[2]" in t["parallelism"]
    sys.path.insert(0, os.path.join(ROOT, "scripts"))
    import p8_serve
    ids = set(p8_serve.allowlist())
    assert all(d["run_id"] in ids and d["run_id"].endswith("-bounded") for d in t["days"].values())
    live = load("p8e-14day.json")["days"]
    assert {d for d in t["days"]} == {k[-4:] if len(k) > 4 else k for k in live}
    assert t["days"]["0706"]["consumed"] == 4234578 and t["days"]["0704"]["consumed"] == 4276481
    assert all(abs(d["messages_per_second"] - d["consumed"] / d["uc1_seconds"]) < 0.06 for d in t["days"].values())
    assert "p9-14day-uc1-throughput.json" in REPORT


def test_the_ridgecrest_slots_hold_the_quoted_values_and_the_figure_exists():
    d = load("p9-ridgecrest-cell-0704-0717.json")
    by = {s["slot_utc"]: s for s in d["slots"]}
    assert len(d["slots"]) == 56 and d["run_id"] == "p5-backtest-d1" and d["cell"] == "35.5_-118.0"
    assert round(by["2019-07-04T12:00:00Z"]["forecast"], 3) == 0.017 and round(by["2019-07-04T18:00:00Z"]["forecast"], 3) == 0.574
    assert round(by["2019-07-05T00:00:00Z"]["forecast"], 3) == 0.835 and round(by["2019-07-06T00:00:00Z"]["base_rate"], 3) == 0.144
    assert [(e["label"], e["origin_utc"]) for e in d["events"]] == [("M6.4", "2019-07-04T17:33:49.000Z"), ("M7.1", "2019-07-06T03:19:53.040Z")]
    m71 = load("p6e-m71-a-latency.json")
    assert "2019-07-06T03:19:53.040Z" in json.dumps(m71)
    assert os.path.getsize(os.path.join(ROOT, "docs", "figures", "p9", "ridgecrest_cell_0704_0717.png")) > 10_000


def test_only_the_jittered_cell_with_l_1_s_has_a_smaller_pick_denominator():
    r = load("p9-recall-denominators.json")
    assert r["runs_checked"] == 22 and r["runs_where_the_denominator_differs"] == ["p7i-b-j5l1r1"]
    d = r["differing_run_detail"]
    assert d["stations_with_a_trigger_on_n"] == 5 and d["picks_of_those_stations"] == d["scorer_picks"] == 92
    assert d["scorer_matched"] == 10 and d["recall_on_all_picks_own_calculation"] == 0.009
    cells = {x["run_id"]: x for x in load("p7i-late-data.json")["runs"] if "scorer" in x}
    assert cells["p7i-b-j5l1r1"]["scorer"]["uc1_picks"] == 92 and cells["p7i-a-j0l1r1"]["scorer"]["uc1_picks"] == 1084
    assert "10 / 1,084 = 0.009 (**our own calculation, not a scorer figure**)" in " ".join(REPORT.split())
