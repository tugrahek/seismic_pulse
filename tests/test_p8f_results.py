"""Phase 8f: the result file docs/results/p8e-14day.json, the 14-day section of docs/results/phase7-summary.md and the figures (scripts/p8f_results.py, scripts/p8f_figures.py).
No cluster. The file is read as committed; the source files below out/ are checked only where they exist (they are not committed)."""
import hashlib
import json
import os
import re
import sys

import pytest

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "scripts"))
import p8_serve as sv  # noqa: E402
import p8f_results as rs  # noqa: E402

DOC = json.load(open(os.path.join(ROOT, "docs", "results", "p8e-14day.json"), encoding="utf-8"))
LABEL = "derived from 14 per-day runs, no state across midnight"


def test_the_result_file_has_the_14_live_runs_of_the_allowlist_and_the_label_on_the_derived_set():
    live = {m: ids[0] for m, ids in sv.resolve().items()}
    assert list(DOC["days"]) == rs.DAYS and len(DOC["days"]) == 14
    for m, x in DOC["days"].items():
        assert x["run_id"] == live[m] and x["run_id"] in sv.allowlist(sv.EVIDENCE_MAP, sv.UC3_PREFIX)
        assert x["uc1"]["picks"] and x["uc1"]["matched"] and "time_to_match_s" in x["uc2"]
    assert DOC["derived_14_day"]["label"] == LABEL == rs.LABEL and DOC["consistency_checks"]["label"] == LABEL
    assert DOC["derived_14_day"]["run_id"] == "p8-14d-live" and DOC["derived_14_day"]["aggregate"]["experiment_runs_row"].startswith("none")


def test_the_derived_set_equals_the_sums_of_the_days_and_the_checks_say_so():
    days = DOC["days"]
    assert DOC["consistency_checks"]["all_equal"] and DOC["consistency_checks"]["differences"] == []
    d = DOC["derived_14_day"]
    assert d["uc1"]["triggers"] == sum(x["uc1"]["triggers"] for x in days.values())
    assert d["uc1"]["matched"] == sum(x["uc1"]["matched"] for x in days.values())
    assert d["uc4_v1"]["hits"] == sum(x["uc4_v1"]["hits"] for x in days.values()) == 31
    assert d["uc2"]["candidates"] == sum(x["uc2"]["candidates"] for x in days.values())
    assert d["aggregate"]["candidate_ids_in_more_than_one_day"] == 0


def test_live_against_bounded_differs_only_in_the_left_out_latency_fields():
    lb = DOC["live_vs_bounded"]
    assert sorted(lb["days"]) == ["0714", "0715", "0717"]
    for x in lb["days"].values():
        assert x["other_differences"] == [] and len(x["fields_left_out"]) == 4
        assert all(f.startswith(rs.LEFT_OUT_PREFIX) for f in x["fields_left_out"])
        assert x["fields_equal"] + len(x["fields_left_out"]) == x["fields_compared"]
    assert DOC["uc3"]["live_equals_bounded"] and set(DOC["uc3"]["years"]) == {"v1/2018", "v1/2019"}


def test_the_serve_figures_are_the_accepted_ones():
    s = DOC["serve_session"]
    assert s["reconcile_differences_total"] == 0 and len(s["reconcile"]) == 15
    assert s["whole_experiment"]["files_after"] == 20631 and s["listing_before_vs_end_of_block_j"]["new_files"] == 0
    assert all(c["unequal"] == 0 for c in s["hive_counts"].values()) and s["hive_counts"]["default.experiment_runs"]["rows_hive"] == 30
    assert s["oom_events"] == 0 and s["seis_topics_after"] == 0 and s["rules_sha256_before"] == s["rules_sha256_after"]
    assert s["memory"]["hiveserver2_cgroup"]["events"]["max"] == 0 and s["memory"]["hiveserver2_cgroup"]["events"]["oom"] == 0
    assert all(p["expected"] == p["registered"] and p["msck_ok"] for p in s["partitions"].values())


def test_every_source_file_has_a_sha256_and_where_it_exists_it_matches():
    src = DOC["sources_sha256"]
    assert len(src) >= 40 and all(re.fullmatch(r"[0-9a-f]{64}", h) for h in src.values())
    for path, h in src.items():
        full = os.path.join(ROOT, path)
        if os.path.exists(full):
            assert hashlib.sha256(open(full, "rb").read()).hexdigest() == h, path


def test_the_table_of_the_summary_equals_the_result_file():
    md = open(os.path.join(ROOT, "docs", "results", "phase7-summary.md"), encoding="utf-8").read()
    sec = md[md.index("## 14 days"):md.index("## Aborted runs")]
    rows = {l.split("|")[1].strip(): [c.strip() for c in l.strip().strip("|").split("|")] for l in sec.splitlines() if l.startswith("| 2019-07-")}
    assert len(rows) == 14
    for m, x in DOC["days"].items():
        c = rows[f"2019-{m[:2]}-{m[2:]}"]
        assert c[1] == f"`{x['run_id']}`" and c[2] == f"{x['uc1']['triggers']:,}" and c[3] == f"{x['uc1']['picks']:,}" and c[4] == f"{x['uc1']['matched']:,}"
        assert c[5] == f"{x['uc1']['precision']:.3f}" and c[6] == f"{x['uc1']['recall']:.3f}" and c[8] == f"{x['uc2']['matched_rate']:.3f}"
        assert c[10] == f"{x['uc2']['catalog_recall_m2_5_within_100km']:.3f}" and c[13] == f"{x['uc4_v1']['mae_magnitude']:.3f}"
        assert [c[14], c[15], c[16]] == [str(x["uc4_v1"][k]) for k in ("hits", "misses", "false_alarms")]
    assert LABEL in sec and "![UC1 precision and recall per day](../figures/p8e/uc1_precision_recall_per_day.png)" in sec


def test_the_figures_exist_and_the_scripts_read_only_the_result_file_and_never_the_cluster():
    for n in ("uc1_precision_recall_per_day", "uc2_matched_rate_and_m25_recall_per_day", "uc4_hits_misses_false_alarms_per_day"):
        assert os.path.getsize(os.path.join(ROOT, "docs", "figures", "p8e", n + ".png")) > 10000
    fig = open(os.path.join(ROOT, "scripts", "p8f_figures.py"), encoding="utf-8").read()
    assert 'SRC = os.path.join(ROOT, "docs", "results", "p8e-14day.json")' in fig and "out" not in re.findall(r'os\.path\.join\(ROOT, "(\w+)"', fig)
    code = open(os.path.join(ROOT, "scripts", "p8f_results.py"), encoding="utf-8").read().split('"""', 2)[2]
    assert "docker" not in code and "subprocess" not in code and "rmtree" not in code and "os.remove" not in code


@pytest.mark.skipif(not os.path.exists(os.path.join(ROOT, "out", "p8e", "k", "scorer_p8-14d-live.json")), reason="the scorer JSONs below out/ are not committed")
def test_the_committed_file_is_what_the_script_builds_from_the_sources():
    assert rs.main(["check"]) == 0
