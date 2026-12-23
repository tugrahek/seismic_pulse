"""Phase 9d: the one-day Experiment 5 run (scripts/p9-exp5-day.ps1, scripts/p9_exp5_day.py) and the Hive pass (scripts/p9_hive_pass.py) as committed
results, and the static rules of the harness (no cluster)."""
import json
import os
import re
import subprocess
import sys

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "scripts"))
import p9_exp5_day as ed  # noqa: E402
import report_hive_lib as rl  # noqa: E402

RES = os.path.join(ROOT, "docs", "results")
REPORT = " ".join(open(os.path.join(ROOT, "docs", "report", "report.md"), encoding="utf-8").read().split())
HARNESS = os.path.join(ROOT, "scripts", "p9-exp5-day.ps1")


def load(name):
    with open(os.path.join(RES, name), encoding="utf-8") as f:
        return json.load(f)


def test_the_one_day_runs_consumed_the_topic_and_equal_the_reference_or_were_stopped_by_the_guard():
    d = load("p9-exp5-day.json")
    assert d["topic_check"]["end_offsets_sum"] == d["topic_check"]["expected"] == 4234578 and d["topic_check"]["earliest_offsets_sum"] == 0
    assert [r["parallelism"] for r in d["runs"]] == ["local[2]", "local[4]", "local[1]"]
    for r in d["runs"]:
        if r["status"] == "completed":
            assert r["consumed_all"] and r["messages_consumed"] == 4234578 and r["rows_equal_reference"] is True and r["exit"] == 0
            assert abs(r["msg_per_s_wall"] - r["messages_consumed"] / r["wall_s"]) < 1
        else:
            assert r["status"] == "not possible within the 2 GiB container" and "memory guard" in r["guard"] and not r["consumed_all"]
    s = d["step"]
    assert s["ok"] and not s["service_restart"] and s["oom_killed"] == 0 and s["seis_topics_after"] == 0 and s["topics_before"] == s["topics_after"]
    assert s["rules_sha256_before"] == s["rules_sha256_after"] and s["step_minutes"] <= 75 and d["one_run_per_setting"]
    assert os.path.getsize(os.path.join(ROOT, "docs", "figures", "p9", "exp5_day_parallelism.png")) > 10_000
    assert "not possible within the 2 GiB container" in REPORT and "p9-exp5-day.json" in REPORT


def test_the_run_figures_follow_the_batch_records():
    out = os.path.join(ROOT, "cache", "tmp", "p9d_test_batches.txt")
    os.makedirs(os.path.dirname(out), exist_ok=True)
    end1 = json.dumps({"t": {"0": 60, "1": 40}})
    end2 = json.dumps({"t": {"0": 120, "1": 80}})
    with open(out, "w", encoding="utf-8") as f:
        f.write("noise\n")
        f.write("BATCH " + json.dumps({"batch": 0, "rows": 100, "ts": "2026-12-23T13:00:10Z", "ms": 4000, "end": end1}) + "\n")
        f.write("BATCH " + json.dumps({"batch": 1, "rows": 100, "ts": "2026-12-23T13:00:14Z", "ms": 6000, "end": end2}) + "\n")
        f.write("BATCH " + json.dumps({"batch": 2, "rows": 0, "ts": "2026-12-23T13:00:20Z", "ms": 50, "end": end2}) + "\n")
    r = ed.run_figures(out, "missing.jsonl", "missing.jsonl", "c", "2026-12-23T13:00:00Z", "2026-12-23T13:00:30Z", 30.0, 200)
    assert r["messages_consumed"] == 200 and r["consumed_all"] and r["batches"] == 2 and r["batch_records"] == 3
    assert r["span_s"] == 10.0 and r["msg_per_s_span"] == 20.0 and r["msg_per_s_wall"] == round(200 / 30, 1)
    assert r["startup_before_first_batch_s"] == 10.0 and r["batch_ms_median"] == 5000 and r["uc1_peak_mib"] is None
    os.remove(out)


def test_the_hive_pass_ends_with_every_query_equal_and_the_comparisons_of_experiments_3_and_4():
    h = load("p9-hive-pass.json")
    assert h["final_all_equal_to_committed"] and h["final_queries"] == 16
    assert all(q["screen"]["fits"] for q in h["full_pass"]["queries"] if q["equal_to_committed"])
    assert [x["id"] for x in h["repeated_after_fixes"]] == ["exp2-cells", "exp3-schema", "uc3-n30d"] and len(h["fix_rounds"]) == 2
    assert all(x["equal_to_committed"] for x in h["repeated_after_fixes"])
    assert h["full_pass"]["cgroup_after"]["events"]["oom"] == 0 and h["full_pass"]["cgroup_after"]["events"]["oom_kill"] == 0
    v = {r["run_id"]: r for r in h["shown_rows"]["exp3-v1-v2"]["rows"]}
    t = load("p7k-reprocessing-v2.json")["table_rows"]
    assert all(int(v[k]["trigger_rows"]) == t[k]["triggers_avro"] and int(v[k]["prediction_rows"]) == t[k]["predictions_avro"] for k in t)
    s = {r["run_id"]: r for r in h["shown_rows"]["exp3-schema"]["rows"]}
    assert s["p7k-b-r2"]["calibration"] == "uncalibrated" and s["p7k-b-v2"]["calibration"] == "stretch"
    d = h["shown_rows"]["exp4-duplicates"]["rows"]
    assert len(d) == 13 and all(r["trigger_dups"] == r["candidate_dups"] == r["prediction_dups"] == "0" for r in d)
    n = {r["cell"]: r["n_30d"] for r in h["shown_rows"]["uc3-n30d"]["rows"]}
    assert n == {"33.5_-118.5": "0", "34.0_-117.5": "19", "35.5_-118.0": "3"}
    assert "p9-hive-pass.json" in REPORT and "not yet run" not in REPORT


def test_the_n30d_check_accepts_the_empty_cell_as_zero_but_not_with_events():
    two = [{"cell": "34.0_-117.5", "n_30d": "19"}, {"cell": "35.5_-118.0", "n_30d": "3"}]
    assert rl.check("uc3-n30d", two)["ok"] and rl.check("uc3-n30d", two + [{"cell": "33.5_-118.5", "n_30d": "0"}])["ok"]
    assert not rl.check("uc3-n30d", two + [{"cell": "33.5_-118.5", "n_30d": "2"}])["ok"]
    for f in os.listdir(os.path.join(ROOT, "sql", "report")):
        assert rl.guard(open(os.path.join(ROOT, "sql", "report", f), encoding="utf-8").read()) == [], f


def code():
    return "\n".join(l for l in open(HARNESS, encoding="utf-8").read().splitlines() if not l.lstrip().startswith("#"))


def test_the_harness_parses_writes_only_below_spike_report_and_never_touches_seismic_or_a_topic():
    cmd = "$e=$null; [void][System.Management.Automation.Language.Parser]::ParseFile('%s',[ref]$null,[ref]$e); $e.Count" % HARNESS
    out = subprocess.run(["powershell", "-NoProfile", "-Command", cmd], capture_output=True, text=True, timeout=120)
    assert out.stdout.strip() == "0", out.stdout + out.stderr
    c = code()
    assert '$base = "/spike/report/exp5-day-$Tag"' in c and "'--output-root', \"$base/$label/seismic\"" in c and "'--work-root', \"$base/$label/work\"" in c
    assert not re.search(r"['\" ]/seismic\b", c)                                                   # no path that starts at /seismic
    for bad in ("--triggers-topic", "--uc4-features", "kafka-topics.sh --bootstrap-server kafka:19092 --create", " down",
                "compose.ps1\" stop", "Remove-Item", "dfs -rm", "seis.waveform", "docker restart"):
        assert bad not in c, bad
    assert "[string]$Order = '2,4,1'" in c and "[int]$MaxMinutes = 75" in c and "[double]$MinFreeGB = 4" in c and "[double]$StackLimitMiB = 5632" in c
    assert "'not possible within the 2 GiB container'" in c and "Get-Uc1GuardVerdict" in c and "SPARK_LOCAL_CORES" in c
    assert "--time $time" in c and "Offsets $Topic -2" in c                                       # the topic is only read (end and earliest offsets)
    spell = {}
    for v in re.findall(r"\$(?:script:|global:)?([A-Za-z_][A-Za-z0-9_]*)", c):
        spell.setdefault(v.lower(), set()).add(v)
    assert not {k: s for k, s in spell.items() if len(s) > 1 and k not in ("true", "false", "null")}
