"""Phase 7k: the comparison helpers of scripts/p7k_report.py on small inputs, and the text of the session harness scripts/p7k.ps1."""
import os
import re
import sys

import pytest

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "scripts"))
import p7k_report as rp  # noqa: E402


def row(run, **kw):
    return {"run_id": run, "rule_version": "v1", "emitted_wall_ms": 1, "x_ts": 5, **kw}


def test_canonical_leaves_out_run_id_versions_calibration_and_wall_columns_and_filters_by_run():
    a = [row("A", k=1, rule_version="v1"), row("OTHER", k=9)]
    b = [row("B", k=1, rule_version="v2", emitted_wall_ms=99, calibration="stretch", model_version="v2")]
    assert rp.canonical(a, "A") == rp.canonical(b, "B")
    d = rp.table_diff(a, "A", [row("B", k=2)], "B")
    assert d == {"a": 1, "b": 1, "equal": False, "only_a": 1, "only_b": 1}


def test_prediction_diff_separates_value_alert_and_other_column_changes():
    base = [{"run_id": "A", "entity_id": "c1", "prediction": 3.0, "alerted": False, "event_ms": 1, "features": {"f": 1.0}},
            {"run_id": "A", "entity_id": "c2", "prediction": 3.5, "alerted": False, "event_ms": 2, "features": {"f": 2.0}}]
    other = [{"run_id": "B", "entity_id": "c1", "prediction": 3.9, "alerted": False, "event_ms": 1, "features": {"f": 1.0}, "calibration": "stretch", "model_version": "v2"},
             {"run_id": "B", "entity_id": "c2", "prediction": 4.2, "alerted": True, "event_ms": 2, "features": {"f": 2.0}, "calibration": "stretch", "model_version": "v2"},
             {"run_id": "B", "entity_id": "c3", "prediction": 4.2, "alerted": True, "event_ms": 3, "features": {}}]
    d = rp.prediction_diff(base, "A", other, "B")
    assert (d["common"], d["only_a"], d["only_b"]) == (2, 0, 1)
    assert d["changed_rows"] == {"prediction": 2, "alerted": 1, "other_columns": 0}


def test_bins_and_the_uc4_figures_use_the_matched_catalog_magnitude():
    assert [b["n"] for b in rp.by_bin([(2.6, 2.8), (4.2, 3.6), (7.1, 4.76)])] == [1, 0, 0, 1, 1]
    catalog = {"e1": {"magnitude": 7.1}, "e2": {"magnitude": 2.8}}
    preds = [{"entity_id": "c1", "prediction": 4.76, "alerted": True}, {"entity_id": "c2", "prediction": 3.0, "alerted": False}, {"entity_id": "c3", "prediction": 4.5, "alerted": True}]
    matches = {"c1": "e1", "c2": "e2"}
    f = rp.uc4_figures(preds, matches, {}, catalog, 0, 1)
    assert (f["predictions"], f["matched"], f["m4_matched"], f["alerted_rows"], f["alerted_true_rows"], f["alerted_false_rows"], f["estimate_ge_4_rows"]) == (3, 2, 1, 2, 1, 1, 2)
    assert f["mae_m4"] == pytest.approx(7.1 - 4.76) and f["bias_m4"] == pytest.approx(4.76 - 7.1)
    assert list(f["events_m5_plus"]) == ["M7.1 e1"] and f["events_m5_plus"]["M7.1 e1"]["alerted"] == 1


def harness() -> str:
    with open(os.path.join(ROOT, "scripts", "p7k.ps1"), encoding="utf-8") as f:
        return f.read()


def test_the_harness_reads_the_baseline_topics_only_and_writes_scratch_only():
    s = harness()
    assert "p6.p7g-c-0706.waveform.chunks" in s and "p6.p7g-c-0706.catalog.feed" in s
    assert "run_producer" not in s                                                # no producer: the input is the baseline's own, read from the earliest offset
    assert "$workBase = \"/spike/phase7/p7k-$Tag\"" in s and "$outRoot = \"$workBase/seismic\"" in s
    assert not re.search(r"--output-root', '/seismic", s) and "seis." not in s.replace("seis.* topics", "").replace("seis.*", "")
    assert s.count("'--config', $rules") == 2 and "$rules = '/work/conf/rules.v2.json'" in s    # UC1 and UC2+UC4 read the v2 rules
    assert "eew_magnitude.v2.json" in s and "eew_magnitude.v1.json" in s
    assert "the baseline topics are not as the baseline session left them" in s
    assert "conf\\rules.v1.json" in s and "83a631c1e2ae6823a228f4bf08264567c45968c11eba6e773eabe88b00586eb3" in s
    assert "compose.ps1\" stop" in s and " down" not in s.replace("shut down", "")


def test_the_harness_new_topic_names_are_scratch_p6_names_and_the_run_ids_p7k():
    s = harness()
    assert '"p6.p7k-$Tag.$name.triggers"' in s and '"p7k-$Tag-$name"' in s


def test_the_harness_parses_in_windows_powershell():
    import shutil
    import subprocess
    ps = shutil.which("powershell")
    if not ps:
        pytest.skip("no Windows PowerShell")
    cmd = "$e=$null;$t=$null;[void][System.Management.Automation.Language.Parser]::ParseFile('%s',[ref]$t,[ref]$e);$e.Count" % os.path.join(ROOT, "scripts", "p7k.ps1")
    out = subprocess.run([ps, "-NoProfile", "-Command", cmd], capture_output=True, text=True).stdout.strip()
    assert out == "0"
