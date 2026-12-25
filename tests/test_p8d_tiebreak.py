"""Phase 8d5, the tiebreak waveform producer and the rerun of a whole day (B3 tag h: the course producer stopped on 2019-07-15 with a TypeError, 14 duplicate chunk starts
of CI.CLC..HHZ). The course file is a read-only asset: the wrapper (src/replay/waveform_tiebreak.py) only replaces the `heapq` name of the imported module. No cluster.

Host tests run the REAL course `main()` on synthetic chunks (the ObsPy reader is replaced) into the course sink's file mode. The two whole days of real data are checked
offline in the Linux replay image (src/replay/check_tiebreak.py, hash sink, no Kafka); that test is skipped where Docker, the image or the data are missing."""
import importlib.util
import json
import os
import shutil
import subprocess
import sys

import pytest

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "scripts"))
import p8_plan as pl  # noqa: E402
_spec = importlib.util.spec_from_file_location("waveform_tiebreak_under_test", os.path.join(ROOT, "src", "replay", "waveform_tiebreak.py"))      # by path: another test may have put the
tb = importlib.util.module_from_spec(_spec)                                                                                                  # course module named replay in sys.modules
_spec.loader.exec_module(tb)

PRODUCERS = os.path.join(ROOT, "course-assets-v1", "producers")
H = 3_600_000
T0 = 1_563_148_800_000          # 2019-07-15T00:00:00Z


def load_course_module():
    """A fresh copy of the course waveform producer (so that install() never leaks into another test). The course `replay` module is put in place for the import only: the
    project has its own package named replay."""
    saved_path, saved_mod = list(sys.path), sys.modules.pop("replay", None)
    sys.path.insert(0, PRODUCERS)
    try:
        spec = importlib.util.spec_from_file_location("course_waveform_producer_under_test", os.path.join(PRODUCERS, "waveform_producer.py"))
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    finally:
        sys.path[:] = saved_path
        sys.modules.pop("replay", None)
        if saved_mod is not None:
            sys.modules["replay"] = saved_mod
    return mod


def chunk(seed, start, tag=0):
    return {"seed_id": seed, "start_event_ms": start, "sampling_rate": 100.0, "samples": [tag] * 200}


class FakeHelpers:
    """Stands for seismohelpers.miniseed_to_chunks: the chunks of the station of the file, per hour, 2 s grid; `dups` = starts that the file has twice."""

    def __init__(self, stations, dups=()):
        self.stations, self.dups = stations, set(dups)

    def miniseed_to_chunks(self, path, start_ms, end_ms):
        seed = os.path.basename(path).replace(".ms", "")
        out = []
        for s in range(start_ms, end_ms, 2000):
            out.append(chunk(seed, s))
            if (seed, s) in self.dups:
                out.append(chunk(seed, s, tag=1))      # the same start again, other samples
        return out


def run_producer(tmp_path, name, stations, dups=(), tiebreak=False, jitter=0.0, seed=0, hours=2):
    for sub in ("data", "files"):
        os.makedirs(tmp_path / sub, exist_ok=True)
    with open(tmp_path / "data" / "stations.csv", "w", newline="") as f:
        f.write("seed_id,station,dev_tier\n" + "".join(f"{s},{s.split('.')[1]},yes\n" for s in stations))
    with open(tmp_path / "data" / "manifest.csv", "w", newline="") as f:
        f.write("seed_id,date,status,s3_key\n" + "".join(f"{s},2019-07-15,ok,{s}.ms\n" for s in stations))
    for s in stations:
        (tmp_path / "files" / f"{s}.ms").write_bytes(b"")
    mod = load_course_module()
    mod.sh = FakeHelpers(stations, dups)
    if tiebreak:
        tb.install(mod)
    out, log = tmp_path / f"{name}.jsonl", tmp_path / f"{name}_log.jsonl"
    argv = ["--stations", "all", "--start", "2019-07-15T00:00:00Z", "--end", f"2019-07-15T0{hours}:00:00Z", "--speed", "max", "--wall-zero", "1", "--assets", str(tmp_path / "data"),
            "--data-dir", str(tmp_path / "files"), "--out", str(out), "--log", str(log), "--jitter", str(jitter), "--seed", str(seed)]
    old = sys.argv
    sys.argv = ["waveform_producer.py", *argv]
    try:
        mod.main()
    finally:
        sys.argv = old
    return out.read_bytes()


STATIONS = [f"CI.S{i:02d}..HHZ" for i in range(6)]


def test_the_course_producer_stops_on_a_tie_of_two_chunks_and_the_tiebreak_producer_sends_both(tmp_path):
    dup = (STATIONS[2], T0 + 2000 * 5)
    with pytest.raises(TypeError, match="dict"):
        run_producer(tmp_path / "c", "c", STATIONS, dups=[dup], hours=1)
    raw = run_producer(tmp_path / "t", "t", STATIONS, dups=[dup], tiebreak=True, hours=1)
    rows = [json.loads(x) for x in raw.splitlines()]
    mine = [r for r in rows if r.get("_key") == dup[0] and r.get("start_event_ms") == dup[1]]
    assert len(mine) == 2 and [r["samples"][0] for r in mine] == [0, 1]                        # both sent, in the order of the file
    chunks = [r for r in rows if r.get("type") != "heartbeat"]
    assert len(chunks) == len(STATIONS) * 1800 + 1                                               # 1 h of 2 s chunks per station, plus the duplicate
    assert len([r for r in rows if r.get("type") == "heartbeat"]) == 12 * 3600


def test_the_tiebreak_producer_is_deterministic_and_keeps_the_order_of_equal_chunks(tmp_path):
    dups = [(STATIONS[0], T0 + 2000 * k) for k in (3, 4, 5, 6)] + [(STATIONS[3], T0 + 2000 * 4)]
    outs = []
    for i in range(2):
        (tmp_path / str(i)).mkdir()
        outs.append(run_producer(tmp_path / str(i), "x", STATIONS, dups=dups, tiebreak=True, jitter=1.5, seed=9, hours=1))
    assert outs[0] == outs[1]


@pytest.mark.parametrize("jitter,seed", [(0.0, 0), (3.0, 7)])
def test_without_ties_the_tiebreak_producer_writes_exactly_the_bytes_of_the_course_producer(tmp_path, jitter, seed):
    outs = []
    for name, tiebreak in (("course", False), ("tiebreak", True)):
        (tmp_path / name).mkdir()
        outs.append(run_producer(tmp_path / name, name, STATIONS, tiebreak=tiebreak, jitter=jitter, seed=seed, hours=2))
    assert outs[0] == outs[1] and len(outs[0].splitlines()) >= len(STATIONS) * 3600 + 12 * 7200      # with a jitter the last chunks end after the day: a few more heartbeats
    if jitter == 0.0:
        assert len(outs[0].splitlines()) == len(STATIONS) * 3600 + 12 * 7200


def test_the_adapter_hides_the_counter_from_the_course_code():
    q = tb.TiebreakHeapq()
    heap = []
    a, b = chunk("S", 1000, 1), chunk("S", 1000, 2)
    q.heappush(heap, (5000, 1000, "S", a))
    q.heappush(heap, (5000, 1000, "S", b))
    q.heappush(heap, (4000, 9000, "S", chunk("S", 9000)))
    assert heap[0][0] == 4000 and len(heap[0]) == 5                                              # the counter is the element before the dict
    out = [q.heappop(heap) for _ in range(3)]
    assert [len(x) for x in out] == [4, 4, 4] and out[0][0] == 4000 and out[1][3] is a and out[2][3] is b


def test_install_refuses_a_module_without_the_heapq_name_and_leaves_the_course_file_alone():
    with pytest.raises(RuntimeError):
        tb.install(type("M", (), {}))
    src = open(os.path.join(PRODUCERS, "waveform_producer.py"), encoding="utf-8").read()
    assert "tiebreak" not in src.lower()


def test_run_producer_takes_the_flag_for_the_waveform_producer_only():
    src = open(os.path.join(ROOT, "src", "replay", "run_producer.py"), encoding="utf-8").read()
    assert '"--tiebreak" in rest' in src and 'if kind != "waveform"' in src and "waveform_tiebreak.install(producer)" in src
    assert "producer.TOPIC = topic" in src and src.index("waveform_tiebreak.install") < src.index("producer.main()")      # the topic guard and the scratch refusal are untouched
    assert 'topic.startswith(("p1.", "p2.", "p3.", "p5.", "p6."))' in src


# ---------------------------------------------------------------------------------------------------------------- plan and driver
STATION_LIST = [f"CI.S{i:02d}..HHZ" for i in range(40)]


def expected(days):
    return {"stations": STATION_LIST, "days": {d: {"files": {s: 80_990 + i for i, s in enumerate(STATION_LIST)}, "gaps": []} for d in days}}


def plan(days=("2019-07-15", "2019-07-16"), rerun="", tiebreak=""):
    p = pl.block_plan(list(days), "i", expected(days))
    if rerun:
        p = pl.apply_rerun(p, rerun, "i")
    if tiebreak:
        p = pl.apply_tiebreak(p, tiebreak)
    return p


def test_a_day_can_be_rerun_whole_with_a_new_prefix_on_the_fresh_topics_of_the_tag():
    p = plan(rerun="2019-07-15=full:p8b-", tiebreak="2019-07-15")
    d = p[0]
    assert d["live_run"] == "p8b-0715-live" and d["bounded_run"] == "p8b-0715-bounded" and d["sessions"] == ["live-0715", "bounded-0715"]
    assert d["wave_topic"] == "p6.p7g-i-0715.waveform.chunks" and d["bounded_triggers"] == "p6.p7g-i-0715.bounded.triggers"       # fresh topics of this block's tag
    assert d["full_rerun"] == {"prefix": "p8b-"} and "rerun" not in d and d["tiebreak"] is True
    assert p[1]["live_run"] == "p8-0716-live" and "tiebreak" not in p[1] and "full_rerun" not in p[1]
    lines = pl.format_plan(p, "i")
    assert lines[0].startswith("block tag i: 2 days, 4 sessions")
    assert any("RERUN of the whole day" in ln and "p8b-0715-live" in ln for ln in lines) and any("TIEBREAK" in ln for ln in lines)
    assert sum("TIEBREAK" in ln for ln in lines) == 1


def test_only_the_day_with_duplicate_chunks_may_select_the_tiebreak_producer():
    assert pl.TIEBREAK_DAYS == ("2019-07-15",)
    for bad in ("2019-07-14", "2019-07-16", "2019-07-15,2019-07-16"):
        with pytest.raises(ValueError):
            plan(tiebreak=bad)
    with pytest.raises(ValueError):                                       # not a day of the block
        plan(days=("2019-07-16",), tiebreak="2019-07-15")
    assert "tiebreak" not in plan()[0]                                    # the default for every day is the course producer
    assert not any("tiebreak" in x for x in plan(days=("2019-07-14", "2019-07-15", "2019-07-16"), tiebreak="2019-07-15") if x["day"] != "2019-07-15")


def test_a_bounded_rerun_has_no_producer_and_refuses_the_tiebreak():
    p = pl.block_plan(["2019-07-15"], "i", expected(["2019-07-15"]))
    p = pl.apply_rerun(p, "2019-07-15=g:p8b-", "i")
    with pytest.raises(ValueError):
        pl.apply_tiebreak(p, "2019-07-15")


@pytest.mark.parametrize("spec", ["2019-07-15=full:p8-", "2019-07-15=full:", "2019-07-17=full:p8b-", "2019-07-15=full"])
def test_a_bad_full_rerun_is_refused(spec):
    with pytest.raises(ValueError):
        plan(rerun=spec)


def test_the_command_line_prints_the_plan_and_refuses_the_tiebreak_on_another_day(tmp_path, capsys):
    exp = tmp_path / "e.json"
    exp.write_text(json.dumps(expected(["2019-07-15", "2019-07-16"])))
    base = ["p8_plan.py", "plan", "--days", "2019-07-15,2019-07-16", "--tag", "i", "--expected", str(exp), "--json"]
    assert pl.main(base + ["--rerun", "2019-07-15=full:p8b-", "--tiebreak", "2019-07-15"]) == 0
    got = json.loads(capsys.readouterr().out)
    assert got[0]["tiebreak"] is True and got[0]["full_rerun"] == {"prefix": "p8b-"} and "tiebreak" not in got[1]
    assert pl.main(base + ["--tiebreak", "2019-07-16"]) == 1


def text(name):
    with open(os.path.join(ROOT, "scripts", name), encoding="utf-8") as f:
        return f.read().replace("\r\n", "\n")


def test_p7g_starts_the_tiebreak_producer_only_with_the_switch_and_for_the_live_session():
    t = text("p7g.ps1")
    assert "[switch]$Tiebreak, [double]$MinFreeGB = 0)" in t                                       # MinFreeGB stays the last parameter
    assert t.count("'--log', \"/out/replay/$($script:waveLog)\", '--tiebreak'") == 1 and t.count("'--tiebreak'") == 1
    default = "'--speed', 'max', '--wall-zero', \"$wallZero\", '--data-dir', '/cache', '--log', \"/out/replay/$($script:waveLog)\"\n"
    assert default in t                                                                             # the default producer line is as it was
    assert t.index("if ($Tiebreak) {") < t.index("'--tiebreak'") < t.index("} else {\n        $pw = Start-Process") < t.index(default)
    assert "if ($Tiebreak -and $Kind -ne 'live')" in t
    assert t.count("run_producer', 'waveform'") == 3 and "run_producer', 'catalog'" in t           # live default, live tiebreak, diag: the catalog producer has no switch


def test_the_driver_passes_the_full_rerun_prefix_and_the_tiebreak_flag_to_the_live_session_only():
    t = text("p8d.ps1")
    assert "[string]$Rerun = '', [string]$Tiebreak = ''" in t and "$rerunArgs += '--tiebreak', $Tiebreak" in t
    assert t.count("$a[[array]::IndexOf($a, '-RunPrefix') + 1] = $p.full_rerun.prefix") == 2           # the dry run and the real session
    assert t.count("if ($kind -eq 'live' -and $p.PSObject.Properties['tiebreak']) { $a += '-Tiebreak' }") == 2
    assert "$_.full_rerun.prefix" in t                                                                # the block diff accepts the new prefix too
    assert "if (-not $isRerun -and -not (Run-Session 'live'" in t                                     # the bounded-only rerun of 8d4 is as it was


def powershell():
    return shutil.which("powershell") or shutil.which("pwsh")


@pytest.mark.skipif(not powershell() or not os.path.exists(os.path.join(ROOT, ".venv", "Scripts", "python.exe")), reason="needs PowerShell and the project venv")
def test_the_dry_run_of_a_full_day_rerun_selects_the_tiebreak_for_that_day_only(tmp_path):
    days = ["2019-07-14", "2019-07-15", "2019-07-16"]
    exp = tmp_path / "e.json"
    exp.write_text(json.dumps(expected(days)))
    man = tmp_path / "m.json"
    man.write_text(json.dumps({"files": [{"file": f"X{s}{2019195 + i}.ms", "seed_id": s, "ok": True} for i in range(3) for s in STATION_LIST]}))
    r = subprocess.run([powershell(), "-NoProfile", "-File", os.path.join(ROOT, "scripts", "p8d.ps1"), "-Days", ",".join(days), "-Tag", "t", "-ExpectedHead", "abcdef0",
                        "-Expected", str(exp), "-Manifest", str(man), "-PrevListingFile", "out/p7g/prev.txt", "-MinFreeGB", "4", "-Rerun", "2019-07-15=full:p8b-",
                        "-Tiebreak", "2019-07-15", "-DryRun"], capture_output=True, text=True, timeout=120, cwd=ROOT)
    assert r.returncode == 0, r.stdout + r.stderr
    s = [ln.strip() for ln in r.stdout.splitlines() if "scripts\\p7g.ps1" in ln]
    assert len(s) == 6
    by = {(x.split("-Kind ")[1].split()[0], x.split("-Day ")[1].split()[0]): x for x in s}
    live15, bounded15 = by[("live", "2019-07-15")], by[("bounded", "2019-07-15")]
    assert "-RunPrefix p8b- " in live15 and "-Tiebreak" in live15 and "-ExpectedMessages " in live15 and "-TopicTag" not in live15
    assert "-RunPrefix p8b- " in bounded15 and "-Tiebreak" not in bounded15 and "-TopicTag" not in bounded15
    for k, x in by.items():
        if k[1] != "2019-07-15":
            assert "-Tiebreak" not in x and "-RunPrefix p8- " in x, x
    assert r.stdout.count("TIEBREAK") == 1
    bad = subprocess.run([powershell(), "-NoProfile", "-File", os.path.join(ROOT, "scripts", "p8d.ps1"), "-Days", ",".join(days), "-Tag", "t", "-ExpectedHead", "abcdef0",
                          "-Expected", str(exp), "-Manifest", str(man), "-Tiebreak", "2019-07-16", "-DryRun"], capture_output=True, text=True, timeout=120, cwd=ROOT)
    assert bad.returncode == 2 and "plan failed" in bad.stdout


# ---------------------------------------------------------------------------------------------------------------- the real days, offline, in the replay image
def docker():
    d = shutil.which("docker")
    if d:
        return d
    p = os.path.join(os.environ.get("LOCALAPPDATA", ""), "Programs", "DockerDesktop", "resources", "bin", "docker.exe")
    return p if os.path.exists(p) else None


def image_ready():
    d = docker()
    if not d or not os.path.isdir(os.path.join(ROOT, "data", "waveforms")):
        return False
    try:
        return subprocess.run([d, "image", "inspect", "seismic-replay:1"], capture_output=True, timeout=60).returncode == 0
    except Exception:
        return False


def offline(day, mode):
    cmd = [docker(), "run", "--rm", "--memory", "1g", "-v", f"{ROOT}/course-assets-v1:/assets:ro", "-v", f"{ROOT}/data/waveforms:/cache:ro", "-v", f"{ROOT}/src:/work/src:ro",
           "seismic-replay:1", "python", "/work/src/replay/check_tiebreak.py", "--day", day, "--mode", mode]
    return subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)


def day_files(doy):
    """Number of waveform files of one day (file names end in _<year><day of year>.ms) in data/waveforms."""
    d = os.path.join(ROOT, "data", "waveforms")
    return sum(1 for f in os.listdir(d) if f.endswith(f"_{doy}.ms")) if os.path.isdir(d) else 0


@pytest.mark.skipif(not image_ready(), reason="needs Docker, the image seismic-replay:1 and data/waveforms (ObsPy runs only in the Linux image)")
@pytest.mark.skipif(day_files("2019195") < 39 or day_files("2019196") < 40,
                    reason="needs the 40-station waveform files of 2019-07-14 (39 files, CI.CLC..HHZ is a gap) and 2019-07-15 (40 files) "
                           "in data/waveforms: .\\scripts\\fetch-waveforms.ps1 -Dates 2019-07-14,2019-07-15 -Stations all")
def test_real_days_offline_07_14_is_identical_to_the_course_producer_and_07_15_sends_every_duplicate():
    procs = {k: offline(*k) for k in (("2019-07-14", "course"), ("2019-07-14", "tiebreak"), ("2019-07-15", "tiebreak"))}
    res = {}
    for k, p in procs.items():
        out, err = p.communicate(timeout=3000)
        assert p.returncode == 0, (k, err[-1500:])
        res[k] = json.loads(out.strip().splitlines()[-1])
    c, t = res[("2019-07-14", "course")], res[("2019-07-14", "tiebreak")]
    assert c["messages"] == 4_189_724 and c["error"] is None and c["duplicate_chunk_pairs"] == 0                  # 39 files (CI.CLC..HHZ is a gap that day)
    assert (t["messages"], t["chunks"], t["heartbeats"], t["sha256"]) == (c["messages"], c["chunks"], c["heartbeats"], c["sha256"])      # key, value, timestamp, partition, order
    d = res[("2019-07-15", "tiebreak")]
    assert d["messages"] == 4_204_448 and d["error"] is None and d["duplicate_chunk_pairs"] == 14 and d["heartbeats"] == 12 * 86_400
