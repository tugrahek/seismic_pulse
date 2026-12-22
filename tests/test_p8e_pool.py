"""Phase 8f: p8e_score.py finalizes every result file and takes its duration when THAT job ends, not when the pool ends (fake jobs and a real stub scorer; no cluster)."""
import os
import sys

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "scripts"))
import p8e_score as sc  # noqa: E402


class Clock:
    def __init__(self):
        self.t = 100.0

    def __call__(self):
        return self.t

    def sleep(self, s):
        self.t += s


class Proc:
    """Ends after `after` seconds of the fake clock."""

    def __init__(self, clock, after, rc=0):
        self.clock, self.end, self.rc = clock, clock() + after, rc

    def poll(self):
        return self.rc if self.clock() >= self.end else None


def test_a_short_job_is_finalized_while_a_long_one_still_runs_and_each_has_its_own_duration():
    clk = Clock()
    length = {"short": 5, "long": 60, "mid": 20}
    events = []

    def on_done(j):
        events.append((j["name"], j["seconds"], clk(), sorted(n for n, _ in running_now(j))))

    live = {}

    def start(j):
        p = Proc(clk, length[j["name"]])
        live[j["name"]] = p
        return p

    def running_now(_j):
        return [(n, p) for n, p in live.items() if p.poll() is None]

    done = sc.run_pool([{"name": n} for n in ("long", "short", "mid")], start, poll=1.0, sleep=clk.sleep, clock=clk, on_done=on_done)
    assert [e[0] for e in events] == ["short", "mid", "long"]                       # in the order they end, not the order they started
    secs = {e[0]: e[1] for e in events}
    assert secs == {"short": 5, "mid": 20, "long": 60}                              # its own duration, not the time to the end of the pool
    assert events[0][2] < events[2][2] and events[0][3] == ["long", "mid"]          # the short one was reported while the other two were still running
    assert len(done) == 3 and all("seconds" in j for j in done)


def test_a_failure_is_finalized_at_once_and_still_reported():
    clk = Clock()
    seen = []
    done = sc.run_pool([{"name": "bad"}, {"name": "good"}], lambda j: Proc(clk, 3 if j["name"] == "bad" else 30, rc=1 if j["name"] == "bad" else 0),
                       poll=1.0, sleep=clk.sleep, clock=clk, on_done=lambda j: seen.append((j["name"], j["rc"], j["seconds"])))
    assert seen == [("bad", 1, 3), ("good", 0, 30)]
    assert [j["name"] for j in done if j["rc"] != 0] == ["bad"]


def test_without_a_callback_the_pool_still_returns_every_job_with_its_duration():
    clk = Clock()
    done = sc.run_pool([{"name": "a"}], lambda j: Proc(clk, 4), poll=1.0, sleep=clk.sleep, clock=clk)
    assert done[0]["rc"] == 0 and done[0]["seconds"] == 4


STUB = """import json, os, sys, time
a = sys.argv
run = a[a.index('--run-id') + 1]
res = os.environ['P8E_STUB_RES']
if run.endswith('0716-live'):                 # the long job: waits (at most 30 s) until the result file of the short one is final
    t = time.time()
    while not os.path.exists(os.path.join(res, 'scorer_p8-0717-live.json')) and time.time() - t < 30:
        time.sleep(0.2)
    seen = os.path.exists(os.path.join(res, 'scorer_p8-0717-live.json'))
    if not seen:
        sys.exit(3)
if run.endswith('0715-live'):
    sys.exit(1)
print(json.dumps({'run_id': run, 'window': [a[a.index('--start') + 1], a[a.index('--end') + 1]], 'uc1': {}, 'uc2': {}, 'uc4': {}}))
"""


def test_end_to_end_the_result_of_a_short_scorer_is_final_before_the_long_scorer_ends(tmp_path, monkeypatch, capsys):
    stub = tmp_path / "stub_scorer.py"
    stub.write_text(STUB, encoding="utf-8")
    res = tmp_path / "res"
    monkeypatch.setenv("P8E_STUB_RES", str(res))
    monkeypatch.setattr(sc, "SCORER", str(stub))
    for m in ("0715", "0716", "0717"):
        os.makedirs(tmp_path / "sub" / m / "seismic")
    rc = sc.main(["p8e_score.py", "score", "--sub-root", str(tmp_path / "sub"), "--out-dir", str(res), "--ids", "p8-0716-live,p8-0717-live,p8b-0715-live",
                  "--python", sys.executable])
    out = capsys.readouterr().out
    assert rc == 1                                                                   # the failed one is reported
    assert "scorer p8-0717-live: scored in" in out and "scorer p8-0716-live: scored in" in out     # the long one only passes if the short result was already final
    assert "scorer p8b-0715-live: FAILED (exit 1" in out and '"failed": 1' in out
    assert out.index("scorer p8-0717-live: scored") < out.index("scorer p8-0716-live: scored")       # reported in the order they end
    assert not list(res.glob("*.tmp")) or all(p.name.endswith("_err.txt") for p in res.glob("*.tmp"))
    assert not (res / "scorer_p8b-0715-live.json").exists()
