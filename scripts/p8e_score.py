"""Phase 8e: scoring on the host with the cluster stopped, and the derived 14-day set. Nothing here starts the cluster, nothing is written to HDFS or /seismic.

  p8e_score.py score --sub-root out/export/p8e-k-sub --out-dir out/p8e/k --ids RUN,RUN,... [--aggregate DIR] [--max-procs 3]
        runs the UNMODIFIED course scorer (course-assets-v1/scorer/scorer.py) for every run id on the subset of its day (<sub-root>/<MMDD>/seismic), --uc 1,2,4 and the window
        of that day; at most --max-procs scorer processes at the same time (3 at the most); a result file that already holds a finished valid JSON of the run is not computed
        again; a scorer that fails (exit code, no JSON, wrong run id) is reported and makes the exit code 1, nothing is hidden. With --aggregate DIR the derived 14-day set
        (see below) is scored too, first in the queue, with --uc 1,2,4 --start 2019-07-04T00:00:00Z --end 2019-07-18T00:00:00Z.
  p8e_score.py aggregate --sub-root out/export/p8e-k-sub --out out/p8e/k/agg14
        builds the derived 14-day LIVE set from the per-day live subsets: the Avro rows of the 14 live run ids with run_id relabelled to p8-14d-live and nothing else changed (same
        schema, codec and folder below the table). Before anything is written the 14 live run ids must be in the allowlist (scripts/p8_serve.py) and no candidate_id may occur in more
        than one day; otherwise it stops with exit code 3 and writes nothing (no new ids are invented). No experiment_runs row is written (each day has its own).

Every output about the aggregate carries the label LABEL: "derived from 14 per-day runs, no state across midnight". The output folder must be below out/ of the repository; the tool
only reads the subsets, so the files of /seismic and of HDFS are never touched."""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, HERE)
import p8_serve as sv  # noqa: E402
import p7g_subset as sub  # noqa: E402

LABEL = "derived from 14 per-day runs, no state across midnight"
AGG_ID = "p8-14d-live"
AGG_START, AGG_END = "2019-07-04T00:00:00Z", "2019-07-18T00:00:00Z"
MAX_PROCS = 3
OUT_ROOT = os.path.join(ROOT, "out")             # the derived set is written below this folder only
SCORER = os.path.join("course-assets-v1", "scorer", "scorer.py")
ASSETS = os.path.join("course-assets-v1", "data")
RUN_ID = re.compile(r"^(?:p7-exp1b|p7-exp1c|p8|p8b)-(\d{4})-(live|bounded)$")
SKIP_FOLDERS = ("experiment_runs", "experiment_run_segments")      # no experiment_runs row for the derived set
UCS = "1,2,4"


# ---------------------------------------------------------------------------------------------------- run ids and windows
def day_of(run_id: str) -> str:
    """MMDD of a per-day run id; a UC3 id or anything else is refused (this tool scores the days)."""
    m = RUN_ID.match(run_id)
    if not m:
        raise ValueError(f"{run_id} is not a per-day run id")
    return m.group(1)


def window(mmdd: str) -> tuple[str, str]:
    d = datetime(2019, int(mmdd[:2]), int(mmdd[2:]), tzinfo=timezone.utc)
    return d.strftime("%Y-%m-%dT%H:%M:%SZ"), (d + timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")


def check_ids(ids: list[str], spec: str = sv.EVIDENCE_MAP, uc3: str = sv.UC3_PREFIX) -> list[str]:
    """Every id must be an evidence id of the allowlist of a day: an aborted id ('aborted, ignored') or an unknown one raises ValueError."""
    allow = set(sv.allowlist(spec, uc3))
    bad = []
    for r in ids:
        kind = sv.classify_id(r, allow)
        if kind != "evidence":
            bad.append(f"{r} ({'aborted, ignored' if kind == 'aborted' else 'UNKNOWN' if kind == 'unknown' else 'not an evidence id'})")
        else:
            day_of(r)
    if bad:
        raise ValueError("not scored: " + "; ".join(bad))
    return ids


def scorer_command(py: str, export: str, run_id: str, start: str, end: str, ucs: str = UCS) -> list[str]:
    return [py, "-B", SCORER, "--export", export, "--assets", ASSETS, "--run-id", run_id, "--uc", ucs, "--start", start, "--end", end]


def valid_result(path: str, run_id: str, start: str, end: str) -> bool:
    """A finished valid JSON of the run: parses, same run id and window, and holds the UC1, UC2 and UC4 sections."""
    try:
        with open(path, encoding="utf-8") as f:
            d = json.load(f)
    except (OSError, ValueError):
        return False
    return isinstance(d, dict) and d.get("run_id") == run_id and d.get("window") == [start, end] and all(k in d for k in ("uc1", "uc2", "uc4"))


# ---------------------------------------------------------------------------------------------------- the pool (at most MAX_PROCS at the same time)
def run_pool(jobs: list[dict], start, max_procs: int = MAX_PROCS, poll: float = 0.5, sleep=time.sleep, clock=time.time, on_done=None) -> list[dict]:
    """jobs: dicts with 'name'. start(job) returns an object with poll() (None while running, else the exit code). Never more than max_procs running; the results are
    the jobs with 'rc' set. max_procs above MAX_PROCS is refused. Every job gets its own 'seconds' (start of that job until the poll that saw its end) and on_done(job) is called
    at that moment, so a short job is finalized while a long one still runs."""
    if not 1 <= max_procs <= MAX_PROCS:
        raise ValueError(f"at most {MAX_PROCS} scorer processes at a time")
    queue = list(jobs)
    running: list[tuple[dict, object]] = []
    done = []
    while queue or running:
        while queue and len(running) < max_procs:
            j = queue.pop(0)
            j["t_start"] = clock()
            running.append((j, start(j)))
        still = []
        for j, p in running:
            rc = p.poll()
            if rc is None:
                still.append((j, p))
            else:
                j["rc"] = rc
                j["seconds"] = round(clock() - j["t_start"])
                if on_done:
                    on_done(j)
                done.append(j)
        running = still
        if running:
            sleep(poll)
    return done


# ---------------------------------------------------------------------------------------------------- score
def finish_job(job: dict) -> dict:
    """After the process has ended: the raw stdout becomes the result file only if it is a valid JSON of the run (newlines as '\\n', as the 7g files)."""
    tmp, final = job["tmp"], job["out"]
    ok = False
    if job["rc"] == 0 and os.path.exists(tmp):
        with open(tmp, "rb") as f:
            raw = f.read().replace(b"\r\n", b"\n")
        with open(tmp, "wb") as f:
            f.write(raw)
        if valid_result(tmp, job["run_id"], job["start"], job["end"]):
            os.replace(tmp, final)
            ok = True
    if not ok and os.path.exists(tmp):          # the raw output of a failed scorer is no result: kept as .failed (stderr in the _err file)
        os.replace(tmp, final + ".failed")
    job["status"] = "scored" if ok else f"FAILED (exit {job['rc']}, no valid JSON of {job['run_id']}; see {job['err']})"
    return job


def build_jobs(sub_root: str, out_dir: str, ids: list[str], aggregate: str | None, py: str) -> tuple[list[dict], list[dict]]:
    """(jobs to run, jobs skipped because a finished valid JSON exists). The aggregate comes first."""
    todo, skipped = [], []
    specs = []
    if aggregate:
        specs.append((AGG_ID, os.path.abspath(os.path.join(aggregate, "seismic")), AGG_START, AGG_END, True))
    for r in ids:
        m = day_of(r)
        s, e = window(m)
        specs.append((r, os.path.abspath(os.path.join(sub_root, m, "seismic")), s, e, False))
    for run_id, export, s, e, derived in specs:
        out = os.path.join(out_dir, f"scorer_{run_id}.json")
        job = {"name": run_id, "run_id": run_id, "export": export, "start": s, "end": e, "out": out, "tmp": out + ".tmp", "derived": derived,
               "err": os.path.join(out_dir, f"scorer_{run_id}_err.txt"), "cmd": scorer_command(py, export, run_id, s, e)}
        if valid_result(out, run_id, s, e):
            job["status"] = "skipped (a finished valid JSON exists)"
            skipped.append(job)
        else:
            todo.append(job)
    return todo, skipped


def launch(job: dict):
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    out, err = open(job["tmp"], "wb"), open(job["err"], "wb")
    p = subprocess.Popen(job["cmd"], cwd=ROOT, stdout=out, stderr=err, env=env)
    p._files = (out, err)           # closed when it ends
    return p


class _Watch:
    def __init__(self, p):
        self.p = p

    def poll(self):
        rc = self.p.poll()
        if rc is not None:
            for f in getattr(self.p, "_files", ()):
                f.close()
        return rc


def say(job: dict) -> str:
    tag = f"[{LABEL}] " if job.get("derived") else ""
    return f"{tag}scorer {job['run_id']}: {job['status']}" + (f" in {job['seconds']} s" if "seconds" in job else "")


def cmd_score(a) -> int:
    ids = check_ids([r for r in a.ids.split(",") if r], a.map, a.uc3) if a.ids else []
    os.makedirs(a.out_dir, exist_ok=True)
    py = a.python or sys.executable
    todo, skipped = build_jobs(a.sub_root, a.out_dir, ids, a.aggregate, py)
    for j in skipped:
        print(say(j), flush=True)
    for j in todo:
        if not os.path.isdir(j["export"]):
            print(f"{say({**j, 'status': 'FAILED (subset ' + j['export'] + ' does not exist)'})}", flush=True)
            return 1

    def start(job):
        print(f"{'[' + LABEL + '] ' if job['derived'] else ''}scorer {job['run_id']} started (--uc {UCS}, window {job['start']} .. {job['end']})", flush=True)
        return _Watch(launch(job))

    failed = 0

    def finalize(j):                    # called when this job has ended: its result file and its own duration, not the end of the pool
        nonlocal failed
        finish_job(j)
        print(say(j), flush=True)
        failed += 0 if j["status"] == "scored" else 1

    results = run_pool(todo, start, a.max_procs, on_done=finalize)           # more than 3 is refused
    print(json.dumps({"scored": len(results) - failed, "skipped": len(skipped), "failed": failed}), flush=True)
    return 1 if failed else 0


# ---------------------------------------------------------------------------------------------------- aggregate
def live_files(sub_root: str, mmdd: str, live_id: str) -> list[str]:
    """The files of the live run id in the subset of a day, without experiment_runs / experiment_run_segments (no experiment_runs row for the derived set)."""
    base = os.path.join(sub_root, mmdd, "seismic")
    out = []
    for d, _dirs, names in os.walk(base):
        rel = os.path.relpath(d, base).split(os.sep)
        if any(x in SKIP_FOLDERS for x in rel):
            continue
        out += [os.path.join(d, n) for n in names if sub.is_run_file(n, live_id) and n.endswith(".avro")]
    return sorted(out)


def read_avro(path: str):
    import fastavro
    with open(path, "rb") as fh:
        r = fastavro.reader(fh)
        return r.writer_schema, r.metadata.get("avro.codec", "null"), list(r)


def table_of(path: str, base: str) -> str:
    """The table folder of a file: the first path part below live/ or side/ (triggers_avro, candidates_avro, ...)."""
    rel = os.path.relpath(path, base).split(os.sep)
    return rel[1]


def check_candidates(by_day: dict[str, set[str]]) -> dict[str, list[str]]:
    """candidate_id -> the days it occurs in, for the ones in more than one day."""
    seen: dict[str, list[str]] = {}
    for day, ids in by_day.items():
        for c in ids:
            seen.setdefault(c, []).append(day)
    return {c: sorted(d) for c, d in seen.items() if len(d) > 1}


def cmd_aggregate(a) -> int:
    out = os.path.abspath(a.out)
    if not out.startswith(os.path.abspath(OUT_ROOT) + os.sep):
        print(f"[{LABEL}] the output folder must be below out/ of the repository: {out}")
        return 2
    if os.path.exists(out):
        print(f"[{LABEL}] {out} exists: use a new folder")
        return 2
    days = sv.resolve(a.map)
    live = {m: ids[0] for m, ids in days.items()}
    try:
        check_ids(list(live.values()), a.map, a.uc3)
    except ValueError as e:
        print(f"[{LABEL}] STOPPED: {e}")
        return 3
    files = {m: live_files(a.sub_root, m, r) for m, r in live.items()}
    empty = [m for m, f in files.items() if not f]
    if empty:
        print(f"[{LABEL}] STOPPED: no live files in the subsets of {empty}")
        return 3
    # pass 1: read, check the run id of every row and the candidate ids of every day (nothing is written before the checks are done)
    data, rows, cand = {}, {}, {m: set() for m in live}
    for m, fl in files.items():
        for f in fl:
            schema, codec, recs = read_avro(f)
            if any(r.get("run_id") != live[m] for r in recs):
                print(f"[{LABEL}] STOPPED: {f} holds a row of another run id than {live[m]}")
                return 3
            data[f] = (schema, codec, recs)
            t = table_of(f, os.path.join(a.sub_root, m, "seismic"))
            rows.setdefault(t, {}).setdefault(m, 0)
            rows[t][m] += len(recs)
            if t == "candidates_avro":
                cand[m] |= {r["candidate_id"] for r in recs}
    dup = check_candidates(cand)
    if dup:
        print(f"[{LABEL}] STOPPED: {len(dup)} candidate_id values occur in more than one day (nothing written, no new ids invented); first: "
              + json.dumps(dict(sorted(dup.items())[:5])))
        return 3
    # pass 2: write the relabelled copies (run_id only), then read them back and compare
    import fastavro
    written = {}
    for m, fl in files.items():
        base = os.path.join(a.sub_root, m, "seismic")
        for f in fl:
            schema, codec, recs = data[f]
            rel = os.path.relpath(os.path.dirname(f), base)
            name = os.path.basename(f).replace(f"part-{live[m]}", f"part-{AGG_ID}-{m}", 1)
            target = os.path.join(out, "seismic", rel, name)
            os.makedirs(os.path.dirname(target), exist_ok=True)
            new = [{**r, "run_id": AGG_ID} for r in recs]
            with open(target, "wb") as fh:
                fastavro.writer(fh, schema, new, codec=codec)
            _s, _c, back = read_avro(target)
            if back != new or any({**b, "run_id": live[m]} != r for b, r in zip(back, recs)):
                print(f"[{LABEL}] STOPPED: {target} differs from its source after the relabelling")
                return 3
            t = table_of(f, base)
            written.setdefault(t, 0)
            written[t] += len(back)
    totals = {t: sum(v.values()) for t, v in rows.items()}
    if totals != written:
        print(f"[{LABEL}] STOPPED: row counts differ (input {totals}, output {written})")
        return 3
    manifest = {"label": LABEL, "run_id": AGG_ID, "window": [AGG_START, AGG_END], "live_run_ids": live, "rows_per_table_per_day": rows, "rows_per_table": totals,
                "files": sum(len(f) for f in files.values()), "experiment_runs_row": "none written (each day has its own row)", "hdfs": "not touched, local files only",
                "candidate_ids": sum(len(v) for v in cand.values()), "candidate_ids_in_more_than_one_day": 0}
    with open(os.path.join(out, "aggregate_manifest.json"), "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=1)
        f.write("\n")
    print(f"[{LABEL}] {AGG_ID}: {manifest['files']} files, rows per table {json.dumps(totals)}, {manifest['candidate_ids']} candidate ids, none in more than one day", flush=True)
    print(f"[{LABEL}] no experiment_runs row is written (each day has its own); nothing is written to HDFS", flush=True)
    return 0


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    s = ap.add_subparsers(dest="cmd", required=True)
    for name in ("score", "aggregate"):
        q = s.add_parser(name)
        q.add_argument("--sub-root", required=True)
        q.add_argument("--map", default=sv.EVIDENCE_MAP)
        q.add_argument("--uc3", default=sv.UC3_PREFIX)
    q = s.choices["score"]
    q.add_argument("--out-dir", required=True)
    q.add_argument("--ids", default="")
    q.add_argument("--aggregate", default=None)
    q.add_argument("--max-procs", type=int, default=MAX_PROCS)
    q.add_argument("--python", default=None)
    s.choices["aggregate"].add_argument("--out", required=True)
    a = ap.parse_args(argv[1:])
    try:
        return cmd_score(a) if a.cmd == "score" else cmd_aggregate(a)
    except ValueError as e:
        print(f"STOPPED: {e}")
        return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv))
