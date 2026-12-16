"""Phase 7c sampler (host): every 4 s one `docker stats` of all containers and, with --detail, one read-only `docker exec` into the UC1
container (cgroup memory files, /proc/<pid>/status and smaps_rollup of every process, du of /tmp). One JSON line per sample; it ends when
the marker file appears or after --max-seconds. Each read is a one-shot command: no handle is held on the container.

  python -B scripts/p7c_sample.py --out out/p7c/x.jsonl --marker out/p7c/x.stop [--detail seismic-uc1-p7c-x]"""
import argparse
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone

sys.dont_write_bytecode = True

# runs inside the container with sh; fields are split on the host. No double quotes: the text goes through the Windows command line.
DETAIL = r"""
echo ---current; cat /sys/fs/cgroup/memory.current
echo ---stat; cat /sys/fs/cgroup/memory.stat
echo ---proc
for d in /proc/[0-9]*; do
  [ -r $d/smaps_rollup ] || continue
  c=$(tr '\000' ' ' < $d/cmdline 2>/dev/null)
  [ -n "$c" ] || continue
  r=0; p=0; a=0
  while read -r k v u; do [ $k = VmRSS: ] && r=$v; [ $k = RssAnon: ] && a=$v; done < $d/status
  while read -r k v u; do [ $k = Pss: ] && p=$v; done < $d/smaps_rollup 2>/dev/null
  echo ${d#/proc/}@$r@$p@$a@$(echo $c | cut -c1-200)
done
echo ---tmp; du -sk /tmp 2>/dev/null; du -sk /tmp/* 2>/dev/null; du -sk /tmp/*/* 2>/dev/null
"""


def mib(text: str) -> float:
    for unit, factor in (("GiB", 1024.0), ("MiB", 1.0), ("KiB", 1 / 1024), ("B", 1 / 1024 / 1024)):
        if text.endswith(unit):
            return float(text[: -len(unit)]) * factor
    raise ValueError(f"unknown memory text: {text!r}")


def parse_stats(text: str) -> dict:
    """'name,usage / limit' lines -> {name: MiB}."""
    out = {}
    for line in text.splitlines():
        if "," in line:
            name, usage = line.split(",", 1)
            out[name] = round(mib(usage.split("/")[0].strip()), 1)
    return out


def process_kind(cmd: str) -> str:
    if "java" in cmd.split(" ")[0] or cmd.startswith("/opt/java"):
        return "jvm"
    if "pyspark.daemon" in cmd or "pyspark.worker" in cmd or "transform_with_state" in cmd or "pyspark/worker" in cmd:
        return "python_worker"
    if "/work/src/jobs/" in cmd:
        return "python_driver"
    return "other"


def parse_detail(text: str) -> dict:
    """The sections of the in-container script -> {current, stat, procs, tmp_kb}; memory in bytes (current, stat) and KiB (procs, tmp)."""
    section, out = None, {"current": None, "stat": {}, "procs": [], "tmp_kb": {}}
    for line in text.splitlines():
        if line.startswith("---"):
            section = line[3:]
        elif section == "current" and line.strip():
            out["current"] = int(line)
        elif section == "stat":
            k, _, v = line.partition(" ")
            if k in ("anon", "file", "shmem", "inactive_file", "active_file", "inactive_anon", "active_anon", "kernel", "slab", "sock", "kernel_stack", "pagetables", "file_mapped"):
                out["stat"][k] = int(v)
        elif section == "proc" and line.count("@") >= 4:
            pid, rss, pss, anon, cmd = line.split("@", 4)
            kind = process_kind(cmd)
            if kind != "other":
                out["procs"].append({"pid": int(pid), "kind": kind, "rss_kb": int(rss), "pss_kb": int(pss), "anon_kb": int(anon), "cmd": cmd[:80]})
        elif section == "tmp" and "\t" in line:
            kb, path = line.split("\t", 1)
            out["tmp_kb"][path] = int(kb)
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", required=True)
    ap.add_argument("--marker", required=True)
    ap.add_argument("--detail", help="name of the container to read inside")
    ap.add_argument("--interval", type=float, default=4.0)
    ap.add_argument("--max-seconds", type=int, default=3600)
    a = ap.parse_args()
    end = time.time() + a.max_seconds
    due = time.time()
    with open(a.out, "a", encoding="utf-8", newline="\n") as f:
        while time.time() < end and not os.path.exists(a.marker):
            rec = {"t": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"}
            try:
                r = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{.Name}},{{.MemUsage}}"], capture_output=True, text=True, timeout=20)
                rec["stats"] = parse_stats(r.stdout)
                if a.detail and a.detail in rec["stats"]:
                    d = subprocess.run(["docker", "exec", a.detail, "sh", "-c", DETAIL], capture_output=True, text=True, timeout=20)
                    if d.returncode == 0:
                        rec["detail"] = parse_detail(d.stdout)
                    else:
                        rec["detail_error"] = d.stderr[-200:]
            except (subprocess.TimeoutExpired, ValueError) as e:
                rec["error"] = f"{type(e).__name__}: {e}"[:200]
            f.write(json.dumps(rec) + "\n")
            f.flush()
            due += a.interval
            if due < time.time():
                due = time.time()
            time.sleep(max(0.0, due - time.time()))


if __name__ == "__main__":
    main()
