"""Phase 7f: the memory and the pressure of the Docker VM (the 8 GB WSL machine all containers share) and the CPU of the Windows host, every 5 s.

A throwaway container of the replay image (32 MiB, name p7f-vmmon) reads /proc/meminfo and /proc/pressure/{memory,cpu,io} and the first line of
/proc/stat of the VM (a container sees the VM's files, not its own) and prints them; this script adds the host CPU (GetSystemTimes) and writes one
JSON line per sample. It ends when the marker file appears or after --max-seconds, and removes its container. Nothing is read from or written to
the other containers.

  python -B scripts/p7f_vmsample.py --out out/p7f/x_vm_samples.jsonl --marker out/p7f/x_vm.stop"""
import argparse
import ctypes
import json
import os
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone

sys.dont_write_bytecode = True
NAME = "p7f-vmmon"
LOOP = ("while true; do echo @@ $(date +%s.%N); grep -E '^(MemTotal|MemFree|MemAvailable|Cached|SwapTotal|SwapFree|Dirty|Writeback):' /proc/meminfo; "
        "echo @mem; cat /proc/pressure/memory; echo @cpu; cat /proc/pressure/cpu; echo @io; cat /proc/pressure/io; echo @stat; head -1 /proc/stat; echo @end; sleep 5; done")


def parse_block(lines: list) -> dict:
    """One sample of the container's output (the lines between '@@' and '@end') as a dict."""
    out = {"t": datetime.fromtimestamp(float(lines[0].split()[1]), timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z", "meminfo_kb": {}, "psi": {}}
    section = "meminfo"
    for line in lines[1:]:
        if line in ("@mem", "@cpu", "@io", "@stat"):
            section = line[1:]
        elif section == "meminfo" and ":" in line:
            k, v = line.split(":")
            out["meminfo_kb"][k] = int(v.split()[0])
        elif section in ("mem", "cpu", "io") and line.split() and line.split()[0] in ("some", "full"):
            kind = line.split()[0]
            out["psi"][f"{section}_{kind}_avg10"] = float(line.split()[1].split("=")[1])
        elif section == "stat" and line.startswith("cpu"):
            f = [int(x) for x in line.split()[1:]]
            out["vm_cpu_ticks"] = {"idle": f[3] + f[4], "total": sum(f[:8])}
    return out


class HostCpu:
    """Busy percent of the Windows host between two calls (GetSystemTimes: idle, kernel (includes idle) and user times)."""

    def __init__(self):
        self.last = self.read()

    @staticmethod
    def read():
        t = [ctypes.c_ulonglong(), ctypes.c_ulonglong(), ctypes.c_ulonglong()]
        ctypes.windll.kernel32.GetSystemTimes(*[ctypes.byref(x) for x in t])
        return t[0].value, t[1].value + t[2].value

    def percent(self) -> float:
        now = self.read()
        d_idle, d_total = now[0] - self.last[0], now[1] - self.last[1]
        self.last = now
        return round(100 * (1 - d_idle / d_total), 1) if d_total else 0.0


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", required=True)
    ap.add_argument("--marker", required=True)
    ap.add_argument("--max-seconds", type=int, default=6000)
    a = ap.parse_args()
    subprocess.run(["docker", "rm", "-f", NAME], capture_output=True)
    proc = subprocess.Popen(["docker", "run", "--rm", "--name", NAME, "--memory", "32m", "seismic-replay:1", "sh", "-c", LOOP], stdout=subprocess.PIPE,
                            stderr=subprocess.DEVNULL, text=True)
    cpu = HostCpu()
    prev = {"vm": None}
    stop = threading.Event()

    def watcher():
        end = time.time() + a.max_seconds
        while not stop.is_set() and time.time() < end and not os.path.exists(a.marker):
            time.sleep(1)
        subprocess.run(["docker", "rm", "-f", NAME], capture_output=True)

    threading.Thread(target=watcher, daemon=True).start()
    block = None
    with open(a.out, "a", encoding="utf-8", newline="\n") as f:
        for line in proc.stdout:
            line = line.strip()
            if line.startswith("@@"):
                block = [line]
            elif line == "@end" and block:
                s = parse_block(block)
                s["host_cpu_percent"] = cpu.percent()
                if prev["vm"] and "vm_cpu_ticks" in s:
                    dt = s["vm_cpu_ticks"]["total"] - prev["vm"]["total"]
                    s["vm_cpu_percent"] = round(100 * (1 - (s["vm_cpu_ticks"]["idle"] - prev["vm"]["idle"]) / dt), 1) if dt else 0.0
                prev["vm"] = s.get("vm_cpu_ticks")
                f.write(json.dumps(s) + "\n")
                f.flush()
                block = None
            elif block is not None:
                block.append(line)
    stop.set()
    proc.wait()


if __name__ == "__main__":
    main()
