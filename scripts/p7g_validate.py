"""Opens miniSEED files with ObsPy (Linux container) and writes a manifest with SHA-256, traces, samples and time span.

usage: validate.py <cache dir> <file list (name TAB seed_id TAB url TAB expected_bytes)> <manifest out>
Exit code 1 if any file is not ok (missing, wrong size, unreadable, not 100 Hz, no samples).
"""
from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def check_file(cache: Path, name: str, seed: str, url: str, expected: int) -> dict:
    from obspy import read

    path = cache / name
    row = {"file": name, "seed_id": seed, "url": url, "expected_bytes": expected, "ok": False}
    if not path.is_file():
        row["error"] = "missing"
        return row
    row["bytes"] = path.stat().st_size
    if row["bytes"] != expected:
        row["error"] = "size mismatch"
        return row
    row["sha256"] = sha256(path)
    try:
        st = read(str(path), format="MSEED", headonly=True)
    except Exception as exc:  # noqa: BLE001 - reported in the manifest
        row["error"] = f"obspy: {exc}"
        return row
    row["traces"] = len(st)
    row["samples"] = int(sum(tr.stats.npts for tr in st))
    row["sampling_rate"] = sorted({float(tr.stats.sampling_rate) for tr in st})
    if len(st):
        row["start"] = min(tr.stats.starttime for tr in st).isoformat()
        row["end"] = max(tr.stats.endtime for tr in st).isoformat()
    row["ok"] = bool(row["samples"] > 0 and row["sampling_rate"] == [100.0])
    if not row["ok"]:
        row["error"] = "no samples or not 100 Hz"
    return row


def main(argv: list[str]) -> int:
    cache, lst, out = Path(argv[1]), Path(argv[2]), Path(argv[3])
    files = []
    for line in lst.read_text(encoding="ascii").splitlines():
        if line.strip():
            name, seed, url, size = line.split("\t")
            files.append(check_file(cache, name, seed, url, int(size)))
    bad = [f["file"] for f in files if not f["ok"]]
    out.write_text(json.dumps({"files": files, "not_ok": bad}, indent=1), encoding="utf-8")
    print(f"files {len(files)}  not ok {len(bad)}  bytes {sum(f.get('bytes', 0) for f in files)}")
    for name in bad:
        print("NOT OK", name)
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
