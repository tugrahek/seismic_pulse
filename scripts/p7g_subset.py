"""Phase 7g: the files of some run ids out of an export of /seismic, as a folder of their own (hard links, nothing is copied or changed).

The course scorer reads every Avro file below the export and filters by run id afterwards: on an export of all of /seismic that is every run of every day
for each scorer call. A subset holds only the files named part-<run_id>-* (the file sink tags every file with the run id) and the experiment_runs file
part-<run_id>.parquet, below the same folders (live/, bounded/, side/). The scorer result for the run id does not depend on the files of other run ids.

  p7g_subset.py --export out/export/X/seismic --run-id LIVE BOUNDED --out out/export/X-sub/0704/seismic     (prints the number of files and bytes)"""
from __future__ import annotations

import argparse
import os
import shutil
import sys


def is_run_file(name: str, run_id: str) -> bool:
    return name.startswith(f"part-{run_id}-") or name == f"part-{run_id}.parquet" or name == f"part-{run_id}.avro"


def make_subset(export: str, run_ids: list[str], out: str) -> tuple[int, int]:
    if os.path.exists(out):
        raise FileExistsError(f"{out} exists: use a new folder")
    files = size = 0
    for base, _dirs, names in os.walk(export):
        for n in names:
            if not any(is_run_file(n, r) for r in run_ids):
                continue
            rel = os.path.relpath(base, export)
            target = os.path.join(out, rel)
            os.makedirs(target, exist_ok=True)
            src = os.path.join(base, n)
            try:
                os.link(src, os.path.join(target, n))
            except OSError:
                shutil.copy2(src, os.path.join(target, n))
            files += 1
            size += os.path.getsize(src)
    return files, size


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--export", required=True)
    ap.add_argument("--run-id", nargs="+", required=True)
    ap.add_argument("--out", required=True)
    a = ap.parse_args(argv[1:])
    files, size = make_subset(a.export, a.run_id, a.out)
    print(f"{files} {size}")
    return 0 if files else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
