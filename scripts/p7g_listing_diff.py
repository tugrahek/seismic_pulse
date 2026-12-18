"""Phase 7g: /seismic is append only. Compares two listings of /seismic (scripts/hdfs-client.ps1 -Script list-seismic.sh) and reports

  removed   a file or folder of the listing before that is not in the listing after
  changed   a file whose size, modification time or HDFS checksum is not the same (folders change their time when a file is added: that is not a change)
  foreign   a new file whose name does not start with part-<new run id prefix> (a file of nobody's new run)
  added     new files, counted per table folder and per run id

  p7g_listing_diff.py --before F --after F --new-prefix p7-exp1- [--out F] [--checksums always|auto|never]

--new-prefix may be a comma list (p7-exp1b-,p7-exp1c-,p8-: the prefixes of the run ids of the 14-day experiment). --checksums: always (default) compares the HDFS
checksum of every file; auto compares it only when both listings carry checksums (a light listing of 8d has none: size and time are compared); never skips it.

Exit code 0 when nothing was removed, changed or foreign; 1 otherwise."""
from __future__ import annotations

import argparse
import json
import re
import sys
from collections import Counter

LINE = re.compile(r"^(?P<perm>[-d])\S+\s+(?P<size>\d+)\s+(?P<date>\d{4}-\d\d-\d\d)\s+(?P<time>\d\d:\d\d)\s+(?P<path>/\S.*)$")


CHECKSUM = re.compile(r"^(?P<path>/\S.*?)\t(?P<algo>MD5\S+)\t(?P<hex>[0-9a-f]+)$")


def parse(lines) -> dict:
    """path -> (kind, size, mtime, checksum) for every listing line; checksum is None where the listing has none (the section '== checksums' of list-seismic.sh
    follows the listing: its lines fill the last field). Other lines (headers, totals) are ignored."""
    out = {}
    sums = {}
    for ln in lines:
        ln = ln.rstrip("\r\n")
        m = LINE.match(ln)
        if m:
            out[m["path"]] = (m["perm"], int(m["size"]), f"{m['date']} {m['time']}", None)
            continue
        c = CHECKSUM.match(ln)
        if c:
            sums[c["path"]] = c["algo"] + ":" + c["hex"]
    return {p: (v[0], v[1], v[2], sums.get(p)) for p, v in out.items()}


def diff(before: dict, after: dict, new_prefix: str, checksums: str = "always") -> dict:
    prefixes = [x for x in new_prefix.split(",") if x]
    if checksums == "auto":
        checksums = "always" if any(v[3] for v in before.values()) and any(v[3] for v in after.values()) else "never"
    removed = sorted(p for p in before if p not in after)
    changed, foreign = [], []
    added = Counter()
    for p, (kind, size, mtime, checksum) in before.items():
        a = after.get(p)
        if a is None:
            continue
        if kind == "-" and (a[1] != size or a[2] != mtime or a[0] != kind or (checksums != "never" and a[3] != checksum)):
            changed.append(p)
        if kind == "d" and a[0] != "d":
            changed.append(p)
    for p, (kind, size, _m, _c) in after.items():
        if p in before or kind != "-":
            continue
        name = p.rsplit("/", 1)[1]
        if not any(name.startswith("part-" + x) for x in prefixes):
            foreign.append(p)
            continue
        table = re.sub(r"/(?:\w+=[^/]*/)*[^/]+$", "", p)
        run = re.match(r"part-((?:" + "|".join(re.escape(x) for x in prefixes) + r").+?)(?:-[bs]\d+.*|\.\w+)$", name)
        added[(table, run.group(1) if run else name)] += 1
    new_dirs = sum(1 for p, (k, _s, _m, _c) in after.items() if k == "d" and p not in before)
    return {"ok": not (removed or changed or foreign), "removed": removed, "changed": sorted(changed), "foreign": sorted(foreign),
            "files_before": sum(1 for v in before.values() if v[0] == "-"), "files_after": sum(1 for v in after.values() if v[0] == "-"),
            "checksums_before": sum(1 for v in before.values() if v[3]), "checksums_after": sum(1 for v in after.values() if v[3]),
            "new_files": sum(added.values()), "new_folders": new_dirs,
            "added": [{"table": t, "run_id": r, "files": n} for (t, r), n in sorted(added.items())]}


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--before", required=True)
    ap.add_argument("--after", required=True)
    ap.add_argument("--new-prefix", required=True)
    ap.add_argument("--out")
    ap.add_argument("--checksums", choices=["always", "auto", "never"], default="always")
    a = ap.parse_args(argv[1:])
    with open(a.before, encoding="utf-8", errors="replace") as f:
        before = parse(f)
    with open(a.after, encoding="utf-8", errors="replace") as f:
        after = parse(f)
    if not before:
        print("the listing before has no entries", file=sys.stderr)
        return 2
    r = diff(before, after, a.new_prefix, a.checksums)
    text = json.dumps(r, indent=1)
    if a.out:
        with open(a.out, "w", encoding="utf-8") as f:
            f.write(text + "\n")
    print(json.dumps({k: (len(v) if isinstance(v, list) else v) for k, v in r.items()}))
    return 0 if r["ok"] else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
