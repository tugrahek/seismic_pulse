"""Compares rows fetched from Hive (beeline tsv2, header line) with the history side table of an export. Runs on the host.

  check_uc2_hive.py --export out/export/<name> --tsv out/logs/<rows>.tsv --runs RUN RUN --out out/logs/<name>.json
"""
import argparse
import json
import sys
from collections import Counter

sys.dont_write_bytecode = True  # the course package is read-only
from compare_uc1 import load  # noqa: E402

COLUMNS = ("candidate_id", "state", "state_event_ms", "catalog_event_id", "catalog_version", "run_id")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--export", required=True)
    ap.add_argument("--tsv", required=True)
    ap.add_argument("--runs", nargs="+", required=True)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    with open(a.tsv, encoding="utf-8-sig") as f:
        header, *lines = [line.rstrip("\r\n").split("\t") for line in f if line.strip()]
    hive = Counter()
    for line in lines:
        row = dict(zip(header, line))
        hive[json.dumps([None if row[c] == "NULL" else int(row[c]) if c in ("state_event_ms", "catalog_version") else row[c]
                         for c in COLUMNS])] += 1
    files = Counter(json.dumps([r[c] for c in COLUMNS]) for r in load(a.export, "candidate_transitions_avro")
                    if r["run_id"] in a.runs)
    result = {"header": header, "hive_rows": sum(hive.values()), "file_rows": sum(files.values()),
              "only_in_hive": sum((hive - files).values()), "only_in_files": sum((files - hive).values())}
    result["ok"] = bool(hive) and not result["only_in_hive"] and not result["only_in_files"]
    text = json.dumps(result, indent=1)
    print(text)
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        f.write(text + "\n")
    sys.exit(0 if result["ok"] else 1)


if __name__ == "__main__":
    main()
