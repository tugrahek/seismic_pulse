"""Compares a chunk-index table read back through Hive with the producer's dry run: no lost rows, no duplicates.

  python compare_index.py --dry-run out/replay/waveform_dryrun.jsonl --rows out/logs/live_a_rows.tsv --out out/logs/live_a_verdict.json

--rows is the tab-separated Hive export (header row first) of: seed_id, start_event_ms, n_samples, kafka_partition,
kafka_offset. Exit code 0 only if the row set equals the dry run's chunks exactly and (seed_id, start_event_ms) is unique.
Plain Python (no ObsPy), so it runs on the host."""
import argparse
import collections
import json
import sys


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", required=True)
    ap.add_argument("--rows", required=True)
    ap.add_argument("--out")
    a = ap.parse_args()

    expected = {}
    with open(a.dry_run, encoding="utf-8") as f:
        for line in f:
            r = json.loads(line)
            if r.get("type") == "heartbeat":
                continue
            expected[(r["seed_id"], int(r["start_event_ms"]))] = len(r["samples"])

    rows = []
    with open(a.rows, encoding="utf-8-sig") as f:
        header = f.readline().rstrip("\n").split("\t")
        for line in f:
            parts = line.rstrip("\n").split("\t")
            if len(parts) == len(header):
                d = dict(zip(header, parts))
                rows.append((d["seed_id"], int(d["start_event_ms"]), int(d["n_samples"]),
                             int(d["kafka_partition"]), int(d["kafka_offset"])))

    keys = collections.Counter((r[0], r[1]) for r in rows)
    duplicates = {k: c for k, c in keys.items() if c > 1}
    partition_offsets = collections.Counter((r[3], r[4]) for r in rows)
    dup_offsets = sum(1 for c in partition_offsets.values() if c > 1)
    missing = [k for k in expected if k not in keys]
    extra = [k for k in keys if k not in expected]
    wrong_len = [r[:2] for r in rows if expected.get((r[0], r[1])) not in (None, r[2])]
    per_seed = collections.Counter(r[0] for r in rows)
    per_seed_expected = collections.Counter(k[0] for k in expected)
    verdict = {
        "rows": len(rows), "expected_rows": len(expected),
        "duplicate_keys_seed_start": len(duplicates), "duplicate_rows_total": sum(c - 1 for c in duplicates.values()),
        "duplicate_partition_offsets": dup_offsets,
        "missing": len(missing), "extra": len(extra), "wrong_n_samples": len(wrong_len),
        "per_seed": dict(sorted(per_seed.items())), "per_seed_expected": dict(sorted(per_seed_expected.items())),
        "per_seed_equal": per_seed == per_seed_expected,
        "samples_total": sum(r[2] for r in rows), "samples_expected": sum(expected.values()),
    }
    verdict["pass"] = (len(rows) == len(expected) and not duplicates and not dup_offsets and not missing and not extra
                       and not wrong_len and verdict["per_seed_equal"])
    text = json.dumps(verdict, indent=1, sort_keys=True)
    print(text)
    if a.out:
        with open(a.out, "w", encoding="utf-8") as f:
            f.write(text + "\n")
    sys.exit(0 if verdict["pass"] else 1)


if __name__ == "__main__":
    main()
