"""5d input check: on the overlap window the history producer's JSON equals the reference producer's JSON, message for message,
once the reference's heartbeats (which the history producer leaves out by design) are dropped.

  python -B scripts/p5d_overlap.py --history H.jsonl --reference R.jsonl [--out result.json]
Lines are compared as parsed JSON objects (all fields, including _key, _ts, _partition) and, in a second pass, byte for byte
after normalising the line end. Exit code 0 = equal."""
import argparse
import json
import sys


def lines(path):
    with open(path, "rb") as f:
        for raw in f:
            raw = raw.rstrip(b"\r\n")
            if raw:
                yield raw


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--history", required=True)
    ap.add_argument("--reference", required=True)
    ap.add_argument("--out")
    a = ap.parse_args()
    ref_total = heartbeats = history_total = compared = obj_diff = byte_diff = 0
    first = None
    kinds = {}
    ref_iter = (r for r in lines(a.reference))
    hist_iter = lines(a.history)
    for h in hist_iter:
        history_total += 1
        while True:
            r = next(ref_iter, None)
            if r is None:
                break
            ref_total += 1
            if json.loads(r).get("type") == "heartbeat":
                heartbeats += 1
                continue
            break
        if r is None:
            first = first or {"index": history_total, "reason": "reference ended before history"}
            break
        compared += 1
        ho, ro = json.loads(h), json.loads(r)
        kinds[ho.get("type")] = kinds.get(ho.get("type"), 0) + 1
        if ho != ro:
            obj_diff += 1
            first = first or {"index": history_total, "history": ho, "reference": ro}
        if h != r:
            byte_diff += 1
    rest = 0
    for r in ref_iter:
        ref_total += 1
        if json.loads(r).get("type") == "heartbeat":
            heartbeats += 1
        else:
            rest += 1
    out = {"history_messages": history_total, "reference_messages": ref_total, "reference_heartbeats": heartbeats,
           "compared": compared, "by_type": kinds, "reference_non_heartbeat_left_over": rest, "objects_differ": obj_diff,
           "bytes_differ": byte_diff, "first_difference": first,
           "equal": obj_diff == 0 and byte_diff == 0 and rest == 0 and compared == history_total}
    text = json.dumps(out, indent=1) + "\n"
    if a.out:
        with open(a.out, "w", encoding="utf-8", newline="\n") as f:
            f.write(text)
    print(text)
    sys.exit(0 if out["equal"] else 1)


if __name__ == "__main__":
    main()
