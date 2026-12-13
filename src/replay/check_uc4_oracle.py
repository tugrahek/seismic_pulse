"""UC4 checks on the real Dev day, on the host (no Spark, no ObsPy). Inputs: the export of a Phase 4 run (triggers, candidates and
the candidate history of `p4-live-dev-a`, read only) and the offline feature table of uc4_offline_features.py.

  python -B src/replay/check_uc4_oracle.py --export out/export/p4g-a --run p4-live-dev-a --features out/p6a/dev_day_features.jsonl \\
      --triggers out/p6a/dev_day_triggers.jsonl --out out/p6a/oracle_report.json

membership   The UC2 core is run over the TRIGGER_ON rows of the run. A subclass (this file only; seismic.uc2 is not changed) records,
             at the moment a PRELIMINARY candidate is created, the anchors UC2 itself holds and the group it builds from them, i.e. the
             trigger of each of the three stations. UC4's rule ("the first TRIGGER_ON of the station in [first trigger, state_event_ms]")
             must give the same three (station, time) pairs for every candidate, and the candidates must equal those of the export.
features     The offline feature table covers every TRIGGER_ON of the run (same station and time) with one record each.
join         The messages of the real day (triggers, features, PRELIMINARY candidates) go through the UC4 join in random orders that
             respect causality, with state reloads and frontier messages; every order gives the same rows, one per candidate."""
import argparse
import heapq
import json
import os
import random
import sys
from collections import Counter

sys.dont_write_bytecode = True  # the course package is read-only
from compare_uc1 import ASSETS, ROOT, load  # noqa: E402

sys.path.insert(0, os.path.join(ASSETS, "seismohelpers", "python"))
sys.path.insert(0, os.path.join(ROOT, "src"))
from seismic import config as cfgmod  # noqa: E402
from seismic import uc2, uc4  # noqa: E402

RULES = cfgmod.load(os.path.join(ROOT, "conf", "rules.v1.json")).raw
STATIONS = uc2.load_stations(os.path.join(ASSETS, "data", "stations.csv"))


def uc4_params() -> uc4.Params:
    return uc4.Params.from_config(cfgmod.load(os.path.join(ROOT, "conf", "uc4.v1.json")).raw, RULES["uc2"]["window_ms"])


def read_jsonl(path: str) -> list:
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f]


# ----------------------------------------------------------------------------------------------- membership
class TracingUc2(uc2.Uc2):
    """The UC2 core, unchanged, plus a record of the group of three that creates each candidate."""

    def __init__(self, *args):
        super().__init__(*args)
        self.truth = {}

    def _place(self, t, seed_id, out):
        window = self.params.window_ms
        anchors = [list(a) for a in self.anchors if t - a[0] <= window] + [[t, seed_id]]  # what _place works on
        n = len(out)
        super()._place(t, seed_id, out)
        for r in out[n:]:
            if r["record_type"] == uc2.CANDIDATE and r["state"] == uc2.PRELIMINARY:
                first_t, first_seed = r["first_trigger_event_ms"], r["stations"][0]
                start = anchors.index([first_t, first_seed])
                group = []
                for t2, seed2 in anchors[start:]:
                    if t2 - first_t <= window and seed2 not in [g[0] for g in group] and self._within(first_seed, seed2):
                        group.append((seed2, t2))
                self.truth[r["candidate_id"]] = group


def association(triggers_on: list):
    """(PRELIMINARY records in creation order, {candidate_id: UC2's own (station, trigger time) group})."""
    core = TracingUc2(uc2.Params.from_rules(RULES), STATIONS, 1)
    out = []
    for r in sorted(triggers_on, key=lambda r: (r["trigger_event_ms"], r["seed_id"])):
        out += core.feed({"type": "trigger", "seed_id": r["seed_id"], "kind": "TRIGGER_ON", "trigger_event_ms": r["trigger_event_ms"]})
    out += core.feed({"type": "end_of_input"})
    return [r for r in out if r["record_type"] == uc2.CANDIDATE and r["state"] == uc2.PRELIMINARY], core.truth


def trigger_message(r: dict) -> dict:
    return {"type": "trigger", "seed_id": r["seed_id"], "kind": "TRIGGER_ON", "trigger_event_ms": r["trigger_event_ms"]}


def membership_report(export: str, run: str) -> dict:
    triggers = [r for r in load(export, "triggers_avro") if r["run_id"] == run and r["kind"] == "TRIGGER_ON"]
    exported = {r["candidate_id"]: r for r in load(export, "candidate_transitions_avro")
                if r["run_id"] == run and r["state"] == uc2.PRELIMINARY}
    exported_rows = {r["candidate_id"]: r for r in load(export, "candidates_avro")
                     if r["run_id"] == run and r["state"] == uc2.PRELIMINARY}
    prelim, truth = association(triggers)
    core = uc4.Uc4(uc4_params(), STATIONS)
    for r in triggers:
        core.feed(trigger_message(r))
    different, retriggered, consistent, last_rule_differs = [], 0, 0, 0
    for r in prelim:
        cid = r["candidate_id"]
        t0, t3 = r["first_trigger_event_ms"], r["state_event_ms"]
        rule = [(s, core._member(s, t0, t3)) for s in r["stations"][:3]]
        if rule != truth[cid]:
            different.append({"candidate": cid, "uc2": truth[cid], "rule": rule})
        consistent += rule[0][1] == t0 and rule[2][1] == t3
        # a control that must fail: the last instead of the first trigger of each station in the window
        last_rule_differs += [(s, max(t for t in core.ons[s] if t0 <= t <= t3)) for s, _ in rule] != truth[cid]
        retriggered += any(sum(t0 <= t <= t3 for t in core.ons[s]) > 1 for s, _ in rule)
    return {
        "triggers_on": len(triggers), "candidates_offline": len(prelim), "candidates_exported": len(exported),
        "same_candidates_as_export": sorted(c["candidate_id"] for c in prelim) == sorted(exported),
        "same_first_trigger_and_state_event_as_export": all(
            exported[r["candidate_id"]]["state_event_ms"] == r["state_event_ms"]
            and exported_rows[r["candidate_id"]]["first_trigger_event_ms"] == r["first_trigger_event_ms"]
            and exported_rows[r["candidate_id"]]["stations"][:3] == r["stations"][:3] for r in prelim),
        "members_equal_uc2": len(prelim) - len(different), "members_different": different[:10], "n_different": len(different),
        "first_and_third_trigger_equal_to_candidate": consistent,
        "candidates_with_a_retrigger_inside_the_window": retriggered,
        "control_last_trigger_rule_differs_from_uc2": last_rule_differs,
    }, prelim


# ----------------------------------------------------------------------------------------------- features
def features_report(triggers_on: list, features: list) -> dict:
    want = Counter((r["seed_id"], r["trigger_event_ms"]) for r in triggers_on)
    got = Counter((r["seed_id"], r["trigger_event_ms"]) for r in features)
    return {"triggers_on": len(want), "feature_records": len(features), "same_triggers": want == got,
            "status": dict(sorted(Counter(r["status"] for r in features).items()))}


# ----------------------------------------------------------------------------------------------- join in random orders
def feature_message(r: dict) -> dict:
    return {"type": "trigger_features", **{k: r[k] for k in ("seed_id", "trigger_event_ms", "status", "pd", "tauc",
                                                            "third_chunk_arrival_wall_ms", "ready_wall_ms")}}


def causal_order(triggers: list, features: list, candidates: list, rng: random.Random, frontier_p: float = 0.05,
                 duplicate_p: float = 0.02) -> list:
    """The three message kinds in a random order in which a feature comes after its trigger and a candidate after the triggers
    of its first three stations (the order UC1 and UC2 give). Some messages are repeated (an at-least-once publisher). 'frontier'
    messages carry the largest time below every message still to come, so they are valid whatever the order."""
    core = uc4.Uc4(uc4_params(), STATIONS)
    for m in triggers:
        core.feed(m)
    items = [(m["trigger_event_ms"], m, ()) for m in triggers]
    items += [(m["trigger_event_ms"], m, ((m["seed_id"], m["trigger_event_ms"]),)) for m in features]
    for c in candidates:
        t0, t3 = c["first_trigger_event_ms"], c["state_event_ms"]
        deps = tuple((s, core._member(s, t0, t3)) for s in c["stations"][:3])
        items.append((t3, {"type": "candidate", **c}, deps))
    items += [item for item in items if item[1]["type"] != "candidate" and rng.random() < duplicate_p]
    waiting, ready = {}, []
    for i, (_, m, deps) in enumerate(items):
        need = {d for d in deps}
        if m["type"] == "trigger" or not need:
            ready.append(i)
        else:
            waiting[i] = need
    dependents = {}
    for i, need in waiting.items():
        for d in need:
            dependents.setdefault(d, []).append(i)
    heap = [(t, i) for i, (t, _, _) in enumerate(items)]
    heapq.heapify(heap)
    delivered, out, last = set(), [], None
    while ready:
        j = rng.randrange(len(ready))
        ready[j], ready[-1] = ready[-1], ready[j]
        i = ready.pop()
        t, m, _ = items[i]
        delivered.add(i)
        out.append(m)
        if m["type"] == "trigger":
            for k in dependents.get((m["seed_id"], m["trigger_event_ms"]), ()):
                waiting[k].discard((m["seed_id"], m["trigger_event_ms"]))
                if not waiting[k] and k not in delivered and k not in ready:
                    ready.append(k)
        while heap and heap[0][1] in delivered:
            heapq.heappop(heap)
        if heap and rng.random() < frontier_p:
            f = heap[0][0] - 1
            if last is None or f > last:
                out.append({"type": "frontier", "frontier_ms": f})
                last = f
    return out


def run_join(messages: list, model: dict, rng: random.Random = None, reload_p: float = 0.0) -> list:
    core = uc4.Uc4(uc4_params(), STATIONS, model)
    out = []
    for m in messages:
        if rng is not None and rng.random() < reload_p:
            core = uc4.Uc4.load(core.dump(), uc4_params(), STATIONS, model)
        out += core.feed(m)
    out += core.end()
    return out


def canonical(rows: list) -> list:
    return sorted(json.dumps(r, sort_keys=True) for r in rows)


def join_report(prelim: list, triggers_on: list, features: list, model: dict, orders: int = 4, seed: int = 0) -> dict:
    triggers = [trigger_message(r) for r in triggers_on]
    feats = [feature_message(r) for r in features]
    first = None
    for k in range(orders):
        rng = random.Random(seed + k)
        messages = causal_order(triggers, feats, prelim, rng)
        out = run_join(messages, model, rng, reload_p=0.01)
        rows = [r for r in out if r["record_type"] in (uc4.PREDICTION, uc4.UNSCORED)]
        ids = Counter(r.get("entity_id", r.get("candidate_id")) for r in rows)
        result = {"messages": len(messages), "candidates": len(prelim), "rows": len(rows),
                  "one_row_per_candidate": ids == Counter(c["candidate_id"] for c in prelim),
                  "predictions": sum(r["record_type"] == uc4.PREDICTION for r in rows),
                  "unscored": dict(Counter(r["reason"] for r in rows if r["record_type"] == uc4.UNSCORED)),
                  "inconsistent_members": sum(not r["consistent"] for r in out if r["record_type"] == uc4.TRAINING_ROW)}
        result["same_as_first_order"] = True if first is None else canonical(out) == first[0]
        first = first or (canonical(out), result)
        if not (result["one_row_per_candidate"] and result["same_as_first_order"]):
            return {"orders_checked": k + 1, "ok": False, **result}
    return {"orders_checked": orders, "ok": True, **first[1]}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--export", required=True)
    ap.add_argument("--run", required=True)
    ap.add_argument("--features", required=True)
    ap.add_argument("--triggers", help="dev_day_triggers.jsonl of the offline run, compared with the export's triggers")
    ap.add_argument("--out", required=True)
    ap.add_argument("--orders", type=int, default=4)
    a = ap.parse_args()
    membership, prelim = membership_report(a.export, a.run)
    triggers_on = [r for r in load(a.export, "triggers_avro") if r["run_id"] == a.run and r["kind"] == "TRIGGER_ON"]
    features = read_jsonl(a.features)
    report = {"run": a.run, "membership": membership, "features": features_report(triggers_on, features)}
    if a.triggers:
        offline = [r for r in read_jsonl(a.triggers) if r["record_type"] == "trigger"]
        key = lambda r: (r["seed_id"], r["kind"], r["trigger_event_ms"])
        exported = [r for r in load(a.export, "triggers_avro") if r["run_id"] == a.run]
        report["offline_triggers_equal_export"] = sorted(map(key, offline)) == sorted(map(key, exported))
    model = {"model_name": "eew_magnitude", "model_version": "probe", "type": "linear", "feature_version": "f1",
             "features": list(uc4.FEATURE_NAMES), "coefficients": [0.5, 0.2, 0.1], "intercept": 6.0}
    report["join"] = join_report(prelim, triggers_on, features, model, a.orders)
    text = json.dumps(report, indent=1)
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        f.write(text + "\n")
    print(text)
    ok = (membership["n_different"] == 0 and membership["same_candidates_as_export"]
          and membership["same_first_trigger_and_state_event_as_export"] and report["features"]["same_triggers"]
          and report["join"]["ok"] and report.get("offline_triggers_equal_export", True))
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
