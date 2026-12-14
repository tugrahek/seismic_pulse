"""The UC2 core with a note of the group that creates each candidate (Phase 6d). uc2.py is not changed: this subclass wraps
Uc2._place, takes the anchors UC2 holds before the call, and rebuilds from them the group of three (station, trigger time) that UC2's
own loop builds for a candidate it creates. uc4.step hands these members to the UC4 join with the candidate, so the features belong
to exactly the triggers UC2 used, also when UC2 had consumed an earlier trigger of a station for another candidate (the rule "first
TRIGGER_ON of the station in the window" of 6a picked that earlier trigger in 3 of 811 candidates of the training windows).

The notes are transient: uc4.step reads and removes them in the same call, so they are not part of the dumped state and a state
reload between two calls loses nothing."""
from . import uc2


class GroupTracingUc2(uc2.Uc2):
    def __init__(self, *args):
        super().__init__(*args)
        self.groups = {}   # candidate_id -> [[seed_id, trigger_ms], ...] in UC2's order, for the candidates created since step() last looked

    def _place(self, t, seed_id, out):
        window = self.params.window_ms
        anchors = [list(a) for a in self.anchors if t - a[0] <= window] + [[t, seed_id]]  # what Uc2._place works on
        n = len(out)
        super()._place(t, seed_id, out)
        for r in out[n:]:
            if r["record_type"] == uc2.CANDIDATE and r["state"] == uc2.PRELIMINARY:
                first_t, first_seed = r["first_trigger_event_ms"], r["stations"][0]
                group = []
                for t2, seed2 in anchors[anchors.index([first_t, first_seed]):]:
                    if t2 - first_t <= window and seed2 not in [g[0] for g in group] and self._within(first_seed, seed2):
                        group.append([seed2, t2])
                self.groups[r["candidate_id"]] = group
