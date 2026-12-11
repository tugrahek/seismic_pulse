"""One experiment_runs row per run (course section 5, experiment 6) out of the segment rows its jobs wrote.

Every job (UC1, UC2, a resumed one) writes a row of its own into side/experiment_run_segments when it ends. A finalize step
merges the rows of a run into the single row of the contract table. The merge fails if the segments disagree, instead of
choosing one of the values. The same rule is written as a view in sql/serving.sql (experiment_runs_by_run) for the older
runs, whose segment rows sit in the contract table."""

# columns on which all segments must agree (a column that is empty in some segments takes the value of the others)
AGREE = ("track", "run_kind", "assets_version", "code_commit", "rule_version", "feature_version", "model_versions",
         "replay_speed", "replay_offset_ms", "reorder_lateness_ms")


class ConflictingSegments(ValueError):
    pass


def merge(run_id: str, rows: list) -> dict:
    """rows: dicts with the columns of experiment_runs. Returns the merged row; raises ConflictingSegments."""
    if not rows:
        raise ConflictingSegments(f"{run_id}: no segment rows")
    other = sorted({r["run_id"] for r in rows} - {run_id})
    if other:
        raise ConflictingSegments(f"{run_id}: rows of other runs {other}")
    merged = {"run_id": run_id}
    for column in AGREE:
        values = {r[column] for r in rows if r[column] is not None}
        if len(values) > 1:
            raise ConflictingSegments(f"{run_id}: segments disagree on {column}: {sorted(values, key=str)}")
        merged[column] = next(iter(values)) if values else None
    offsets = sorted({r["source_offsets"] for r in rows if r["source_offsets"] is not None})
    # the text the view experiment_runs_by_run builds: the offsets of a single segment as they are, else a JSON array
    merged["source_offsets"] = (offsets[0] if offsets else None) if len(rows) == 1 else "[" + ",".join(offsets) + "]"
    merged["start_time"] = min(r["start_time"] for r in rows)
    merged["end_time"] = max(r["end_time"] for r in rows)
    return merged
