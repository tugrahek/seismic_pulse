"""Forecast metrics for UC3 on host arrays (numpy): the definitions of the course scorer (Brier score, Brier skill against the base
rate in the `baseline` column, 10 calibration bins of width 0.1 with the bin of p = 1.0 folded into the last one) plus log loss, AUC
and the number of positives."""
import numpy as np

EPS = 1e-15
BINS = 10


def brier(p, y) -> float:
    return float(np.mean((p - y) ** 2))


def log_loss(p, y) -> float:
    """Mean negative log likelihood; p is clipped to [1e-15, 1 - 1e-15] (a base rate of exactly 0 meets a positive with 34.5 nats)."""
    q = np.clip(p, EPS, 1.0 - EPS)
    return float(-np.mean(y * np.log(q) + (1 - y) * np.log1p(-q)))


def auc(p, y):
    """Area under the ROC curve = P(score of a random positive > score of a random negative), ties counting one half (rank sum);
    None when one class is missing."""
    y = np.asarray(y)
    pos = int(y.sum())
    neg = len(y) - pos
    if pos == 0 or neg == 0:
        return None
    _, inverse, counts = np.unique(p, return_inverse=True, return_counts=True)
    upper = np.cumsum(counts)
    average_rank = upper - (counts - 1) / 2.0           # ranks 1..n, tied scores share their mean rank
    ranks = average_rank[inverse]
    return float((ranks[y == 1].sum() - pos * (pos + 1) / 2.0) / (pos * neg))


def reliability(p, y) -> list:
    """The scorer's calibration table: bin k = min(9, int(p * 10)); n, mean forecast and observed frequency per bin."""
    k = np.minimum(BINS - 1, (np.asarray(p) * BINS).astype(np.int64))
    rows = []
    for i in range(BINS):
        m = k == i
        n = int(m.sum())
        rows.append({"bin": f"{i / BINS:.1f}-{(i + 1) / BINS:.1f}", "n": n,
                     "mean_forecast": float(p[m].mean()) if n else None, "observed": float(y[m].mean()) if n else None})
    return rows


def summary(p, y, baseline) -> dict:
    """Everything reported for one forecast on one set of (cell, slot) rows."""
    p, y, baseline = np.asarray(p, dtype=np.float64), np.asarray(y, dtype=np.int64), np.asarray(baseline, dtype=np.float64)
    b, bb = brier(p, y), brier(baseline, y)
    positive_base = baseline > 0
    pb = brier(p[positive_base], y[positive_base]) if positive_base.any() else None
    bbp = brier(baseline[positive_base], y[positive_base]) if positive_base.any() else None
    return {"n": int(len(y)), "positives": int(y.sum()), "positive_rate": float(y.mean()),
            "brier": b, "brier_base_rate": bb, "brier_skill": 1.0 - b / bb if bb else None,
            "brier_skill_where_base_rate_positive": 1.0 - pb / bbp if bbp else None,
            "log_loss": log_loss(p, y), "log_loss_base_rate": log_loss(baseline, y),
            "auc": auc(p, y), "auc_base_rate": auc(baseline, y),
            "mean_forecast": float(p.mean()), "reliability": reliability(p, y)}


def zero_base_rate(baseline, cells, slots) -> dict:
    """How often the long-term base rate is exactly 0 (a cell that never had an M >= 3 since the feed began)."""
    baseline, cells, slots = np.asarray(baseline), np.asarray(cells), np.asarray(slots)
    zero = baseline == 0.0
    first, last = slots == slots.min(), slots == slots.max()
    return {"cell_slots_zero": int(zero.sum()), "cell_slots": int(len(zero)), "share": float(zero.mean()),
            "cells_zero_at_first_slot": int(zero[first].sum()), "cells_zero_at_last_slot": int(zero[last].sum()),
            "cells": int(first.sum())}
