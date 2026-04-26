"""
Rolling baseline calculator + confidence tier.

Given a pipeline_id and a current FrameFingerprint, the baseline reads the
last N successful runs from the profile store and computes:

* Per-column rolling mean/std for each summary statistic (mean, null_rate,
  std, cardinality) — used by the statistical detector for z-scores.
* Per-column representative histogram (averaged) — used as the reference
  distribution in PSI calculations.
* Pipeline-level expected row-count band (mean ± k·std) — used by the
  volume detector.
* Learned inter-column correlations on numeric columns — used by the
  logical-consistency detector.

Confidence tier comes from `count_runs(pipeline_id)`:

    < LEARNING_RUNS         → "learning"      (no detection, just profiling)
    >= LEARNING_RUNS, < EARLY_RUNS → "early"  (warnings only, wide bands)
    >= EARLY_RUNS           → "full"          (tight bands, full alerting)
"""
from __future__ import annotations

import math
from dataclasses import dataclass, field
from statistics import mean, pstdev
from typing import Optional

import numpy as np

from ..common.config import EARLY_RUNS, LEARNING_RUNS
from .fingerprinter import FrameFingerprint
from .profile_store import (
    count_runs,
    recent_column_history,
    recent_row_counts,
    known_columns,
)


# ---------------------------------------------------------------------------
# Confidence tiers
# ---------------------------------------------------------------------------

@dataclass
class ConfidenceTier:
    name: str          # learning | early | full
    runs_seen: int
    description: str
    detect: bool       # whether to surface anomalies as alerts
    band_multiplier: float  # widen z-score thresholds in early mode


def confidence_tier(pipeline_id: str) -> ConfidenceTier:
    runs = count_runs(pipeline_id)
    if runs < LEARNING_RUNS:
        return ConfidenceTier(
            name="learning", runs_seen=runs,
            description=f"learning ({runs} of {LEARNING_RUNS} runs) — profiling only, no anomaly alerts yet",
            detect=False, band_multiplier=2.0,
        )
    if runs < EARLY_RUNS:
        return ConfidenceTier(
            name="early", runs_seen=runs,
            description=f"early detection ({runs} of {EARLY_RUNS} runs) — wide thresholds, warnings only",
            detect=True, band_multiplier=1.5,
        )
    return ConfidenceTier(
        name="full", runs_seen=runs,
        description=f"full detection ({runs} runs of history) — tight thresholds, full alerting",
        detect=True, band_multiplier=1.0,
    )


# ---------------------------------------------------------------------------
# Per-column baseline summary
# ---------------------------------------------------------------------------

def _safe_mean_std(values: list[float]) -> tuple[Optional[float], Optional[float]]:
    clean = [v for v in values if v is not None and not (isinstance(v, float) and math.isnan(v))]
    if not clean:
        return None, None
    if len(clean) == 1:
        return clean[0], 0.0
    return mean(clean), pstdev(clean)


@dataclass
class ColumnBaseline:
    name: str
    samples: int
    semantic_type: Optional[str] = None
    dtype: Optional[str] = None
    mean_avg: Optional[float] = None
    mean_std: Optional[float] = None
    null_rate_avg: Optional[float] = None
    null_rate_std: Optional[float] = None
    cardinality_avg: Optional[float] = None
    avg_min: Optional[float] = None
    avg_max: Optional[float] = None
    expected_max_ts_lag_days: Optional[float] = None
    reference_histogram: Optional[dict] = None   # {bins: [...], counts: [...]}


@dataclass
class PipelineBaseline:
    pipeline_id: str
    confidence: ConfidenceTier
    runs_used: int
    expected_row_count: Optional[float] = None
    row_count_std: Optional[float] = None
    columns: dict[str, ColumnBaseline] = field(default_factory=dict)


def _average_histograms(rows: list[dict]) -> Optional[dict]:
    bins = [r["histogram_bins"] for r in rows if r.get("histogram_bins")]
    counts = [r["histogram_counts"] for r in rows if r.get("histogram_counts")]
    if not bins:
        return None
    # Use the most recent row's bin edges as the reference grid; sum aligned counts.
    ref_bins = bins[0]
    accum = np.zeros(len(ref_bins) - 1, dtype=float)
    n = 0
    for cnt, bn in zip(counts, bins):
        if len(bn) != len(ref_bins) or len(cnt) != len(accum):
            continue
        accum += np.asarray(cnt, dtype=float)
        n += 1
    if n == 0:
        return None
    return {
        "bins": [float(b) for b in ref_bins],
        "counts": (accum / n).tolist(),
        "samples": n,
    }


def build_baseline(pipeline_id: str, *, lookback: int = 8) -> PipelineBaseline:
    tier = confidence_tier(pipeline_id)
    counts = recent_row_counts(pipeline_id, limit=lookback)
    expected_rc, rc_std = _safe_mean_std([float(c) for c in counts]) if counts else (None, None)

    cols: dict[str, ColumnBaseline] = {}
    for name in known_columns(pipeline_id):
        history = recent_column_history(pipeline_id, name, limit=lookback)
        if not history:
            continue
        cb = ColumnBaseline(name=name, samples=len(history))
        cb.dtype = history[0].get("dtype")
        cb.semantic_type = history[0].get("semantic_type")

        means = [r.get("mean") for r in history if r.get("mean") is not None]
        nulls = [r.get("null_rate") for r in history if r.get("null_rate") is not None]
        cards = [r.get("cardinality") for r in history if r.get("cardinality") is not None]
        mins = [r.get("min") for r in history if r.get("min") is not None]
        maxs = [r.get("max") for r in history if r.get("max") is not None]

        cb.mean_avg, cb.mean_std = _safe_mean_std(means) if means else (None, None)
        cb.null_rate_avg, cb.null_rate_std = _safe_mean_std(nulls) if nulls else (None, None)
        cb.cardinality_avg, _ = _safe_mean_std([float(c) for c in cards]) if cards else (None, None)
        if mins:
            cb.avg_min, _ = _safe_mean_std(mins)
        if maxs:
            cb.avg_max, _ = _safe_mean_std(maxs)
        cb.reference_histogram = _average_histograms(history)
        cols[name] = cb

    return PipelineBaseline(
        pipeline_id=pipeline_id,
        confidence=tier,
        runs_used=min(lookback, count_runs(pipeline_id)),
        expected_row_count=expected_rc,
        row_count_std=rc_std,
        columns=cols,
    )
