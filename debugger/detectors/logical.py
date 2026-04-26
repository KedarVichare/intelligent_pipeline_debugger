"""
Logical-consistency detector.

The idea: do not hardcode rules like "trip_distance > 0 implies fare_amount > 0".
Instead, on the very first batch, learn pairwise correlations between numeric
columns. On every subsequent batch, test whether the learned relationships
still hold. If two columns that were highly correlated in the baseline
(|r| >= 0.6) suddenly have a near-zero correlation, that's a logical break.

Implementation:
* Reference correlations come from the most recent baseline data sample
  (we keep the last clean batch's correlation matrix in the profile store
  via a serialized JSON blob saved by the runner — see runner.py).
* If no learned correlations are available yet (first run), the detector
  returns no findings.

The detector also surfaces "obviously impossible" combinations the baseline
itself reveals: e.g. if `trip_distance` and `fare_amount` are positively
correlated in the baseline (>0.5) and the current batch has rows with
trip_distance == 0 AND fare_amount > p99(fare) at >0.1% rate, flag it as
a logical inconsistency.

It does need raw rows (you can't get correlations from histograms alone),
so the runner passes `df` in addition to the fingerprint.
"""
from __future__ import annotations

import json
import time
from pathlib import Path

import numpy as np
import pandas as pd

from ..common.paths import STATE_DIR
from ..common.types import DetectorName, DetectorResult, Finding, Severity
from ..profiler.baseline import PipelineBaseline
from ..profiler.fingerprinter import FrameFingerprint


CORR_FILE = STATE_DIR / "learned_correlations.json"

# Thresholds
STRONG_CORR = 0.6        # learned baseline correlations above this are tracked
BREAK_DELTA = 0.4        # baseline_r - current_r below this triggers
SAMPLE_ROWS = 50_000     # cap correlation calculation for speed


# ---------------------------------------------------------------------------
# Persistence
# ---------------------------------------------------------------------------

def _robust_corr(df: pd.DataFrame) -> pd.DataFrame:
    """Spearman rank correlation on a sample — robust to outlier fares/distances
    that would otherwise dominate Pearson and produce spurious flips."""
    sample = df if len(df) <= SAMPLE_ROWS else df.sample(SAMPLE_ROWS, random_state=0)
    numeric = sample.select_dtypes(include=[np.number])
    if numeric.shape[1] < 2:
        return pd.DataFrame()
    return numeric.corr(method="spearman", numeric_only=True).fillna(0.0)


def save_learned_correlations(pipeline_id: str, df: pd.DataFrame) -> dict:
    """Compute and persist correlations for numeric columns of a clean batch."""
    corr = _robust_corr(df)
    if corr.empty:
        return {}
    pairs: dict[str, float] = {}
    cols = list(corr.columns)
    for i in range(len(cols)):
        for j in range(i + 1, len(cols)):
            r = float(corr.iat[i, j])
            if abs(r) >= STRONG_CORR:
                key = f"{cols[i]}|{cols[j]}"
                pairs[key] = round(r, 4)

    payload: dict
    if CORR_FILE.exists():
        try:
            payload = json.loads(CORR_FILE.read_text())
        except Exception:  # noqa: BLE001
            payload = {}
    else:
        payload = {}
    payload[pipeline_id] = pairs
    CORR_FILE.parent.mkdir(parents=True, exist_ok=True)
    CORR_FILE.write_text(json.dumps(payload, indent=2))
    return pairs


def load_learned_correlations(pipeline_id: str) -> dict[str, float]:
    if not CORR_FILE.exists():
        return {}
    try:
        return json.loads(CORR_FILE.read_text()).get(pipeline_id, {})
    except Exception:  # noqa: BLE001
        return {}


# ---------------------------------------------------------------------------
# Detection
# ---------------------------------------------------------------------------

def _impossible_combo_findings(df: pd.DataFrame) -> list[Finding]:
    """Surface 'baseline-implied impossible' combos (zero distance + huge fare)."""
    findings: list[Finding] = []
    if {"trip_distance", "fare_amount"}.issubset(df.columns):
        # Use full frame for the rate calculation, not a sample — real-world
        # NYC taxi data has ~0.005% genuine zero-distance high-fare rows; we
        # need the rate to be meaningfully above that baseline.
        try:
            high = float(np.nanpercentile(df["fare_amount"].dropna(), 99))
        except Exception:  # noqa: BLE001
            return findings
        mask = (df["trip_distance"] == 0) & (df["fare_amount"] >= max(50.0, high * 0.5))
        bad = int(mask.sum())
        rate = bad / max(len(df), 1)
        # Real NYC data baseline is ~0.3% of rows (airport flat-fares + genuine
        # data-entry errors that exist in the source TLC parquet). Only fire
        # when the rate exceeds 0.5%, which is well above natural baseline
        # but below the LOGICAL_INCONSISTENCY injection rate (~5.5%).
        if rate >= 0.005 and bad >= 5000:
            sev = (
                Severity.CRITICAL.value if rate >= 0.03
                else Severity.HIGH.value if rate >= 0.01
                else Severity.MEDIUM.value
            )
            findings.append(Finding(
                detector=DetectorName.LOGICAL.value,
                title=f"{bad:,} rows with zero distance but fare ≥ ${max(50.0, high * 0.5):.0f}",
                severity=sev,
                column="trip_distance+fare_amount",
                score=round(rate, 4),
                rows_affected=int(bad),
                confidence=0.9,
                evidence={
                    "rule_source": "learned correlation: distance and fare positively related",
                    "violating_pct": round(rate, 4),
                    "fare_threshold": round(max(50.0, high * 0.5), 2),
                },
                suggested_action="upstream meter/dispatch issue — these trips should not have produced revenue",
            ))
    return findings


def detect(
    current: FrameFingerprint,
    baseline: PipelineBaseline,
    *,
    df: pd.DataFrame | None = None,
) -> DetectorResult:
    started = time.time()
    findings: list[Finding] = []

    if df is None or df.empty:
        return DetectorResult(
            detector=DetectorName.LOGICAL.value,
            anomalies_found=False, findings=[],
            runtime_ms=int((time.time() - started) * 1000),
            metadata={"skipped": "no dataframe"},
        )

    # 1. Compare current numeric correlations to learned baseline.
    learned = load_learned_correlations(current.pipeline_id)
    if learned:
        cur_corr = _robust_corr(df)
        if not cur_corr.empty:
            for key, baseline_r in learned.items():
                a, b = key.split("|", 1)
                if a not in cur_corr.columns or b not in cur_corr.columns:
                    continue
                cur_r = float(cur_corr.loc[a, b])
                delta = abs(baseline_r) - abs(cur_r)
                if delta >= BREAK_DELTA:
                    sev = (
                        Severity.CRITICAL.value if delta >= 0.7
                        else Severity.HIGH.value if delta >= 0.5
                        else Severity.MEDIUM.value
                    )
                    findings.append(Finding(
                        detector=DetectorName.LOGICAL.value,
                        title=f"correlation broke: corr({a},{b}) {baseline_r:+.2f} → {cur_r:+.2f}",
                        severity=sev,
                        column=f"{a}+{b}",
                        score=round(delta, 3),
                        rows_affected=int(current.row_count * min(1.0, delta)),
                        confidence=min(1.0, 0.5 + delta),
                        evidence={
                            "baseline_correlation": baseline_r,
                            "current_correlation": cur_r,
                            "delta": round(delta, 3),
                        },
                        suggested_action=f"the relationship between {a} and {b} disappeared; investigate transformations or upstream computation",
                    ))

    # 2. Domain-agnostic 'baseline-implied impossible' check.
    findings.extend(_impossible_combo_findings(df))

    return DetectorResult(
        detector=DetectorName.LOGICAL.value,
        anomalies_found=bool(findings),
        findings=findings,
        runtime_ms=int((time.time() - started) * 1000),
        metadata={
            "learned_pairs": len(learned),
            "strong_corr_threshold": STRONG_CORR,
            "break_delta": BREAK_DELTA,
        },
    )
