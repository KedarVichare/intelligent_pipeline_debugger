"""Detector aggregator: runs all 5 detectors against a single batch."""
from __future__ import annotations

import time
from typing import Optional

import pandas as pd

from ..common.types import DetectorResult, Severity, SEVERITY_RANK
from ..profiler.baseline import PipelineBaseline
from ..profiler.fingerprinter import FrameFingerprint

from . import statistical, volume, logical, freshness, duplicates


def run_all(
    *,
    fingerprint: FrameFingerprint,
    baseline: PipelineBaseline,
    df: Optional[pd.DataFrame] = None,
) -> list[DetectorResult]:
    """Execute every detector. Returns a list in canonical order."""
    return [
        statistical.detect(fingerprint, baseline),
        volume.detect(fingerprint, baseline),
        logical.detect(fingerprint, baseline, df=df),
        freshness.detect(fingerprint, baseline),
        duplicates.detect(fingerprint, baseline, df=df),
    ]


# severity → loss-of-health weight
_HEALTH_LOSS = {
    Severity.CRITICAL.value: 35,
    Severity.HIGH.value: 20,
    Severity.MEDIUM.value: 10,
    Severity.LOW.value: 4,
    Severity.INFO.value: 0,
}


def health_score(results: list[DetectorResult]) -> float:
    """100 = perfect; subtract per finding, capped at 0. Structural drift hits hardest."""
    score = 100.0
    for res in results:
        # weight per-detector slightly: structural (statistical w/ schema) hits harder
        per_detector_cap = 60 if res.detector == "statistical" else 50
        loss = 0.0
        for f in res.findings:
            loss += _HEALTH_LOSS.get(f.severity, 0) * f.confidence
        loss = min(loss, per_detector_cap)
        score -= loss
    return max(0.0, round(score, 1))


def overall_severity(results: list[DetectorResult]) -> str:
    sev = Severity.INFO.value
    rank = SEVERITY_RANK[sev]
    for r in results:
        for f in r.findings:
            if SEVERITY_RANK.get(f.severity, 9) < rank:
                rank = SEVERITY_RANK[f.severity]
                sev = f.severity
    return sev
