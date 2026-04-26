"""Volume detector — current row count vs the rolling baseline expected band."""
from __future__ import annotations

import time

from ..common.config import VOLUME_CRITICAL_PCT, VOLUME_WARN_PCT
from ..common.types import DetectorName, DetectorResult, Finding, Severity
from ..profiler.baseline import PipelineBaseline
from ..profiler.fingerprinter import FrameFingerprint


def _severity(deviation_pct: float) -> str:
    abs_dev = abs(deviation_pct)
    if abs_dev >= VOLUME_CRITICAL_PCT:
        return Severity.CRITICAL.value
    if abs_dev >= VOLUME_WARN_PCT:
        return Severity.HIGH.value
    return Severity.LOW.value


def detect(current: FrameFingerprint, baseline: PipelineBaseline) -> DetectorResult:
    started = time.time()
    findings: list[Finding] = []

    expected = baseline.expected_row_count
    std = baseline.row_count_std or 0.0
    actual = current.row_count

    # Require at least 3 samples of history before claiming any volume drift —
    # std on 2 samples is meaningless.
    if expected and expected > 0 and baseline.runs_used >= 3:
        deviation_pct = (actual - expected) / expected
        z = abs(actual - expected) / max(std, 1.0) / baseline.confidence.band_multiplier

        # Two ways to fire:
        # 1) Catastrophic absolute deviation (>= 30%) — fire regardless of z.
        # 2) Moderate deviation (>= 5%) AND z-score outside band.
        catastrophic = abs(deviation_pct) >= VOLUME_CRITICAL_PCT
        moderate = abs(deviation_pct) >= VOLUME_WARN_PCT and z >= 2.5
        if catastrophic or moderate:
            sev = _severity(deviation_pct)
            findings.append(Finding(
                detector=DetectorName.VOLUME.value,
                title=f"row count {actual:,} vs expected {int(expected):,} ({deviation_pct:+.1%})",
                severity=sev,
                column=None,
                score=round(float(z), 2),
                rows_affected=int(abs(actual - expected)),
                confidence=min(1.0, 0.5 + abs(deviation_pct)),
                evidence={
                    "current_rows": actual,
                    "expected_rows": int(expected),
                    "baseline_std": std,
                    "deviation_pct": round(deviation_pct, 4),
                    "z_score": round(float(z), 3),
                    "samples": baseline.runs_used,
                },
                suggested_action="check upstream extraction filter, partition selection, or source outage",
            ))

    return DetectorResult(
        detector=DetectorName.VOLUME.value,
        anomalies_found=bool(findings),
        findings=findings,
        runtime_ms=int((time.time() - started) * 1000),
        metadata={"warn_pct": VOLUME_WARN_PCT, "critical_pct": VOLUME_CRITICAL_PCT},
    )
