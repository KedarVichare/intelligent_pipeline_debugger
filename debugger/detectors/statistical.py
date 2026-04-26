"""
Statistical drift detector.

For every numeric column in the current fingerprint, compute:

* Population Stability Index (PSI) between the current 10-bin histogram
  and the baseline (averaged) histogram. PSI is the standard distribution-
  shift metric in financial risk modelling — well-understood, easy to
  defend in a demo:

      PSI = sum_i (p_i - q_i) * ln(p_i / q_i)

  Bands per the plan:
      PSI < 0.10  → stable
      0.10 - 0.20 → warning  (severity = high)
      > 0.20      → critical

* Z-scores on summary statistics (mean, null_rate) — when there isn't
  enough baseline history to do PSI, these still fire.

The detector NEVER reads raw rows. It only consumes fingerprints from the
profile store. That's the privacy-by-design boundary.
"""
from __future__ import annotations

import math
import time

import numpy as np

from ..common.config import PSI_CRITICAL, PSI_WARN
from ..common.types import DetectorName, DetectorResult, Finding, Severity
from ..profiler.baseline import PipelineBaseline
from ..profiler.fingerprinter import FrameFingerprint


def _psi(p_counts: np.ndarray, q_counts: np.ndarray, *, eps: float = 1e-6) -> float:
    p = p_counts / (p_counts.sum() + eps)
    q = q_counts / (q_counts.sum() + eps)
    p = np.clip(p, eps, 1.0)
    q = np.clip(q, eps, 1.0)
    return float(np.sum((p - q) * np.log(p / q)))


def _severity_for_psi(psi: float) -> str:
    if psi >= max(PSI_CRITICAL, 0.20):
        return Severity.CRITICAL.value
    if psi >= PSI_WARN:
        return Severity.HIGH.value
    return Severity.LOW.value


def _z_severity(z: float) -> str:
    if z >= 4.0:
        return Severity.CRITICAL.value
    if z >= 2.5:
        return Severity.HIGH.value
    if z >= 1.5:
        return Severity.MEDIUM.value
    return Severity.LOW.value


def detect(current: FrameFingerprint, baseline: PipelineBaseline) -> DetectorResult:
    started = time.time()
    findings: list[Finding] = []

    for col_fp in current.columns:
        cb = baseline.columns.get(col_fp.name)
        if cb is None:
            continue  # never seen this column before — schema detector handles that

        # Require at least 3 baseline samples for any statistical claim;
        # below that the baseline std is dominated by sampling noise.
        if cb.samples < 3:
            continue

        # Skip PSI on low-cardinality / categorical-ish columns — histogram
        # PSI is meaningful for continuous distributions, not for things
        # like passenger_count (cardinality ~10) or VendorID. Those are
        # better tracked via cardinality change + null-rate jumps.
        is_categorical = (
            col_fp.semantic_type in {"categorical_id", "boolean", "boolean_numeric", "count"}
            or col_fp.cardinality <= 50
        )

        # PSI on histograms (preferred for true continuous columns)
        if (
            not is_categorical
            and col_fp.histogram_counts
            and cb.reference_histogram
            and (cb.reference_histogram.get("samples") or 0) >= 3
        ):
            try:
                ref = np.asarray(cb.reference_histogram["counts"], dtype=float)
                cur = np.asarray(col_fp.histogram_counts, dtype=float)
                if ref.shape == cur.shape and ref.sum() > 0 and cur.sum() > 0:
                    psi = _psi(cur, ref)
                    if psi >= PSI_WARN:
                        sev = _severity_for_psi(psi)
                        rows_affected = int(col_fp.row_count * min(1.0, psi))
                        findings.append(Finding(
                            detector=DetectorName.STATISTICAL.value,
                            title=f"PSI {psi:.3f} on {col_fp.name}",
                            severity=sev,
                            column=col_fp.name,
                            score=round(psi, 4),
                            rows_affected=rows_affected,
                            confidence=min(1.0, 0.5 + psi),
                            evidence={
                                "metric": "psi",
                                "current": {"mean": col_fp.mean, "std": col_fp.std,
                                            "min": col_fp.min, "max": col_fp.max,
                                            "null_rate": col_fp.null_rate},
                                "baseline": {"mean": cb.mean_avg, "std": cb.mean_std,
                                             "null_rate": cb.null_rate_avg,
                                             "samples": cb.samples},
                            },
                            suggested_action="investigate upstream extraction; compare distribution to last good run",
                        ))
                        continue
            except Exception:  # noqa: BLE001
                pass

        # Z-score fallback on summary stats (when histogram isn't available
        # or PSI didn't fire but the mean shifted a lot).
        # Require coefficient of variation > 0.5% so we don't fire on tiny
        # absolute differences when the baseline is essentially constant.
        if (
            col_fp.mean is not None
            and cb.mean_avg is not None
            and cb.mean_std is not None
            and cb.mean_std > 0
            and abs(cb.mean_avg) > 1e-9
            and (cb.mean_std / abs(cb.mean_avg)) >= 0.005
        ):
            z = abs(col_fp.mean - cb.mean_avg) / max(cb.mean_std, 1e-9)
            z = z / baseline.confidence.band_multiplier
            if z >= 2.5:
                findings.append(Finding(
                    detector=DetectorName.STATISTICAL.value,
                    title=f"mean drift z={z:.2f} on {col_fp.name}",
                    severity=_z_severity(z),
                    column=col_fp.name,
                    score=round(float(z), 3),
                    rows_affected=int(col_fp.row_count * min(1.0, z / 5)),
                    confidence=min(1.0, 0.4 + z / 5),
                    evidence={
                        "metric": "z_mean",
                        "current_mean": col_fp.mean,
                        "baseline_mean": cb.mean_avg,
                        "baseline_std": cb.mean_std,
                    },
                    suggested_action="check for unit changes, currency conversion, or skew from a single source",
                ))

        # Null-rate jump.
        # Two paths: (a) constant-zero baseline → any meaningful null is anomalous;
        # (b) variable baseline → standard z-score on null rate.
        if col_fp.null_rate is not None and cb.null_rate_avg is not None:
            current = col_fp.null_rate
            base = cb.null_rate_avg
            base_std = cb.null_rate_std or 0.0
            jumped = False
            z = 0.0
            if base_std < 1e-6 and base < 1e-3:
                # Constant-zero baseline. Fire if current is meaningfully > 0.
                if current >= 0.005:
                    jumped = True
                    z = current / 0.005
            elif base_std > 0:
                z = abs(current - base) / max(base_std, 1e-9) / baseline.confidence.band_multiplier
                if z >= 2.0 and current > base + 0.02:
                    jumped = True

            if jumped:
                findings.append(Finding(
                    detector=DetectorName.STATISTICAL.value,
                    title=f"null-rate jump on {col_fp.name} ({current:.1%} vs baseline {base:.1%})",
                    severity=(
                        Severity.CRITICAL.value if current >= 0.05
                        else Severity.HIGH.value if current >= 0.02
                        else Severity.MEDIUM.value
                    ),
                    column=col_fp.name,
                    score=round(float(z), 3),
                    rows_affected=int(col_fp.row_count * max(current - base, 0)),
                    confidence=min(1.0, 0.6 + current * 5),
                    evidence={
                        "metric": "null_rate",
                        "current_null_rate": current,
                        "baseline_null_rate": base,
                        "baseline_null_std": base_std,
                    },
                    suggested_action="check upstream source for missing values or a broken extraction filter",
                ))

    return DetectorResult(
        detector=DetectorName.STATISTICAL.value,
        anomalies_found=bool(findings),
        findings=findings,
        runtime_ms=int((time.time() - started) * 1000),
        metadata={"psi_warn": PSI_WARN, "psi_critical": PSI_CRITICAL,
                  "band_multiplier": baseline.confidence.band_multiplier},
    )
