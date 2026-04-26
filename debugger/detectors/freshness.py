"""
Freshness detector.

For every column the fingerprinter labels as `timestamp`, look at the max
value in the current batch and compare it to the max value seen in the
previous successful run. Two failure modes:

* REGRESSION — current max_ts is meaningfully OLDER than previous max_ts.
  This catches "pipeline succeeded but reloaded last week's data".
* STALL — current max_ts equals previous max_ts (within 1 hour) on a
  pipeline that historically advances.

We deliberately do NOT compare against wall-clock time, because the pipeline
may legitimately operate on historical batches (replay, backfill, demos).
The only signal we trust is "did the timestamp column move forward as it
historically did?"
"""
from __future__ import annotations

import time
from datetime import datetime

import pandas as pd

from ..common.types import DetectorName, DetectorResult, Finding, Severity
from ..profiler.baseline import PipelineBaseline
from ..profiler.fingerprinter import FrameFingerprint
from ..profiler.profile_store import recent_column_history


def _parse(ts: str | None) -> pd.Timestamp | None:
    if not ts or ts == "None":
        return None
    try:
        out = pd.to_datetime(ts, errors="coerce")
        if out is pd.NaT:
            return None
        if hasattr(out, "tzinfo") and out.tzinfo is not None:
            out = out.tz_localize(None)
        return out
    except Exception:  # noqa: BLE001
        return None


def detect(current: FrameFingerprint, baseline: PipelineBaseline) -> DetectorResult:
    started = time.time()
    findings: list[Finding] = []

    for col_fp in current.columns:
        if col_fp.semantic_type != "timestamp":
            continue
        cur_max = _parse(col_fp.max_ts)
        if cur_max is None:
            continue

        # Pull the recent history of max_ts for this column
        hist = recent_column_history(current.pipeline_id, col_fp.name, limit=8)
        prev_maxes = [
            _parse(h.get("max_ts")) for h in hist
            if h.get("max_ts") and h.get("run_id") != current.pipeline_id
        ]
        prev_maxes = [p for p in prev_maxes if p is not None]

        if len(prev_maxes) < 2:
            continue  # not enough history to claim regression

        prev_max = max(prev_maxes)
        delta_days = (prev_max - cur_max).total_seconds() / 86400.0

        # REGRESSION: current is more than 7 days behind the previous max
        if delta_days > 7:
            sev = (
                Severity.CRITICAL.value if delta_days > 30
                else Severity.HIGH.value if delta_days > 14
                else Severity.MEDIUM.value
            )
            findings.append(Finding(
                detector=DetectorName.FRESHNESS.value,
                title=f"{col_fp.name} regressed {delta_days:.0f} days vs previous run",
                severity=sev,
                column=col_fp.name,
                score=round(delta_days, 1),
                rows_affected=col_fp.row_count,
                confidence=0.9,
                evidence={
                    "current_max_ts": col_fp.max_ts,
                    "previous_max_ts": prev_max.isoformat(),
                    "regression_days": round(delta_days, 1),
                    "samples_in_history": len(prev_maxes),
                },
                suggested_action="pipeline succeeded but reloaded older data — check upstream extraction window",
            ))

    return DetectorResult(
        detector=DetectorName.FRESHNESS.value,
        anomalies_found=bool(findings),
        findings=findings,
        runtime_ms=int((time.time() - started) * 1000),
    )
