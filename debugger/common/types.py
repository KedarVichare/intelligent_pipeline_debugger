"""
Shared dataclasses and enums used across every layer of the debugger.

Keeping these in one place means the profiler, detectors, blast-radius
engine, LLM analyzer, FastAPI layer, and Streamlit dashboard all speak the
same language. Detector findings produced by the statistical detector look
identical in shape to findings produced by the freshness detector, so the
LLM context builder and the dashboard can iterate over them uniformly.
"""
from __future__ import annotations

from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Optional


# ---------------------------------------------------------------------------
# Failure modes — single source of truth for the injection panel and
# anywhere we need to refer to a failure type by name.
# ---------------------------------------------------------------------------

class FailureMode(str, Enum):
    CLEAN = "clean"
    SCHEMA_DRIFT = "schema_drift"
    TYPE_MISMATCH = "type_mismatch"
    NULL_VIOLATION = "null_violation"
    SOURCE_OUTAGE = "source_outage"
    STATISTICAL_CORRUPTION = "statistical_corruption"
    VOLUME_COLLAPSE = "volume_collapse"
    DUPLICATE_INJECTION = "duplicate_injection"
    STALE_DATA = "stale_data"
    LOGICAL_INCONSISTENCY = "logical_inconsistency"
    SILENT_COLUMN_DROP = "silent_column_drop"


FAILURE_MODE_LABELS: dict[str, str] = {
    FailureMode.CLEAN.value: "Clean (no injection)",
    FailureMode.SCHEMA_DRIFT.value: "Schema drift (rename column)",
    FailureMode.TYPE_MISMATCH.value: "Type mismatch (numeric → string)",
    FailureMode.NULL_VIOLATION.value: "Null violation (key column NULL)",
    FailureMode.SOURCE_OUTAGE.value: "Source outage (file unreadable)",
    FailureMode.STATISTICAL_CORRUPTION.value: "Statistical corruption (15% bad fares)",
    FailureMode.VOLUME_COLLAPSE.value: "Volume collapse (50% rows dropped)",
    FailureMode.DUPLICATE_INJECTION.value: "Duplicate injection (10% duplicated)",
    FailureMode.STALE_DATA.value: "Stale data (timestamps shifted back 30d)",
    FailureMode.LOGICAL_INCONSISTENCY.value: "Logical inconsistency (zero distance, high fare)",
    FailureMode.SILENT_COLUMN_DROP.value: "Silent column drop (one column removed)",
}


# ---------------------------------------------------------------------------
# Detector findings
# ---------------------------------------------------------------------------

class Severity(str, Enum):
    CRITICAL = "critical"
    HIGH = "high"
    MEDIUM = "medium"
    LOW = "low"
    INFO = "info"


SEVERITY_RANK = {
    Severity.CRITICAL.value: 0,
    Severity.HIGH.value: 1,
    Severity.MEDIUM.value: 2,
    Severity.LOW.value: 3,
    Severity.INFO.value: 4,
}


class DetectorName(str, Enum):
    STATISTICAL = "statistical"
    VOLUME = "volume"
    LOGICAL = "logical"
    FRESHNESS = "freshness"
    DUPLICATE = "duplicate"
    HARD_FAILURE = "hard_failure_classifier"


@dataclass
class Finding:
    """One anomaly produced by a detector. Always JSON-serialisable."""

    detector: str          # one of DetectorName
    title: str             # short human label, e.g. "PSI 0.42 on fare_amount"
    severity: str          # one of Severity
    column: Optional[str] = None
    score: Optional[float] = None              # PSI, z-score, relative deviation
    rows_affected: Optional[int] = None
    confidence: float = 1.0                    # 0..1 — how sure the detector is
    evidence: dict = field(default_factory=dict)
    suggested_action: Optional[str] = None     # one-line tip for the engineer

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass
class DetectorResult:
    """Wrapper for everything one detector outputs in a single run."""

    detector: str
    anomalies_found: bool
    findings: list[Finding] = field(default_factory=list)
    runtime_ms: int = 0
    error: Optional[str] = None
    metadata: dict = field(default_factory=dict)

    @property
    def severity(self) -> str:
        if not self.findings:
            return Severity.INFO.value
        return min(self.findings, key=lambda f: SEVERITY_RANK.get(f.severity, 9)).severity

    def to_dict(self) -> dict:
        return {
            "detector": self.detector,
            "anomalies_found": self.anomalies_found,
            "severity": self.severity,
            "runtime_ms": self.runtime_ms,
            "error": self.error,
            "metadata": self.metadata,
            "findings": [f.to_dict() for f in self.findings],
        }


# ---------------------------------------------------------------------------
# Pipeline run records
# ---------------------------------------------------------------------------

class RunStatus(str, Enum):
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"


class FailureClass(str, Enum):
    NONE = "none"
    SCHEMA_MISMATCH = "schema_mismatch"
    TYPE_MISMATCH = "type_mismatch"
    NULL_CONSTRAINT = "null_constraint"
    CONNECTION_FAILURE = "connection_failure"
    TRANSFORM_ERROR = "transform_error"
    RESOURCE_EXHAUSTION = "resource_exhaustion"
    UNKNOWN = "unknown"


@dataclass
class TaskExecution:
    name: str
    status: str = RunStatus.RUNNING.value
    started_at: Optional[str] = None
    finished_at: Optional[str] = None
    duration_ms: Optional[int] = None
    error: Optional[str] = None
    payload: dict = field(default_factory=dict)


@dataclass
class PipelineRunRecord:
    run_id: str
    pipeline_id: str
    failure_mode: str
    input_file: str
    started_at: str
    finished_at: Optional[str] = None
    status: str = RunStatus.RUNNING.value
    health_score: Optional[float] = None
    failure_class: str = FailureClass.NONE.value
    failure_message: Optional[str] = None
    failure_traceback: Optional[str] = None
    tasks: list[TaskExecution] = field(default_factory=list)
    detector_results: list[dict] = field(default_factory=list)
    blast_radius: dict = field(default_factory=dict)
    summary: dict = field(default_factory=dict)

    def to_dict(self) -> dict:
        d = asdict(self)
        d["tasks"] = [asdict(t) for t in self.tasks]
        return d


def utcnow_iso() -> str:
    return datetime.now(timezone.utc).isoformat()
