"""
Build the canonical LLM context object.

The LLM never receives raw rows — only this structured summary. Same shape
regardless of failure type, so the LLM and the dashboard can iterate
predictably. Keeps token counts low: trims long traceback, caps findings.
"""
from __future__ import annotations

import json
from typing import Optional

from ..common.state_store import list_runs
from ..profiler.profile_store import latest_fingerprint_dict


# ---------------------------------------------------------------------------
# Trimmers — keep payloads small and predictable
# ---------------------------------------------------------------------------

def _trim_findings(detector_results: list[dict], *, max_per_detector: int = 5) -> list[dict]:
    out = []
    for d in detector_results:
        slim = {
            "detector": d.get("detector"),
            "anomalies_found": d.get("anomalies_found"),
            "severity": d.get("severity"),
            "runtime_ms": d.get("runtime_ms"),
            "findings": [
                {
                    "title": f.get("title"),
                    "severity": f.get("severity"),
                    "column": f.get("column"),
                    "score": f.get("score"),
                    "rows_affected": f.get("rows_affected"),
                    "confidence": f.get("confidence"),
                    "evidence": f.get("evidence"),
                    "suggested_action": f.get("suggested_action"),
                }
                for f in (d.get("findings") or [])[:max_per_detector]
            ],
        }
        out.append(slim)
    return out


def _trim_traceback(tb: Optional[str], *, max_lines: int = 12) -> Optional[str]:
    if not tb:
        return None
    lines = tb.splitlines()
    if len(lines) <= max_lines:
        return tb
    head = lines[:4]
    tail = lines[-(max_lines - 4):]
    return "\n".join(head + ["    ... (truncated) ..."] + tail)


def _slim_blast_radius(br: dict) -> dict:
    """Drop legacy narrative `summary` — structured lists + criticality are enough for the LLM."""
    if "summary" not in br:
        return br
    return {k: v for k, v in br.items() if k != "summary"}


def _schema_diff(pipeline_id: str, current_columns: list[str]) -> dict:
    """Compare current column list to the most-recent known fingerprint."""
    last = latest_fingerprint_dict(pipeline_id)
    if not last:
        return {"compared": False}
    expected = set(last.keys())
    actual = set(current_columns)
    return {
        "compared": True,
        "removed_columns": sorted(expected - actual),
        "added_columns": sorted(actual - expected),
        "type_changes": [],
    }


def _recent_health_trend(pipeline_id: str, *, n: int = 5) -> list[dict]:
    runs = list_runs(limit=20)
    rel = [r for r in runs if r.get("pipeline_id") == pipeline_id]
    rel.sort(key=lambda r: r.get("started_at", ""), reverse=True)
    out = []
    for r in rel[:n]:
        out.append({
            "run_id": r.get("run_id"),
            "started_at": r.get("started_at"),
            "status": r.get("status"),
            "failure_mode": r.get("failure_mode"),
            "health_score": r.get("health_score"),
        })
    return out


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def build_context(record: dict, *, pipeline_id: str | None = None) -> dict:
    pipeline_id = pipeline_id or record.get("pipeline_id")
    is_hard_failure = record.get("status") == "failed"
    extract_payload = next(
        (t.get("payload", {}) for t in record.get("tasks", []) if t.get("name") == "extract"),
        {},
    )
    columns = []
    cols_payload = extract_payload.get("cols")
    if isinstance(cols_payload, list):
        columns = cols_payload

    context = {
        "pipeline_id": pipeline_id,
        "run_id": record.get("run_id"),
        "started_at": record.get("started_at"),
        "finished_at": record.get("finished_at"),
        "failure_mode_recorded": record.get("failure_mode"),
        "input_file": record.get("input_file"),
        "is_hard_failure": is_hard_failure,
        "failure_class": record.get("failure_class"),
        "failure_explanation": record.get("summary", {}).get("failure_explanation"),
        "failure_message": record.get("failure_message"),
        "failure_traceback": _trim_traceback(record.get("failure_traceback")),
        "failed_task": record.get("summary", {}).get("failed_task"),
        "tasks": [
            {
                "name": t.get("name"),
                "status": t.get("status"),
                "duration_ms": t.get("duration_ms"),
                "error": t.get("error"),
            }
            for t in record.get("tasks", [])
        ],
        "health_score": record.get("health_score"),
        "overall_severity": record.get("summary", {}).get("overall_severity"),
        "confidence_tier": record.get("summary", {}).get("confidence_tier"),
        "detector_results": _trim_findings(record.get("detector_results", [])),
        "blast_radius": _slim_blast_radius(record.get("blast_radius") or {}),
        "recent_health_trend": _recent_health_trend(pipeline_id),
        "schema_diff_vs_last_seen": _schema_diff(pipeline_id, columns),
    }
    return context


def context_as_prompt_block(context: dict) -> str:
    """Compact JSON serialization of the context, ready for prompt injection."""
    return json.dumps(context, indent=2, default=str, sort_keys=True)
