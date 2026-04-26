"""
Persisted run + incident state.

Every component (orchestrator, FastAPI, Slack notifier, dashboard) reads and
writes through this module so the on-disk format stays consistent. JSON on
disk is intentionally simple — easy to grep, diff, and inspect during a demo.
"""
from __future__ import annotations

import json
import threading
from pathlib import Path
from typing import Optional

from .paths import RUNS_DIR, ANALYSES_DIR, INCIDENTS_FILE, STATE_DIR, ensure_dirs

_LOCK = threading.Lock()
_MUTES_DIR = STATE_DIR / "mutes"


def _atomic_write_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, indent=2, default=str))
    tmp.replace(path)


# ---------------------------------------------------------------------------
# Pipeline runs
# ---------------------------------------------------------------------------

def save_run(run: dict) -> Path:
    ensure_dirs()
    path = RUNS_DIR / f"{run['run_id']}.json"
    with _LOCK:
        _atomic_write_json(path, run)
    return path


def load_run(run_id: str) -> Optional[dict]:
    path = RUNS_DIR / f"{run_id}.json"
    if not path.exists():
        return None
    return json.loads(path.read_text())


def list_runs(limit: int = 30) -> list[dict]:
    ensure_dirs()
    files = sorted(RUNS_DIR.glob("*.json"), key=lambda p: p.stat().st_mtime, reverse=True)
    return [json.loads(f.read_text()) for f in files[:limit]]


def latest_run() -> Optional[dict]:
    runs = list_runs(limit=1)
    return runs[0] if runs else None


# ---------------------------------------------------------------------------
# LLM analyses (cached so re-opening a run doesn't re-spend tokens)
# ---------------------------------------------------------------------------

def save_analysis(run_id: str, analysis: dict) -> Path:
    ensure_dirs()
    path = ANALYSES_DIR / f"{run_id}.json"
    with _LOCK:
        _atomic_write_json(path, analysis)
    return path


def load_analysis(run_id: str) -> Optional[dict]:
    path = ANALYSES_DIR / f"{run_id}.json"
    if not path.exists():
        return None
    return json.loads(path.read_text())


# ---------------------------------------------------------------------------
# Incident history (resolved by an engineer with a note)
# ---------------------------------------------------------------------------

def append_incident(record: dict) -> None:
    ensure_dirs()
    with _LOCK:
        with INCIDENTS_FILE.open("a") as f:
            f.write(json.dumps(record, default=str) + "\n")


def list_incidents(limit: int = 100) -> list[dict]:
    if not INCIDENTS_FILE.exists():
        return []
    lines = INCIDENTS_FILE.read_text().splitlines()
    out = [json.loads(line) for line in lines if line.strip()]
    out.sort(key=lambda r: r.get("resolved_at", ""), reverse=True)
    return out[:limit]


# ---------------------------------------------------------------------------
# Soft-alert mutes
# Engineer dismisses an alert in the dashboard during the 60-second deferral
# window; we drop a marker file the deferred Slack post checks.
# ---------------------------------------------------------------------------

def mute_run(run_id: str, *, reason: str = "") -> None:
    _MUTES_DIR.mkdir(parents=True, exist_ok=True)
    (_MUTES_DIR / f"{run_id}.json").write_text(json.dumps({"reason": reason}, default=str))


def is_run_muted(run_id: str) -> bool:
    return (_MUTES_DIR / f"{run_id}.json").exists()
