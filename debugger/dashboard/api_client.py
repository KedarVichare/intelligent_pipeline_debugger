"""Tiny HTTP client wrapping the FastAPI server."""
from __future__ import annotations

import os
from typing import Optional

import httpx

API_BASE = os.environ.get("PIPELINE_API_BASE", "http://127.0.0.1:8000")
_TIMEOUT = httpx.Timeout(120.0, connect=5.0)


def _client() -> httpx.Client:
    return httpx.Client(base_url=API_BASE, timeout=_TIMEOUT)


def list_runs(limit: int = 30) -> list[dict]:
    with _client() as c:
        r = c.get("/runs", params={"limit": limit})
        r.raise_for_status()
        return r.json().get("runs", [])


def latest_run() -> Optional[dict]:
    with _client() as c:
        r = c.get("/runs/latest")
        if r.status_code == 404:
            return None
        r.raise_for_status()
        return r.json()


def get_run(run_id: str) -> Optional[dict]:
    with _client() as c:
        r = c.get(f"/runs/{run_id}")
        if r.status_code == 404:
            return None
        r.raise_for_status()
        return r.json()


def get_analysis(run_id: str) -> dict:
    with _client() as c:
        r = c.get(f"/runs/{run_id}/analysis")
        r.raise_for_status()
        return r.json()


def reanalyze(run_id: str) -> dict:
    with _client() as c:
        r = c.post(f"/runs/{run_id}/reanalyze")
        r.raise_for_status()
        return r.json()


def trigger(failure_mode: str, *, pipeline_id: str | None = None) -> dict:
    payload = {"failure_mode": failure_mode}
    if pipeline_id:
        payload["pipeline_id"] = pipeline_id
    with _client() as c:
        r = c.post("/runs/trigger", json=payload)
        r.raise_for_status()
        return r.json()


def chat(message: str, *, run_id: str | None = None, history: list[dict] | None = None) -> dict:
    with _client() as c:
        r = c.post("/chat", json={"message": message, "run_id": run_id, "history": history or []})
        r.raise_for_status()
        return r.json()


def pipeline_graph(pipeline_id: Optional[str] = None) -> dict:
    params = {"pipeline_id": pipeline_id} if pipeline_id else {}
    with _client() as c:
        r = c.get("/pipeline/graph", params=params)
        r.raise_for_status()
        return r.json()


def list_incidents(limit: int = 100) -> list[dict]:
    with _client() as c:
        r = c.get("/incidents", params={"limit": limit})
        r.raise_for_status()
        return r.json().get("incidents", [])


def post_incident(payload: dict) -> dict:
    with _client() as c:
        r = c.post("/incidents", json=payload)
        r.raise_for_status()
        return r.json()


def mute_alert(run_id: str, *, reason: str = "engineer dismissed") -> dict:
    with _client() as c:
        r = c.post("/alerts/mute", json={"run_id": run_id, "reason": reason})
        r.raise_for_status()
        return r.json()
