"""
FastAPI control plane for the debugger.

Endpoints (10):
  GET  /health
  GET  /runs                     list recent runs
  GET  /runs/{run_id}            single run detail
  GET  /runs/latest              shortcut for the dashboard hero card
  GET  /runs/{run_id}/analysis   cached LLM analysis (live or heuristic)
  POST /runs/{run_id}/reanalyze  force a fresh LLM call
  POST /runs/trigger             kick off a new pipeline run (mode=clean | failure_mode)
  POST /chat                     conversational follow-up grounded on a run
  GET  /pipeline/graph           dependency graph as JSON for the dashboard
  GET  /incidents                resolved incident history
  POST /incidents                append a new incident note
"""
from __future__ import annotations

from typing import Optional

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

from ..common.config import DEFAULT_PIPELINE_ID
from ..common.paths import DEPENDENCY_GRAPH
from ..common.state_store import (
    list_runs,
    load_run,
    latest_run,
    list_incidents,
    append_incident,
    mute_run,
    is_run_muted,
)
from ..common.types import FailureMode
from ..blast_radius.graph import load_raw, reload as reload_graph, to_networkx
from ..llm_engine.analyzer import analyze_run
from ..llm_engine.chat import chat as llm_chat, QUICK_QUESTIONS


app = FastAPI(title="Pipeline Debugger API", version="0.1.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # Streamlit dashboard runs on 8501
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ---------------------------------------------------------------------------
# Request models
# ---------------------------------------------------------------------------

class TriggerRequest(BaseModel):
    failure_mode: str = Field(default=FailureMode.CLEAN.value)
    pipeline_id: str = Field(default=DEFAULT_PIPELINE_ID)
    input_path: Optional[str] = None


class ChatRequest(BaseModel):
    message: str
    history: list[dict] = []
    run_id: Optional[str] = None


class IncidentRequest(BaseModel):
    run_id: str
    severity: str
    summary: str
    note: str
    resolved_by: str = "engineer"


# ---------------------------------------------------------------------------
# Health
# ---------------------------------------------------------------------------

@app.get("/health")
def health():
    return {"status": "ok", "pipeline_id": DEFAULT_PIPELINE_ID}


# ---------------------------------------------------------------------------
# Runs
# ---------------------------------------------------------------------------

@app.get("/runs")
def get_runs(limit: int = 30):
    return {"runs": list_runs(limit=limit)}


@app.get("/runs/latest")
def get_latest():
    r = latest_run()
    if not r:
        raise HTTPException(status_code=404, detail="no runs recorded yet")
    return r


@app.get("/runs/{run_id}")
def get_run(run_id: str):
    r = load_run(run_id)
    if not r:
        raise HTTPException(status_code=404, detail=f"run {run_id} not found")
    return r


@app.get("/runs/{run_id}/analysis")
def get_analysis(run_id: str):
    r = load_run(run_id)
    if not r:
        raise HTTPException(status_code=404, detail=f"run {run_id} not found")
    return analyze_run(r).to_dict()


@app.post("/runs/{run_id}/reanalyze")
def reanalyze(run_id: str):
    r = load_run(run_id)
    if not r:
        raise HTTPException(status_code=404, detail=f"run {run_id} not found")
    return analyze_run(r, force=True).to_dict()


@app.post("/runs/trigger")
def trigger(req: TriggerRequest):
    # Lazy import — avoids loading pandas at server startup.
    from base_pipeline.runner import run_pipeline
    from pathlib import Path

    input_path = Path(req.input_path) if req.input_path else None
    try:
        rec = run_pipeline(
            failure_mode=req.failure_mode,
            pipeline_id=req.pipeline_id,
            input_path=input_path,
        )
    except Exception as e:  # noqa: BLE001
        raise HTTPException(status_code=500, detail=str(e))
    return {
        "run_id": rec.run_id,
        "status": rec.status,
        "health_score": rec.health_score,
        "failure_class": rec.failure_class,
    }


# ---------------------------------------------------------------------------
# Chat
# ---------------------------------------------------------------------------

@app.post("/chat")
def chat(req: ChatRequest):
    record = load_run(req.run_id) if req.run_id else (latest_run() or {})
    if not record:
        raise HTTPException(status_code=404, detail="no run state available for chat")
    out = llm_chat(req.message, history=req.history, run=record)
    out["quick_questions"] = QUICK_QUESTIONS
    return out


# ---------------------------------------------------------------------------
# Pipeline graph
# ---------------------------------------------------------------------------

@app.get("/pipeline/graph")
def pipeline_graph(pipeline_id: str = DEFAULT_PIPELINE_ID, refresh: bool = False):
    if refresh:
        reload_graph()
    raw = load_raw().get("pipelines", {}).get(pipeline_id)
    if not raw:
        raise HTTPException(status_code=404, detail=f"pipeline {pipeline_id} not registered")
    g = to_networkx(pipeline_id)
    nodes = [{"id": n, **g.nodes[n]} for n in g.nodes]
    edges = [{"source": u, "target": v} for u, v in g.edges]
    return {"pipeline_id": pipeline_id, "raw": raw, "nodes": nodes, "edges": edges}


# ---------------------------------------------------------------------------
# Incidents
# ---------------------------------------------------------------------------

@app.get("/incidents")
def get_incidents(limit: int = 100):
    return {"incidents": list_incidents(limit=limit)}


@app.post("/incidents")
def post_incident(req: IncidentRequest):
    from datetime import datetime, timezone
    record = req.model_dump()
    record["resolved_at"] = datetime.now(timezone.utc).isoformat()
    append_incident(record)
    return {"ok": True, "record": record}


# ---------------------------------------------------------------------------
# Slack alert mute (cancel a scheduled soft-failure post within the 60s window)
# ---------------------------------------------------------------------------

class MuteRequest(BaseModel):
    run_id: str
    reason: str = "engineer dismissed in dashboard"


@app.post("/alerts/mute")
def mute_alert(req: MuteRequest):
    mute_run(req.run_id, reason=req.reason)
    return {"ok": True, "muted": req.run_id, "is_muted": is_run_muted(req.run_id)}
