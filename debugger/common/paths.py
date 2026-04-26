"""Centralised filesystem paths so every module agrees on where state lives."""
from __future__ import annotations

from pathlib import Path

# repo root: /Users/.../pipeline_debugger
ROOT = Path(__file__).resolve().parents[2]

# base pipeline ("the patient")
BASE_PIPELINE = ROOT / "base_pipeline"
DAGS_DIR = BASE_PIPELINE / "dags"
DBT_PROJECT = BASE_PIPELINE / "dbt_project"
DATA_DIR = BASE_PIPELINE / "data"
DATA_RAW = DATA_DIR / "raw"
DATA_CLEAN = DATA_DIR / "clean"
DATA_CORRUPTED = DATA_DIR / "corrupted"
DATA_OUTPUT = DATA_DIR / "output"

# debugger ("the doctor") — runtime state lives here
DEBUGGER = ROOT / "debugger"
STATE_DIR = DEBUGGER / "state"
RUNS_DIR = STATE_DIR / "runs"
ANALYSES_DIR = STATE_DIR / "analyses"
INCIDENTS_FILE = STATE_DIR / "incidents.jsonl"

# DuckDB warehouses
PROFILES_DB = STATE_DIR / "profiles.duckdb"      # historical column profiles
WAREHOUSE_DB = STATE_DIR / "warehouse.duckdb"    # dbt target / business marts
LINEAGE_DB = STATE_DIR / "lineage.duckdb"        # audit trail

# graph + config
DEPENDENCY_GRAPH = STATE_DIR / "pipeline_graph.json"


def ensure_dirs() -> None:
    for p in [
        DATA_RAW, DATA_CLEAN, DATA_CORRUPTED, DATA_OUTPUT,
        STATE_DIR, RUNS_DIR, ANALYSES_DIR,
    ]:
        p.mkdir(parents=True, exist_ok=True)
