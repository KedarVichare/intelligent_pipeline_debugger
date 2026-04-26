"""
Base pipeline runner — the patient.

Four tasks in strict sequence (matches the Airflow DAG):

  1. extract_task        — read parquet from data/{clean,corrupted}
  2. schema_check_task   — compare incoming schema to last good fingerprint
  3. transform_task      — load raw_trips into the warehouse and run dbt
                           (or the equivalent SQL via DuckDB if dbt subprocess
                            is unavailable / too slow)
  4. load_task           — persist mart tables and finalise the run record

The two callbacks are the wire between this and the debugger:

  trigger_hard_failure_analyzer   — on any task exception
  trigger_soft_failure_analyzer   — after a successful run; runs detectors

Both are pure Python so the same runner is callable from:
  * an Airflow DAG (PythonOperator wrapping each task)
  * the FastAPI /pipeline/trigger endpoint (background thread)
  * direct CLI for offline testing
"""
from __future__ import annotations

import json
import time
import traceback
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

import duckdb
import pandas as pd

from debugger.blast_radius.analyzer import analyze as analyze_blast
from debugger.classifier.hard_failure import classify, explain
from debugger.common.config import DEFAULT_PIPELINE_ID
from debugger.common.paths import (
    DATA_CLEAN, DATA_CORRUPTED, WAREHOUSE_DB, ensure_dirs,
)
from debugger.common.state_store import save_run
from debugger.common.types import (
    FailureClass, FailureMode, PipelineRunRecord, RunStatus, TaskExecution, utcnow_iso,
)
from debugger.detectors import run_all as run_all_detectors, health_score, overall_severity
from debugger.detectors.logical import save_learned_correlations
from debugger.profiler.baseline import build_baseline
from debugger.profiler.fingerprinter import fingerprint_frame
from debugger.profiler.profile_store import (
    latest_fingerprint_dict, record_run, write_fingerprint,
)


# ---------------------------------------------------------------------------
# Path resolution: failure mode → input parquet
# ---------------------------------------------------------------------------

def resolve_input_path(failure_mode: str) -> Path:
    """clean → use a real monthly file; any other mode → the baked variant."""
    if failure_mode == FailureMode.CLEAN.value:
        # Use Dec 2024 as the canonical "current" batch in clean mode
        return DATA_CLEAN / "yellow_tripdata_2024-12.parquet"
    # Support custom multi-corruption test file
    if failure_mode == "multi_corrupt":
        return DATA_CORRUPTED / "all_soft_failures.parquet"
    return DATA_CORRUPTED / f"{failure_mode}.parquet"


# ---------------------------------------------------------------------------
# Tasks
# ---------------------------------------------------------------------------

class TaskFailure(Exception):
    """Wraps the underlying exception with the task name + classified category."""
    def __init__(self, task: str, error: Exception, failure_class: str):
        super().__init__(str(error))
        self.task = task
        self.failure_class = failure_class
        self.original = error
        self.tb = traceback.format_exc()


@contextmanager
def _task(record: PipelineRunRecord, name: str):
    te = TaskExecution(name=name, started_at=utcnow_iso())
    record.tasks.append(te)
    started = time.time()
    try:
        yield te
        te.status = RunStatus.SUCCESS.value
    except TaskFailure:
        te.status = RunStatus.FAILED.value
        raise
    except Exception as e:  # noqa: BLE001
        te.status = RunStatus.FAILED.value
        te.error = f"{type(e).__name__}: {e}"
        cls = classify(str(e), traceback.format_exc())
        raise TaskFailure(name, e, cls) from e
    finally:
        te.finished_at = utcnow_iso()
        te.duration_ms = int((time.time() - started) * 1000)


def task_extract(input_path: Path) -> tuple[pd.DataFrame, dict]:
    """Read parquet from disk; surface a connection failure if the source is missing."""
    if not input_path.exists():
        # source_outage simulation (we delete the parquet and drop a .missing marker)
        marker = input_path.with_suffix(".missing")
        msg = f"input file not found: {input_path}"
        if marker.exists():
            msg = f"source outage — file unreachable ({input_path.name})"
        raise FileNotFoundError(msg)
    df = pd.read_parquet(input_path)
    return df, {"input_path": str(input_path), "rows": len(df), "cols": df.shape[1]}


def task_schema_check(df: pd.DataFrame, pipeline_id: str) -> dict:
    """Compare current columns to baseline schema. Hard-fail on ANY schema deviation.
    
    Baseline is immutable and represents the validated schema. Any deviation—
    missing OR added columns—indicates a real issue that requires investigation.
    """
    last = latest_fingerprint_dict(pipeline_id)
    if not last:
        # Cold start — nothing to compare against; pass with a note
        return {"compared": False, "reason": "no prior fingerprint", "columns": list(df.columns)}
    expected_cols = set(last.keys())
    actual_cols = set(df.columns)
    missing = sorted(expected_cols - actual_cols)
    added = sorted(actual_cols - expected_cols)
    
    # STRICT schema validation: baseline is immutable
    if missing:
        raise KeyError(
            f"schema mismatch — missing columns {missing}; expected {len(expected_cols)}, got {len(actual_cols)}"
        )
    if added:
        raise KeyError(
            f"schema drift — unexpected columns added {added}; baseline has {len(expected_cols)} columns, data has {len(actual_cols)}"
        )
    
    return {
        "compared": True,
        "missing_columns": missing,
        "added_columns": added,
        "column_count": len(df.columns),
    }


def task_transform(df: pd.DataFrame, *, run_id: str) -> tuple[pd.DataFrame, dict]:
    """Load raw_trips into DuckDB and materialise the three marts in-process."""
    ensure_dirs()
    # We attempt direct SQL via DuckDB instead of subprocess-ing dbt for speed.
    # The dbt project on disk is identical and remains the source of truth for
    # docs/lineage; this keeps the demo loop sub-second.
    con = duckdb.connect(str(WAREHOUSE_DB))
    try:
        con.execute("CREATE SCHEMA IF NOT EXISTS main;")
        con.register("incoming_trips", df)
        con.execute("CREATE OR REPLACE TABLE main.raw_trips AS SELECT * FROM incoming_trips;")

        # stg_yellow_trips equivalent
        con.execute(
            """
            CREATE OR REPLACE VIEW main.stg_yellow_trips AS
            SELECT
                CAST(VendorID AS INTEGER)              AS vendor_id,
                CAST(tpep_pickup_datetime AS TIMESTAMP) AS pickup_at,
                CAST(tpep_dropoff_datetime AS TIMESTAMP) AS dropoff_at,
                CAST(passenger_count AS DOUBLE)        AS passenger_count,
                CAST(trip_distance AS DOUBLE)          AS trip_distance,
                CAST(PULocationID AS INTEGER)          AS pickup_location_id,
                CAST(DOLocationID AS INTEGER)          AS dropoff_location_id,
                CAST(fare_amount AS DOUBLE)            AS fare_amount,
                CAST(total_amount AS DOUBLE)           AS total_amount,
                CAST(tip_amount AS DOUBLE)             AS tip_amount
            FROM main.raw_trips
            WHERE tpep_pickup_datetime IS NOT NULL
            """
        )

        # daily_revenue
        con.execute(
            """
            CREATE OR REPLACE TABLE main.daily_revenue AS
            SELECT CAST(pickup_at AS DATE) AS trip_date,
                   COUNT(*) AS trip_count,
                   SUM(total_amount) AS revenue,
                   SUM(fare_amount) AS fare_revenue,
                   SUM(tip_amount) AS tip_revenue,
                   AVG(trip_distance) AS avg_distance
            FROM main.stg_yellow_trips
            GROUP BY 1 ORDER BY 1
            """
        )
        # revenue_by_zone
        con.execute(
            """
            CREATE OR REPLACE TABLE main.revenue_by_zone AS
            SELECT pickup_location_id,
                   COUNT(*) AS trip_count,
                   SUM(total_amount) AS revenue,
                   AVG(trip_distance) AS avg_distance,
                   AVG(fare_amount) AS avg_fare
            FROM main.stg_yellow_trips
            WHERE pickup_location_id IS NOT NULL
            GROUP BY 1 ORDER BY revenue DESC
            """
        )
        # trip_counts_by_hour
        con.execute(
            """
            CREATE OR REPLACE TABLE main.trip_counts_by_hour AS
            SELECT CAST(EXTRACT(HOUR FROM pickup_at) AS INTEGER) AS pickup_hour,
                   COUNT(*) AS trip_count,
                   AVG(total_amount) AS avg_revenue,
                   AVG(passenger_count) AS avg_passengers
            FROM main.stg_yellow_trips
            GROUP BY 1 ORDER BY 1
            """
        )

        # Tag the latest run for the business dashboard
        con.execute(
            "CREATE OR REPLACE TABLE main.last_run AS SELECT ? AS run_id, ? AS loaded_at",
            [run_id, utcnow_iso()],
        )

        cleaned_rows = con.execute("SELECT COUNT(*) FROM main.stg_yellow_trips").fetchone()[0]
    finally:
        con.close()

    return df, {
        "warehouse": str(WAREHOUSE_DB),
        "stg_yellow_trips_rows": int(cleaned_rows),
        "marts": ["daily_revenue", "revenue_by_zone", "trip_counts_by_hour"],
    }


def task_load(df: pd.DataFrame, *, run_id: str, pipeline_id: str) -> dict:
    """Finalise the load: snapshot the new fingerprint into the profile store."""
    fp = fingerprint_frame(df, pipeline_id=pipeline_id, captured_at=utcnow_iso())
    write_fingerprint(run_id=run_id, fingerprint=fp)
    return {"columns_profiled": fp.column_count, "rows_profiled": fp.row_count}


# ---------------------------------------------------------------------------
# Soft failure analyzer (runs detectors on a successful batch)
# ---------------------------------------------------------------------------

def trigger_soft_failure_analyzer(record: PipelineRunRecord, df: pd.DataFrame) -> None:
    fp = fingerprint_frame(df, pipeline_id=record.pipeline_id, captured_at=record.finished_at or utcnow_iso())
    baseline = build_baseline(record.pipeline_id)

    if not baseline.confidence.detect:
        record.summary["confidence_tier"] = baseline.confidence.__dict__
        record.summary["detectors_skipped"] = "learning mode (insufficient history)"
        record.detector_results = []
        record.health_score = 100.0
        return

    results = run_all_detectors(fingerprint=fp, baseline=baseline, df=df)
    record.detector_results = [r.to_dict() for r in results]
    record.health_score = health_score(results)
    record.summary["confidence_tier"] = baseline.confidence.__dict__
    record.summary["overall_severity"] = overall_severity(results)
    record.summary["detectors_run"] = [r.detector for r in results]

    # blast radius based on anomalous columns
    anomalous_cols = sorted({
        f["column"] for r in record.detector_results for f in r["findings"]
        if f.get("column")
    })
    record.blast_radius = analyze_blast(record.pipeline_id, anomalous_cols)

    # On every clean run, refresh the learned correlations. On the first few
    # runs this just bootstraps the logical detector; on later runs it
    # adapts to seasonal correlation shifts.
    if record.failure_mode == FailureMode.CLEAN.value:
        save_learned_correlations(record.pipeline_id, df)
        record.summary["learned_correlations_updated"] = True


# ---------------------------------------------------------------------------
# Hard failure analyzer
# ---------------------------------------------------------------------------

def trigger_hard_failure_analyzer(record: PipelineRunRecord, exc: TaskFailure) -> None:
    record.status = RunStatus.FAILED.value
    record.failure_class = exc.failure_class
    record.failure_message = str(exc.original)
    record.failure_traceback = exc.tb
    record.summary["failure_explanation"] = explain(exc.failure_class)
    record.summary["failed_task"] = exc.task
    record.health_score = 0.0


# ---------------------------------------------------------------------------
# Top-level entry point
# ---------------------------------------------------------------------------

def run_pipeline(
    *,
    failure_mode: str = FailureMode.CLEAN.value,
    pipeline_id: str = DEFAULT_PIPELINE_ID,
    input_path: Optional[Path] = None,
    record_to_profile_store: bool = True,
) -> PipelineRunRecord:
    ensure_dirs()
    run_id = f"run_{int(time.time() * 1000)}_{uuid.uuid4().hex[:6]}"
    if input_path is None:
        input_path = resolve_input_path(failure_mode)

    record = PipelineRunRecord(
        run_id=run_id,
        pipeline_id=pipeline_id,
        failure_mode=failure_mode,
        input_file=str(input_path),
        started_at=utcnow_iso(),
    )
    save_run(record.to_dict())

    df: Optional[pd.DataFrame] = None
    try:
        with _task(record, "extract") as t:
            df, meta = task_extract(input_path)
            t.payload = meta
        with _task(record, "schema_check") as t:
            t.payload = task_schema_check(df, pipeline_id)
        with _task(record, "transform") as t:
            df, meta = task_transform(df, run_id=run_id)
            t.payload = meta
        with _task(record, "load") as t:
            t.payload = task_load(df, run_id=run_id, pipeline_id=pipeline_id)

        record.status = RunStatus.SUCCESS.value
        record.finished_at = utcnow_iso()
        if record_to_profile_store:
            record_run(
                pipeline_id=pipeline_id, run_id=run_id,
                started_at=record.started_at, finished_at=record.finished_at,
                status=RunStatus.SUCCESS.value, failure_mode=failure_mode,
                row_count=int(len(df)), column_count=int(df.shape[1]),
            )
        # Soft-failure detectors fire AFTER a successful pipeline.
        trigger_soft_failure_analyzer(record, df)

    except TaskFailure as exc:
        record.finished_at = utcnow_iso()
        trigger_hard_failure_analyzer(record, exc)
        record_run(
            pipeline_id=pipeline_id, run_id=run_id,
            started_at=record.started_at, finished_at=record.finished_at,
            status=RunStatus.FAILED.value, failure_mode=failure_mode,
            row_count=int(len(df)) if df is not None else 0,
            column_count=int(df.shape[1]) if df is not None else 0,
            health_score=0.0,
        )

    finally:
        save_run(record.to_dict())

    # Slack notify (best-effort, never raises)
    try:
        from debugger.llm_engine.slack_notifier import notify_run
        notify_run(record.to_dict())
    except Exception:  # noqa: BLE001
        pass

    return record


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main() -> None:
    import argparse
    p = argparse.ArgumentParser(description="Run the taxi base pipeline")
    p.add_argument("--mode", default=FailureMode.CLEAN.value,
                   choices=[m.value for m in FailureMode])
    p.add_argument("--pipeline", default=DEFAULT_PIPELINE_ID)
    args = p.parse_args()

    rec = run_pipeline(failure_mode=args.mode, pipeline_id=args.pipeline)
    print(json.dumps(rec.to_dict(), indent=2, default=str))


if __name__ == "__main__":
    main()
