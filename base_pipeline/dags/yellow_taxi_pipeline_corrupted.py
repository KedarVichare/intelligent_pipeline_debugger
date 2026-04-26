"""
Airflow DAG for the hand-crafted corrupted parquet
(`yellow_tripdata_2025-01_corrupted.parquet`).

Shows up in the Airflow UI as its own DAG row so the corrupted-batch demo is
visible alongside the clean monthly pipeline. Hardcoded to that single file —
no `--conf` needed.

Trigger:
  airflow dags trigger yellow_taxi_pipeline_corrupted
"""
from __future__ import annotations

import sys
from datetime import datetime, timedelta
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from airflow import DAG  # type: ignore  # noqa: E402
from airflow.decorators import task  # type: ignore  # noqa: E402

from base_pipeline.runner import run_pipeline  # noqa: E402

CORRUPTED_PARQUET = (
    PROJECT_ROOT
    / "base_pipeline"
    / "data"
    / "corrupted"
    / "yellow_tripdata_2025-01_corrupted.parquet"
)

DEFAULT_ARGS = {
    "owner": "data-platform",
    "retries": 0,
    "retry_delay": timedelta(minutes=2),
    "depends_on_past": False,
}


with DAG(
    dag_id="yellow_taxi_pipeline_corrupted",
    default_args=DEFAULT_ARGS,
    description="Yellow Taxi pipeline against the hand-crafted corrupted Jan 2025 parquet",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["taxi", "debugger-demo", "corrupted"],
) as dag:

    @task(task_id="run_corrupted_pipeline")
    def run_corrupted() -> dict:
        if not CORRUPTED_PARQUET.exists():
            raise FileNotFoundError(
                f"Expected corrupted parquet at {CORRUPTED_PARQUET}. "
                "Generate it first or fix the path."
            )

        # `run_pipeline` already records to the debugger state store on both
        # success and failure paths (via `save_run` + the hard-failure analyzer),
        # so the dashboard sees this run regardless of whether the schema check
        # rejects the extra `cbd_congestion_fee` column.
        record = run_pipeline(
            failure_mode="multi_corrupt",
            input_path=CORRUPTED_PARQUET,
        )

        result = {
            "run_id": record.run_id,
            "status": record.status,
            "health_score": record.health_score,
            "input_file": record.input_file,
        }

        if record.status == "failed":
            raise RuntimeError(
                f"Pipeline marked FAILED for run {record.run_id} "
                f"(health={record.health_score}). See the dashboard for details."
            )

        return result

    run_corrupted()
