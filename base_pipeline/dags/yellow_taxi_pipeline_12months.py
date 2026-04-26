"""
Airflow DAG for running the Yellow Taxi pipeline across all 12 months of 2024.

This DAG runs the full pipeline for each month (Jan-Dec) sequentially.
All runs use clean data (no failure injection).

Triggered with: airflow dags trigger yellow_taxi_pipeline_12months
"""
from __future__ import annotations

import sys
from datetime import datetime, timedelta
from pathlib import Path

# Make the debugger + base_pipeline packages importable inside the Airflow worker.
PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from airflow import DAG  # type: ignore  # noqa: E402
from airflow.decorators import task  # type: ignore  # noqa: E402

from base_pipeline.runner import (  # noqa: E402
    run_pipeline,
)
from debugger.common.paths import DATA_CLEAN  # noqa: E402
from debugger.common.types import FailureMode  # noqa: E402

DEFAULT_ARGS = {
    "owner": "data-platform",
    "retries": 0,
    "retry_delay": timedelta(minutes=2),
    "depends_on_past": False,
}


with DAG(
    dag_id="yellow_taxi_pipeline_12months",
    default_args=DEFAULT_ARGS,
    description="Yellow Taxi 12-month batch pipeline — all months sequentially",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["taxi", "debugger-demo", "12months"],
) as dag:

    @task(task_id="run_2024_01")
    def run_jan():
        result = run_pipeline(
            failure_mode=FailureMode.CLEAN.value,
            input_path=DATA_CLEAN / "yellow_tripdata_2024-01.parquet"
        )
        return {"month": "2024-01", "status": result.status, "health": result.health_score}

    @task(task_id="run_2024_02")
    def run_feb():
        result = run_pipeline(
            failure_mode=FailureMode.CLEAN.value,
            input_path=DATA_CLEAN / "yellow_tripdata_2024-02.parquet"
        )
        return {"month": "2024-02", "status": result.status, "health": result.health_score}

    @task(task_id="run_2024_03")
    def run_mar():
        result = run_pipeline(
            failure_mode=FailureMode.CLEAN.value,
            input_path=DATA_CLEAN / "yellow_tripdata_2024-03.parquet"
        )
        return {"month": "2024-03", "status": result.status, "health": result.health_score}

    @task(task_id="run_2024_04")
    def run_apr():
        result = run_pipeline(
            failure_mode=FailureMode.CLEAN.value,
            input_path=DATA_CLEAN / "yellow_tripdata_2024-04.parquet"
        )
        return {"month": "2024-04", "status": result.status, "health": result.health_score}

    @task(task_id="run_2024_05")
    def run_may():
        result = run_pipeline(
            failure_mode=FailureMode.CLEAN.value,
            input_path=DATA_CLEAN / "yellow_tripdata_2024-05.parquet"
        )
        return {"month": "2024-05", "status": result.status, "health": result.health_score}

    @task(task_id="run_2024_06")
    def run_jun():
        result = run_pipeline(
            failure_mode=FailureMode.CLEAN.value,
            input_path=DATA_CLEAN / "yellow_tripdata_2024-06.parquet"
        )
        return {"month": "2024-06", "status": result.status, "health": result.health_score}

    @task(task_id="run_2024_07")
    def run_jul():
        result = run_pipeline(
            failure_mode=FailureMode.CLEAN.value,
            input_path=DATA_CLEAN / "yellow_tripdata_2024-07.parquet"
        )
        return {"month": "2024-07", "status": result.status, "health": result.health_score}

    @task(task_id="run_2024_08")
    def run_aug():
        result = run_pipeline(
            failure_mode=FailureMode.CLEAN.value,
            input_path=DATA_CLEAN / "yellow_tripdata_2024-08.parquet"
        )
        return {"month": "2024-08", "status": result.status, "health": result.health_score}

    @task(task_id="run_2024_09")
    def run_sep():
        result = run_pipeline(
            failure_mode=FailureMode.CLEAN.value,
            input_path=DATA_CLEAN / "yellow_tripdata_2024-09.parquet"
        )
        return {"month": "2024-09", "status": result.status, "health": result.health_score}

    @task(task_id="run_2024_10")
    def run_oct():
        result = run_pipeline(
            failure_mode=FailureMode.CLEAN.value,
            input_path=DATA_CLEAN / "yellow_tripdata_2024-10.parquet"
        )
        return {"month": "2024-10", "status": result.status, "health": result.health_score}

    @task(task_id="run_2024_11")
    def run_nov():
        result = run_pipeline(
            failure_mode=FailureMode.CLEAN.value,
            input_path=DATA_CLEAN / "yellow_tripdata_2024-11.parquet"
        )
        return {"month": "2024-11", "status": result.status, "health": result.health_score}

    @task(task_id="run_2024_12")
    def run_dec():
        result = run_pipeline(
            failure_mode=FailureMode.CLEAN.value,
            input_path=DATA_CLEAN / "yellow_tripdata_2024-12.parquet"
        )
        return {"month": "2024-12", "status": result.status, "health": result.health_score}

    @task(task_id="summarize")
    def summarize_results(r1, r2, r3, r4, r5, r6, r7, r8, r9, r10, r11, r12):
        results = [r1, r2, r3, r4, r5, r6, r7, r8, r9, r10, r11, r12]
        print("\n" + "="*80)
        print("                    12-MONTH PIPELINE COMPLETE")
        print("="*80)
        for r in results:
            status_icon = "✅" if r["status"] == "passed" else "❌"
            print(f"{status_icon} {r['month']}: {r['status'].upper():8s} | health={r['health']:.0f}/100")
        print("="*80)
        return results

    # Chain all tasks sequentially
    r1 = run_jan()
    r2 = run_feb()
    r3 = run_mar()
    r4 = run_apr()
    r5 = run_may()
    r6 = run_jun()
    r7 = run_jul()
    r8 = run_aug()
    r9 = run_sep()
    r10 = run_oct()
    r11 = run_nov()
    r12 = run_dec()

    # Summarize after all complete
    summarize_results(r1, r2, r3, r4, r5, r6, r7, r8, r9, r10, r11, r12)
