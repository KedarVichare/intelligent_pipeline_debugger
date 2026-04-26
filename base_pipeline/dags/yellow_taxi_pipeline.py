"""
Airflow DAG for the Yellow Taxi pipeline.

Runs the same `base_pipeline.runner` we use from the CLI and the FastAPI
trigger endpoint. The injected failure mode is read from the DAG run's
`conf` dictionary so the demo can switch modes from the Airflow UI.

To bring up Airflow locally:
  AIRFLOW_HOME=$PWD/.airflow airflow standalone

Then trigger with:
  airflow dags trigger yellow_taxi_pipeline --conf '{"failure_mode":"schema_drift"}'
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
    TaskFailure,
    resolve_input_path,
    task_extract,
    task_schema_check,
    task_transform,
    task_load,
    trigger_soft_failure_analyzer,
    trigger_hard_failure_analyzer,
)
from debugger.common.config import DEFAULT_PIPELINE_ID  # noqa: E402
from debugger.common.state_store import save_run  # noqa: E402
from debugger.common.types import (  # noqa: E402
    FailureMode,
    PipelineRunRecord,
    RunStatus,
    TaskExecution,
)
from debugger.profiler.profile_store import record_run  # noqa: E402

DEFAULT_ARGS = {
    "owner": "data-platform",
    "retries": 0,
    "retry_delay": timedelta(minutes=2),
    "depends_on_past": False,
}


def _conf(context: dict) -> dict:
    dag_run = context.get("dag_run")
    if dag_run is None:
        return {}
    return getattr(dag_run, "conf", {}) or {}


def _conf_failure_mode(context: dict) -> str:
    """Pull failure mode out of dag_run conf, defaulting to clean."""
    return str(_conf(context).get("failure_mode", FailureMode.CLEAN.value))


def _conf_input_path(context: dict) -> Path | None:
    """Optional explicit parquet path. Overrides the failure_mode → file mapping."""
    raw = _conf(context).get("input_path")
    if not raw:
        return None
    p = Path(str(raw)).expanduser()
    if not p.is_absolute():
        p = (PROJECT_ROOT / p).resolve()
    if not p.exists():
        raise FileNotFoundError(f"input_path does not exist: {p}")
    return p


def _new_record(failure_mode: str, input_path: Path) -> PipelineRunRecord:
    from datetime import timezone
    now = datetime.now(timezone.utc).isoformat()
    return PipelineRunRecord(
        run_id=f"airflow_{int(datetime.utcnow().timestamp())}",
        pipeline_id=DEFAULT_PIPELINE_ID,
        failure_mode=failure_mode,
        input_file=str(input_path),
        started_at=now,
    )


with DAG(
    dag_id="yellow_taxi_pipeline",
    default_args=DEFAULT_ARGS,
    description="Yellow Taxi monthly batch — extract → schema check → transform → load",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["taxi", "debugger-demo"],
) as dag:

    @task(task_id="run_pipeline")
    def run_pipeline_task(**context) -> dict:
        """One-task wrapper that delegates to the runner.

        We run the full pipeline inside a single Airflow task so the existing
        per-step error handling and detector hooks remain authoritative. Airflow
        sees a single succeed/fail; the debugger state file holds the per-step
        breakdown.
        """
        failure_mode = _conf_failure_mode(context)
        input_path = _conf_input_path(context) or resolve_input_path(failure_mode)
        record = _new_record(failure_mode, input_path)

        try:
            df, extract_payload = task_extract(input_path)
            record.tasks.append(TaskExecution(name="extract", status=RunStatus.SUCCESS.value, payload=extract_payload))

            schema_payload = task_schema_check(df, DEFAULT_PIPELINE_ID)
            record.tasks.append(TaskExecution(name="schema_check", status=RunStatus.SUCCESS.value, payload=schema_payload))

            df, transform_payload = task_transform(df, run_id=record.run_id)
            record.tasks.append(TaskExecution(name="transform", status=RunStatus.SUCCESS.value, payload=transform_payload))

            load_payload = task_load(df, run_id=record.run_id, pipeline_id=DEFAULT_PIPELINE_ID)
            record.tasks.append(TaskExecution(name="load", status=RunStatus.SUCCESS.value, payload=load_payload))

            from datetime import timezone
            record.status = RunStatus.SUCCESS.value
            record.finished_at = datetime.now(timezone.utc).isoformat()
            record_run(
                pipeline_id=DEFAULT_PIPELINE_ID,
                run_id=record.run_id,
                started_at=record.started_at,
                finished_at=record.finished_at,
                status=record.status,
                failure_mode=record.failure_mode,
                row_count=extract_payload.get("rows", 0),
                column_count=len(df.columns) if df is not None else 0,
            )
            trigger_soft_failure_analyzer(record, df)
            save_run(record.to_dict())

            # Surface health in the Airflow log so dashboards can XCom it.
            return {
                "run_id": record.run_id,
                "status": record.status,
                "health_score": record.health_score,
                "failure_mode": record.failure_mode,
            }
        except TaskFailure as tf:
            from datetime import timezone
            record.tasks.append(TaskExecution(name=tf.task_name, status=RunStatus.FAILED.value, error=str(tf.original)))
            record.finished_at = datetime.now(timezone.utc).isoformat()
            trigger_hard_failure_analyzer(record, tf)
            save_run(record.to_dict())
            # Re-raise so Airflow marks the task FAILED — that's the demo point.
            raise RuntimeError(f"{tf.task_name} failed: {tf.original}") from tf.original

    run_pipeline_task()
