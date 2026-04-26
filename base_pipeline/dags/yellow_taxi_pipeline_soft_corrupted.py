"""
Airflow DAG for a *soft* corruption scenario built on top of the raw Feb 2025
parquet (`base_pipeline/data/raw/yellow_tripdata_2025-02.parquet`).

"Soft" = the schema is preserved (no renames, no drops, no type swaps) so the
strict schema check passes and the run goes all the way through the detectors.
The detectors should then flag a stack of anomalies: nulls in a key, negative
fares, duplicates, volume collapse, stale timestamps, and zero-distance/high-
fare logical inconsistencies.

Output of this DAG:
  * a generated parquet at `base_pipeline/data/corrupted/soft_failures_2025-02.parquet`
  * a pipeline run record visible on the Streamlit dashboard

Trigger:
  airflow dags trigger yellow_taxi_pipeline_soft_corrupted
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

from base_pipeline import injection  # noqa: E402
from base_pipeline.runner import run_pipeline  # noqa: E402

RAW_PARQUET = (
    PROJECT_ROOT
    / "base_pipeline"
    / "data"
    / "raw"
    / "yellow_tripdata_2025-02.parquet"
)
SOFT_OUTPUT = (
    PROJECT_ROOT
    / "base_pipeline"
    / "data"
    / "corrupted"
    / "soft_failures_2025-02.parquet"
)

# Schema-preserving modes only — these mutate values, never columns, so the
# strict schema_check task lets the run proceed and the detectors get to fire.
SOFT_MODES = [
    injection.NULL_VIOLATION,
    injection.STATISTICAL_CORRUPTION,
    injection.VOLUME_COLLAPSE,
    injection.DUPLICATE_INJECTION,
    injection.STALE_DATA,
    injection.LOGICAL_INCONSISTENCY,
]

DEFAULT_ARGS = {
    "owner": "data-platform",
    "retries": 0,
    "retry_delay": timedelta(minutes=2),
    "depends_on_past": False,
}


with DAG(
    dag_id="yellow_taxi_pipeline_soft_corrupted",
    default_args=DEFAULT_ARGS,
    description="Soft-corruption scenario built from raw Feb 2025 parquet (schema preserved, detectors fire)",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["taxi", "debugger-demo", "soft-corruption"],
) as dag:

    @task(task_id="bake_soft_corruption")
    def bake_soft_corruption() -> str:
        """Read raw Feb 2025, chain every schema-preserving failure mode, write parquet."""
        if not RAW_PARQUET.exists():
            raise FileNotFoundError(f"raw parquet missing: {RAW_PARQUET}")

        import pandas as pd  # local import keeps DAG parse cheap

        df = pd.read_parquet(RAW_PARQUET)
        baseline_rows = len(df)

        # NYC TLC added `cbd_congestion_fee` in 2025; the debugger's baseline was
        # built from 2024 monthly files (19 cols). Drop the new column so the
        # strict schema check passes and we stay in soft-failure territory.
        dropped_for_schema: list[str] = []
        for extra in ("cbd_congestion_fee",):
            if extra in df.columns:
                df = df.drop(columns=[extra])
                dropped_for_schema.append(extra)

        applied: list[dict] = []

        # Each mode mutates a copy of the previous output, so the final parquet
        # contains a stack of soft anomalies on the same dataset.
        for mode in SOFT_MODES:
            df, report = injection.inject(df, mode)
            applied.append(
                {
                    "mode": mode,
                    "rows_in": report.rows_in,
                    "rows_out": report.rows_out,
                    "notes": report.notes,
                }
            )

        SOFT_OUTPUT.parent.mkdir(parents=True, exist_ok=True)
        df.to_parquet(SOFT_OUTPUT, index=False)

        print("Soft-corruption parquet written:", SOFT_OUTPUT)
        print(f"  baseline rows: {baseline_rows:,}")
        print(f"  final rows:    {len(df):,}")
        if dropped_for_schema:
            print(f"  dropped (schema-align): {dropped_for_schema}")
        for entry in applied:
            print(f"  - {entry['mode']:<24s} rows {entry['rows_in']:>7d} -> {entry['rows_out']:>7d}")

        return str(SOFT_OUTPUT)

    @task(task_id="run_soft_corrupted_pipeline")
    def run_soft_corrupted(parquet_path: str) -> dict:
        record = run_pipeline(
            failure_mode="multi_corrupt",
            input_path=Path(parquet_path),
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

    parquet_path = bake_soft_corruption()
    run_soft_corrupted(parquet_path)
