"""
DuckDB-backed profile store.

Schema:

    pipeline_profiles (one row per (pipeline_id, run_id, column_name))
    pipeline_runs     (one row per (pipeline_id, run_id))

Both tables are append-only — every successful run adds rows. The baseline
calculator reads the last N rows per (pipeline_id, column_name) from
`pipeline_profiles` to build the rolling baseline.

The store is designed for "many small writes, infrequent reads" — DuckDB
handles this fine because we're single-process. If we ever go multi-process
we'd switch to Postgres or BigQuery; the schema is unchanged.
"""
from __future__ import annotations

import json
from contextlib import contextmanager
from typing import Iterable, Optional

import duckdb

from ..common.paths import PROFILES_DB, ensure_dirs
from .fingerprinter import FrameFingerprint, ColumnFingerprint


_DDL_PROFILES = """
CREATE TABLE IF NOT EXISTS pipeline_profiles (
    pipeline_id     VARCHAR,
    run_id          VARCHAR,
    captured_at     TIMESTAMP,
    column_name     VARCHAR,
    dtype           VARCHAR,
    semantic_type   VARCHAR,
    null_rate       DOUBLE,
    cardinality     BIGINT,
    row_count       BIGINT,
    mean            DOUBLE,
    std             DOUBLE,
    min             DOUBLE,
    max             DOUBLE,
    p25             DOUBLE,
    p50             DOUBLE,
    p75             DOUBLE,
    p99             DOUBLE,
    histogram_bins  VARCHAR,   -- JSON array
    histogram_counts VARCHAR,  -- JSON array
    min_ts          TIMESTAMP,
    max_ts          TIMESTAMP
);
CREATE INDEX IF NOT EXISTS ix_profiles_pipeline_col
    ON pipeline_profiles(pipeline_id, column_name, captured_at);
"""

_DDL_RUNS = """
CREATE TABLE IF NOT EXISTS pipeline_runs (
    pipeline_id     VARCHAR,
    run_id          VARCHAR,
    started_at      TIMESTAMP,
    finished_at     TIMESTAMP,
    status          VARCHAR,
    failure_mode    VARCHAR,
    row_count       BIGINT,
    column_count    INTEGER,
    health_score    DOUBLE
);
CREATE INDEX IF NOT EXISTS ix_runs_pipeline_started
    ON pipeline_runs(pipeline_id, started_at);
"""


@contextmanager
def _connect():
    ensure_dirs()
    con = duckdb.connect(str(PROFILES_DB))
    try:
        con.execute(_DDL_PROFILES)
        con.execute(_DDL_RUNS)
        yield con
    finally:
        con.close()


# ---------------------------------------------------------------------------
# Writers
# ---------------------------------------------------------------------------

def record_run(
    *,
    pipeline_id: str,
    run_id: str,
    started_at: str,
    finished_at: Optional[str],
    status: str,
    failure_mode: str,
    row_count: int,
    column_count: int,
    health_score: Optional[float] = None,
) -> None:
    with _connect() as con:
        con.execute(
            "INSERT INTO pipeline_runs VALUES (?,?,?,?,?,?,?,?,?)",
            [pipeline_id, run_id, started_at, finished_at, status, failure_mode,
             row_count, column_count, health_score],
        )


def write_fingerprint(*, run_id: str, fingerprint: FrameFingerprint) -> None:
    rows: list[tuple] = []
    for c in fingerprint.columns:
        rows.append((
            fingerprint.pipeline_id, run_id, fingerprint.captured_at,
            c.name, c.dtype, c.semantic_type,
            c.null_rate, c.cardinality, c.row_count,
            c.mean, c.std, c.min, c.max,
            c.p25, c.p50, c.p75, c.p99,
            json.dumps(c.histogram_bins) if c.histogram_bins is not None else None,
            json.dumps(c.histogram_counts) if c.histogram_counts is not None else None,
            c.min_ts, c.max_ts,
        ))
    if not rows:
        return
    with _connect() as con:
        con.executemany(
            "INSERT INTO pipeline_profiles VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            rows,
        )


# ---------------------------------------------------------------------------
# Readers
# ---------------------------------------------------------------------------

def count_runs(pipeline_id: str, *, status: str = "success", clean_only: bool = True) -> int:
    """Count of historical runs. By default only counts clean runs (the
    baseline is intentionally built from validated/clean runs so injected
    failures don't poison future detection)."""
    extra = " AND failure_mode = 'clean'" if clean_only else ""
    with _connect() as con:
        row = con.execute(
            f"SELECT COUNT(*) FROM pipeline_runs WHERE pipeline_id = ? AND status = ?{extra}",
            [pipeline_id, status],
        ).fetchone()
        return int(row[0]) if row else 0


def recent_run_summaries(pipeline_id: str, limit: int = 30) -> list[dict]:
    with _connect() as con:
        rows = con.execute(
            """
            SELECT run_id, started_at, finished_at, status, failure_mode,
                   row_count, column_count, health_score
            FROM pipeline_runs
            WHERE pipeline_id = ?
            ORDER BY started_at DESC
            LIMIT ?
            """,
            [pipeline_id, limit],
        ).fetchall()
    return [
        {
            "run_id": r[0], "started_at": str(r[1]), "finished_at": str(r[2]) if r[2] else None,
            "status": r[3], "failure_mode": r[4], "row_count": r[5],
            "column_count": r[6], "health_score": r[7],
        }
        for r in rows
    ]


def recent_column_history(
    pipeline_id: str,
    column_name: str,
    *,
    limit: int = 8,
    statuses: Iterable[str] = ("success",),
    clean_only: bool = True,
) -> list[dict]:
    """Return the last N profile rows for a column, newest first.
    By default only includes clean runs — same rationale as count_runs."""
    statuses = list(statuses)
    placeholders = ",".join(["?"] * len(statuses))
    extra = " AND r.failure_mode = 'clean'" if clean_only else ""
    with _connect() as con:
        rows = con.execute(
            f"""
            SELECT p.captured_at, p.dtype, p.semantic_type, p.null_rate, p.cardinality,
                   p.row_count, p.mean, p.std, p.min, p.max, p.p25, p.p50, p.p75, p.p99,
                   p.histogram_bins, p.histogram_counts, p.min_ts, p.max_ts, p.run_id
            FROM pipeline_profiles p
            JOIN pipeline_runs r ON r.run_id = p.run_id
            WHERE p.pipeline_id = ? AND p.column_name = ?
              AND r.status IN ({placeholders}){extra}
            ORDER BY p.captured_at DESC
            LIMIT ?
            """,
            [pipeline_id, column_name, *statuses, limit],
        ).fetchall()

    out = []
    for r in rows:
        out.append({
            "captured_at": str(r[0]),
            "dtype": r[1], "semantic_type": r[2], "null_rate": r[3], "cardinality": r[4],
            "row_count": r[5], "mean": r[6], "std": r[7], "min": r[8], "max": r[9],
            "p25": r[10], "p50": r[11], "p75": r[12], "p99": r[13],
            "histogram_bins": json.loads(r[14]) if r[14] else None,
            "histogram_counts": json.loads(r[15]) if r[15] else None,
            "min_ts": str(r[16]) if r[16] else None,
            "max_ts": str(r[17]) if r[17] else None,
            "run_id": r[18],
        })
    return out


def recent_row_counts(pipeline_id: str, *, limit: int = 8, clean_only: bool = True) -> list[int]:
    extra = " AND failure_mode = 'clean'" if clean_only else ""
    with _connect() as con:
        rows = con.execute(
            f"""
            SELECT row_count FROM pipeline_runs
            WHERE pipeline_id = ? AND status = 'success'{extra}
            ORDER BY started_at DESC LIMIT ?
            """,
            [pipeline_id, limit],
        ).fetchall()
    return [int(r[0]) for r in rows if r[0] is not None]


def known_columns(pipeline_id: str) -> list[str]:
    """Columns ever observed for this pipeline."""
    with _connect() as con:
        rows = con.execute(
            """
            SELECT DISTINCT column_name FROM pipeline_profiles
            WHERE pipeline_id = ? ORDER BY column_name
            """,
            [pipeline_id],
        ).fetchall()
    return [r[0] for r in rows]


def latest_fingerprint_dict(pipeline_id: str) -> dict:
    """Latest known column→profile snapshot for a pipeline (one row per column)."""
    with _connect() as con:
        rows = con.execute(
            """
            SELECT column_name, dtype, semantic_type, MAX(captured_at) AS last_seen,
                   ANY_VALUE(null_rate), ANY_VALUE(cardinality), ANY_VALUE(row_count),
                   ANY_VALUE(mean), ANY_VALUE(std), ANY_VALUE(min), ANY_VALUE(max)
            FROM pipeline_profiles
            WHERE pipeline_id = ?
            GROUP BY column_name, dtype, semantic_type
            ORDER BY column_name
            """,
            [pipeline_id],
        ).fetchall()
    return {
        r[0]: {
            "dtype": r[1], "semantic_type": r[2], "last_seen": str(r[3]),
            "null_rate": r[4], "cardinality": r[5], "row_count": r[6],
            "mean": r[7], "std": r[8], "min": r[9], "max": r[10],
        }
        for r in rows
    }
