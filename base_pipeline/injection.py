"""
Failure injection library — one function, one switch statement, ten modes.

This file is the **demo control panel's backend**. The debugger never imports
from it; the only consumer is `prepare_data.py` (offline) and the failure
injection panel in the dashboard (which calls the FastAPI `/pipeline/trigger`
endpoint, which uses this).

Every mode mutates the dataframe in a deterministic, well-documented way and
returns a small dict describing what was done — used purely for after-the-fact
verification (e.g. "did the detector catch what the injector did?"), never
shown to the LLM.
"""
from __future__ import annotations

import shutil
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd


# ---------------------------------------------------------------------------
# Mode names — must match debugger.common.types.FailureMode (kept duplicated
# on purpose so the base_pipeline never imports from debugger).
# ---------------------------------------------------------------------------

CLEAN = "clean"
SCHEMA_DRIFT = "schema_drift"
TYPE_MISMATCH = "type_mismatch"
NULL_VIOLATION = "null_violation"
SOURCE_OUTAGE = "source_outage"
STATISTICAL_CORRUPTION = "statistical_corruption"
VOLUME_COLLAPSE = "volume_collapse"
DUPLICATE_INJECTION = "duplicate_injection"
STALE_DATA = "stale_data"
LOGICAL_INCONSISTENCY = "logical_inconsistency"
SILENT_COLUMN_DROP = "silent_column_drop"


@dataclass
class InjectionReport:
    mode: str
    rows_in: int
    rows_out: int
    columns_in: int
    columns_out: int
    notes: dict


def inject(df: pd.DataFrame, mode: str, *, seed: int = 42) -> tuple[pd.DataFrame, InjectionReport]:
    """Apply a failure mode to a DataFrame and return the mutated copy."""
    rng = np.random.default_rng(seed)
    rows_in, cols_in = df.shape
    out = df.copy()
    notes: dict = {}

    if mode == CLEAN:
        pass

    elif mode == SCHEMA_DRIFT:
        # Rename a column the downstream dbt models depend on.
        if "passenger_count" in out.columns:
            out = out.rename(columns={"passenger_count": "pax_count"})
            notes["renamed"] = {"passenger_count": "pax_count"}

    elif mode == TYPE_MISMATCH:
        # Coerce a numeric to string with mixed formatting — dbt cast will fail.
        if "fare_amount" in out.columns:
            out["fare_amount"] = out["fare_amount"].astype(str).str.replace(
                ".", ",", regex=False
            )
            notes["coerced_to_string"] = "fare_amount"

    elif mode == NULL_VIOLATION:
        # Null a column that should never be null (key for joins).
        if "tpep_pickup_datetime" in out.columns:
            n = max(1, int(len(out) * 0.05))
            idx = rng.choice(len(out), size=n, replace=False)
            out.loc[out.index[idx], "tpep_pickup_datetime"] = pd.NaT
            notes["nulled_rows"] = n

    elif mode == SOURCE_OUTAGE:
        # Return an empty frame mimicking an unreachable source.
        out = out.iloc[0:0].copy()
        notes["dropped_all_rows"] = True

    elif mode == STATISTICAL_CORRUPTION:
        # 15% of fares flipped negative — distribution shifts hard.
        if "fare_amount" in out.columns:
            n = max(1, int(len(out) * 0.15))
            idx = rng.choice(len(out), size=n, replace=False)
            out.loc[out.index[idx], "fare_amount"] = -out.loc[
                out.index[idx], "fare_amount"
            ].abs()
            notes["negative_fares"] = n

    elif mode == VOLUME_COLLAPSE:
        # Random 50% sampled out — volume detector should fire.
        keep = rng.choice(len(out), size=int(len(out) * 0.50), replace=False)
        out = out.iloc[sorted(keep)].copy()
        notes["dropped_pct"] = 0.5

    elif mode == DUPLICATE_INJECTION:
        # Duplicate 10% of rows — primary key uniqueness collapses.
        n = max(1, int(len(out) * 0.10))
        dup = out.sample(n=n, random_state=seed)
        out = pd.concat([out, dup], ignore_index=True)
        notes["duplicated_rows"] = n

    elif mode == STALE_DATA:
        # Push every timestamp back 30 days — freshness detector should fire.
        ts_cols = [c for c in out.columns if "datetime" in c.lower() or "date" in c.lower()]
        for c in ts_cols:
            out[c] = pd.to_datetime(out[c], errors="coerce") - pd.Timedelta(days=30)
        notes["shifted_columns"] = ts_cols
        notes["shift_days"] = -30

    elif mode == LOGICAL_INCONSISTENCY:
        # 5% of rows: zero distance with high fare — well above the natural
        # NYC TLC baseline rate of ~0.3% (airport flat-fares + data quirks),
        # so the logical detector should fire confidently.
        if {"trip_distance", "fare_amount"}.issubset(out.columns):
            n = max(1, int(len(out) * 0.05))
            idx = rng.choice(len(out), size=n, replace=False)
            out.loc[out.index[idx], "trip_distance"] = 0.0
            out.loc[out.index[idx], "fare_amount"] = 75.0
            notes["zero_distance_high_fare_rows"] = n

    elif mode == SILENT_COLUMN_DROP:
        # Quietly drop a non-key column — dashboard breaks elsewhere.
        candidate = "tip_amount" if "tip_amount" in out.columns else out.columns[-1]
        out = out.drop(columns=[candidate])
        notes["dropped_column"] = candidate

    else:
        raise ValueError(f"Unknown failure mode: {mode!r}")

    return out, InjectionReport(
        mode=mode,
        rows_in=rows_in,
        rows_out=len(out),
        columns_in=cols_in,
        columns_out=out.shape[1],
        notes=notes,
    )


def inject_file(src: Path, dst: Path, mode: str, *, seed: int = 42) -> InjectionReport:
    """Read a parquet file, apply a mode, write the mutated copy."""
    src, dst = Path(src), Path(dst)
    dst.parent.mkdir(parents=True, exist_ok=True)
    df = pd.read_parquet(src)
    mutated, report = inject(df, mode, seed=seed)
    if mode == SOURCE_OUTAGE:
        # Source outage = file simply doesn't exist; emit a marker file.
        if dst.exists():
            dst.unlink()
        marker = dst.with_suffix(".missing")
        marker.write_text(f"source_outage simulated from {src.name}\n")
    else:
        mutated.to_parquet(dst, index=False)
    return report


def copy_file(src: Path, dst: Path) -> None:
    src, dst = Path(src), Path(dst)
    dst.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(src, dst)
