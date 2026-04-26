"""
Schema + statistical fingerprint for any pandas DataFrame.

The fingerprint is the entry point to the entire detection stack. Every
detector — statistical, volume, logical, freshness, duplicate — reads from
fingerprints. They never touch raw rows. This means:

* The LLM only ever receives statistical summaries (privacy by design).
* The detectors are dataset-agnostic — feed in a different parquet file
  with a different schema and everything still works.

The semantic-type inference goes beyond pandas dtype: a column is tagged as
`timestamp`, `currency`, `categorical_id`, `geo_coord`, etc. based on values
and column-name heuristics. Detectors use semantic types (e.g. the freshness
detector only looks at `timestamp` columns).
"""
from __future__ import annotations

import math
import re
from dataclasses import dataclass, field, asdict
from typing import Any, Optional

import numpy as np
import pandas as pd


# ---------------------------------------------------------------------------
# Semantic type detection
# ---------------------------------------------------------------------------

_TIME_NAME_RE = re.compile(r"(date|time|timestamp|_at$|_dt$)", re.IGNORECASE)
_CURRENCY_NAME_RE = re.compile(r"(amount|fare|price|cost|revenue|total|tip|fee|tax)", re.IGNORECASE)
_GEO_NAME_RE = re.compile(r"(lat|lon|latitude|longitude|coord)", re.IGNORECASE)
_ID_NAME_RE = re.compile(r"(id$|_id$|_key$|location|zone|borough)", re.IGNORECASE)
_COUNT_NAME_RE = re.compile(r"(count|qty|quantity|number|num_|n_)", re.IGNORECASE)


def infer_semantic_type(name: str, series: pd.Series) -> str:
    """Lightweight inference — name heuristics first, then values."""
    if pd.api.types.is_datetime64_any_dtype(series):
        return "timestamp"

    sample = series.dropna()
    if len(sample) > 5000:
        sample = sample.sample(5000, random_state=0)

    # try to parse string as datetime — if mostly succeeds, call it a timestamp
    if series.dtype == object and len(sample):
        try:
            parsed = pd.to_datetime(sample, errors="coerce", utc=False)
            if parsed.notna().mean() > 0.9:
                return "timestamp"
        except Exception:  # noqa: BLE001
            pass

    if _TIME_NAME_RE.search(name):
        return "timestamp"
    if _GEO_NAME_RE.search(name) and pd.api.types.is_numeric_dtype(series):
        return "geo_coord"

    if pd.api.types.is_numeric_dtype(series):
        if _CURRENCY_NAME_RE.search(name):
            return "currency"
        if _COUNT_NAME_RE.search(name):
            return "count"
        if _ID_NAME_RE.search(name):
            return "categorical_id"
        # boolean-ish?
        nunique = series.nunique(dropna=True)
        if nunique <= 2:
            return "boolean_numeric"
        return "numeric"

    if _ID_NAME_RE.search(name):
        return "categorical_id"
    if pd.api.types.is_bool_dtype(series):
        return "boolean"
    return "categorical"


# ---------------------------------------------------------------------------
# Per-column fingerprint
# ---------------------------------------------------------------------------

@dataclass
class ColumnFingerprint:
    name: str
    dtype: str
    semantic_type: str
    null_rate: float
    cardinality: int
    row_count: int
    mean: Optional[float] = None
    std: Optional[float] = None
    min: Optional[float] = None
    max: Optional[float] = None
    p25: Optional[float] = None
    p50: Optional[float] = None
    p75: Optional[float] = None
    p99: Optional[float] = None
    histogram_bins: Optional[list[float]] = None    # 11 edges → 10 bins
    histogram_counts: Optional[list[int]] = None
    min_ts: Optional[str] = None                    # ISO if timestamp
    max_ts: Optional[str] = None
    sample_values: list[Any] = field(default_factory=list)

    def to_dict(self) -> dict:
        return asdict(self)


def _safe_float(value: Any) -> Optional[float]:
    if value is None:
        return None
    try:
        f = float(value)
    except (TypeError, ValueError):
        return None
    if math.isnan(f) or math.isinf(f):
        return None
    return f


def fingerprint_column(name: str, series: pd.Series, *, bins: int = 10) -> ColumnFingerprint:
    semantic = infer_semantic_type(name, series)
    null_rate = float(series.isna().mean()) if len(series) else 1.0
    fp = ColumnFingerprint(
        name=name,
        dtype=str(series.dtype),
        semantic_type=semantic,
        null_rate=null_rate,
        cardinality=int(series.nunique(dropna=True)),
        row_count=int(len(series)),
    )

    if pd.api.types.is_numeric_dtype(series):
        clean = series.dropna()
        if len(clean):
            desc = clean.describe(percentiles=[0.25, 0.5, 0.75, 0.99])
            fp.mean = _safe_float(desc.get("mean"))
            fp.std = _safe_float(desc.get("std"))
            fp.min = _safe_float(desc.get("min"))
            fp.max = _safe_float(desc.get("max"))
            fp.p25 = _safe_float(desc.get("25%"))
            fp.p50 = _safe_float(desc.get("50%"))
            fp.p75 = _safe_float(desc.get("75%"))
            fp.p99 = _safe_float(desc.get("99%"))

            # 10-bin histogram. We clip outliers at p1/p99 so a single
            # extreme value doesn't dominate every bin.
            try:
                lo = float(np.nanpercentile(clean, 1))
                hi = float(np.nanpercentile(clean, 99))
                if math.isclose(lo, hi):
                    lo, hi = lo - 1, hi + 1
                counts, edges = np.histogram(clean.clip(lo, hi), bins=bins, range=(lo, hi))
                fp.histogram_bins = [float(e) for e in edges]
                fp.histogram_counts = [int(c) for c in counts]
            except Exception:  # noqa: BLE001
                pass

    elif pd.api.types.is_datetime64_any_dtype(series) or semantic == "timestamp":
        ts = pd.to_datetime(series, errors="coerce")
        clean = ts.dropna()
        if len(clean):
            # Use p1/p99 instead of true min/max — NYC TLC data routinely has
            # rogue rows with timestamps in 2050 (data-entry errors) that would
            # poison freshness detection. Series.quantile preserves unit.
            try:
                p01 = clean.quantile(0.01)
                p99 = clean.quantile(0.99)
                fp.min_ts = pd.Timestamp(p01).isoformat()
                fp.max_ts = pd.Timestamp(p99).isoformat()
            except Exception:  # noqa: BLE001
                fp.min_ts = clean.min().isoformat()
                fp.max_ts = clean.max().isoformat()

    # 5 sample values — useful for the dashboard, never for the LLM.
    sample = series.dropna().head(5).tolist()
    fp.sample_values = [str(v)[:80] for v in sample]
    return fp


# ---------------------------------------------------------------------------
# Whole-frame fingerprint
# ---------------------------------------------------------------------------

@dataclass
class FrameFingerprint:
    pipeline_id: str
    captured_at: str
    row_count: int
    column_count: int
    columns: list[ColumnFingerprint] = field(default_factory=list)

    def column_map(self) -> dict[str, ColumnFingerprint]:
        return {c.name: c for c in self.columns}

    def to_dict(self) -> dict:
        return {
            "pipeline_id": self.pipeline_id,
            "captured_at": self.captured_at,
            "row_count": self.row_count,
            "column_count": self.column_count,
            "columns": [c.to_dict() for c in self.columns],
        }


def fingerprint_frame(df: pd.DataFrame, *, pipeline_id: str, captured_at: str) -> FrameFingerprint:
    cols = [fingerprint_column(name, df[name]) for name in df.columns]
    return FrameFingerprint(
        pipeline_id=pipeline_id,
        captured_at=captured_at,
        row_count=int(len(df)),
        column_count=int(df.shape[1]),
        columns=cols,
    )
