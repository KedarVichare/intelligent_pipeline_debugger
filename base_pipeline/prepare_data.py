"""
One-time data prep:

* Copy 12 months of raw 2024 Yellow Taxi parquet → `data/clean/`
  (the historical baseline batches the profiler will learn from).
* For each of the 10 failure modes, build a corrupted variant of the December
  file → `data/corrupted/{mode}.parquet`. These are pre-baked so the demo
  can flip between them instantly via the failure injection panel.

Run:  `python -m base_pipeline.prepare_data`
"""
from __future__ import annotations

import json
from pathlib import Path

from . import injection
from .injection import (
    CLEAN, SCHEMA_DRIFT, TYPE_MISMATCH, NULL_VIOLATION, SOURCE_OUTAGE,
    STATISTICAL_CORRUPTION, VOLUME_COLLAPSE, DUPLICATE_INJECTION,
    STALE_DATA, LOGICAL_INCONSISTENCY, SILENT_COLUMN_DROP,
)

ROOT = Path(__file__).resolve().parent
RAW = ROOT / "data" / "raw"
CLEAN_DIR = ROOT / "data" / "clean"
CORRUPTED = ROOT / "data" / "corrupted"
MANIFEST = CORRUPTED / "manifest.json"

MONTHS = [f"2024-{m:02d}" for m in range(1, 13)]
SOURCE_FOR_INJECTIONS = "2024-12"          # use Dec as the canary

ALL_MODES = [
    SCHEMA_DRIFT, TYPE_MISMATCH, NULL_VIOLATION, SOURCE_OUTAGE,
    STATISTICAL_CORRUPTION, VOLUME_COLLAPSE, DUPLICATE_INJECTION,
    STALE_DATA, LOGICAL_INCONSISTENCY, SILENT_COLUMN_DROP,
]


def _raw_path(month: str) -> Path:
    return RAW / f"yellow_tripdata_{month}.parquet"


def _clean_path(month: str) -> Path:
    return CLEAN_DIR / f"yellow_tripdata_{month}.parquet"


def write_clean() -> dict:
    CLEAN_DIR.mkdir(parents=True, exist_ok=True)
    summary: dict = {"copied": []}
    for month in MONTHS:
        src, dst = _raw_path(month), _clean_path(month)
        if not src.exists():
            print(f"  skip {month} — raw file missing")
            continue
        if dst.exists() and dst.stat().st_mtime >= src.stat().st_mtime:
            summary["copied"].append({"month": month, "skipped_unchanged": True})
            continue
        injection.copy_file(src, dst)
        summary["copied"].append({"month": month, "bytes": dst.stat().st_size})
        print(f"  cleaned 2024-{month[-2:]}  ({dst.stat().st_size / 1e6:5.1f} MB)")
    return summary


def write_corrupted_variants() -> dict:
    CORRUPTED.mkdir(parents=True, exist_ok=True)
    src = _raw_path(SOURCE_FOR_INJECTIONS)
    if not src.exists():
        raise SystemExit(f"missing source for injections: {src}")
    manifest: dict = {"source_month": SOURCE_FOR_INJECTIONS, "modes": {}}

    # CLEAN variant — exact copy, useful for "Reset to clean data" button.
    clean_dst = CORRUPTED / f"{CLEAN}.parquet"
    injection.copy_file(src, clean_dst)
    manifest["modes"][CLEAN] = {"path": clean_dst.name, "rows_out": None}
    print(f"  baked  {CLEAN:<24s} → {clean_dst.name}")

    for mode in ALL_MODES:
        dst = CORRUPTED / f"{mode}.parquet"
        report = injection.inject_file(src, dst, mode)
        manifest["modes"][mode] = {
            "path": dst.name,
            "rows_in": report.rows_in,
            "rows_out": report.rows_out,
            "columns_in": report.columns_in,
            "columns_out": report.columns_out,
            "notes": report.notes,
        }
        print(f"  baked  {mode:<24s} → {dst.name}  rows {report.rows_in:>7d}→{report.rows_out:>7d}")

    MANIFEST.write_text(json.dumps(manifest, indent=2, default=str))
    return manifest


def main() -> None:
    print("== Stage 1: dataset prep ==")
    print("[1/2] copying raw → clean (12 months)")
    write_clean()
    print("[2/2] baking corrupted variants (10 modes + clean control)")
    write_corrupted_variants()
    print("\nDone. Manifest:", MANIFEST)


if __name__ == "__main__":
    main()
