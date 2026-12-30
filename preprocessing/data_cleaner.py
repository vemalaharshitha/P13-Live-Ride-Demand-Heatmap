"""Data cleaning, chronological sorting, and zone enrichment for Phase 1."""

from __future__ import annotations

import json
import logging
from collections import Counter
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow.parquet as pq

from config.settings import (
    CLEANED_TRIPS_PATH,
    ENRICHED_TRIPS_PATH,
    PARQUET_BATCH_SIZE,
    REPORTS_DIR,
    REQUIRED_CLEAN_COLUMNS,
    TRIP_DATA_PATH,
    ZONE_LOOKUP_PATH,
    configure_logging,
    ensure_output_directories,
)
from preprocessing.data_validator import evaluate_validation_rules, load_valid_location_ids

logger = logging.getLogger(__name__)

CLEANING_SUMMARY_PATH: Path = REPORTS_DIR / "cleaning_summary.json"


def _load_zone_lookup_table(csv_path: Path) -> pd.DataFrame:
    """Load zone lookup columns needed for pickup zone enrichment."""
    lookup = pd.read_csv(csv_path, keep_default_na=False, na_values=[""])
    lookup["LocationID"] = pd.to_numeric(lookup["LocationID"], errors="raise").astype("int32")
    return lookup[["LocationID", "Borough", "Zone", "service_zone"]].rename(
        columns={
            "Borough": "pickup_borough",
            "Zone": "pickup_zone",
            "service_zone": "pickup_service_zone",
        }
    )


def clean_and_enrich_trips(
    parquet_path: Path = TRIP_DATA_PATH,
    csv_path: Path = ZONE_LOOKUP_PATH,
    cleaned_out_path: Path = CLEANED_TRIPS_PATH,
    enriched_out_path: Path = ENRICHED_TRIPS_PATH,
    summary_out_path: Path = CLEANING_SUMMARY_PATH,
    batch_size: int = PARQUET_BATCH_SIZE,
) -> dict[str, Any]:
    """Filter invalid trips with documented reasons, sort chronologically, and enrich pickup zones."""
    ensure_output_directories()

    if not parquet_path.is_file():
        raise FileNotFoundError(f"Parquet file not found: {parquet_path}")

    valid_location_ids = load_valid_location_ids(csv_path)
    lookup_df = _load_zone_lookup_table(csv_path)
    pf = pq.ParquetFile(parquet_path)

    # Read only the required columns in batches to minimize peak memory footprint
    missing_req = set(REQUIRED_CLEAN_COLUMNS) - set(pf.schema_arrow.names)
    if missing_req:
        raise ValueError(f"Missing required columns in Parquet file: {sorted(missing_req)}")

    total_input_records = 0
    total_removed_records = 0
    removal_reasons: Counter[str] = Counter()
    cleaned_chunks: list[pd.DataFrame] = []

    logger.info("Cleaning trip records in batches from %s", parquet_path)
    for batch in pf.iter_batches(batch_size=batch_size, columns=REQUIRED_CLEAN_COLUMNS):
        df = batch.to_pandas()
        total_input_records += len(df)

        reasons_df, is_valid_mask = evaluate_validation_rules(df, valid_location_ids)
        removed_in_batch = int((~is_valid_mask).sum())
        total_removed_records += removed_in_batch

        for col in reasons_df.columns:
            removal_reasons[col] += int(reasons_df[col].sum())

        valid_df = df.loc[is_valid_mask, REQUIRED_CLEAN_COLUMNS].copy()
        if not valid_df.empty:
            # Normalize types deterministically while preserving nullable passenger_count
            valid_df["tpep_pickup_datetime"] = pd.to_datetime(valid_df["tpep_pickup_datetime"])
            valid_df["tpep_dropoff_datetime"] = pd.to_datetime(valid_df["tpep_dropoff_datetime"])
            valid_df["PULocationID"] = valid_df["PULocationID"].astype("int32")
            valid_df["DOLocationID"] = valid_df["DOLocationID"].astype("int32")
            valid_df["passenger_count"] = valid_df["passenger_count"].astype("Int64")
            valid_df["trip_distance"] = valid_df["trip_distance"].astype("float64")
            valid_df["fare_amount"] = valid_df["fare_amount"].astype("float64")
            cleaned_chunks.append(valid_df)

    if cleaned_chunks:
        cleaned_df = pd.concat(cleaned_chunks, ignore_index=True)
    else:
        cleaned_df = pd.DataFrame(columns=REQUIRED_CLEAN_COLUMNS)

    logger.info(
        "Sorting %d cleaned records chronologically by tpep_pickup_datetime...",
        len(cleaned_df),
    )
    cleaned_df = cleaned_df.sort_values(
        by=["tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID", "DOLocationID"],
        kind="mergesort",
        ignore_index=True,
    )

    # Verify chronological sort before writing
    if not cleaned_df["tpep_pickup_datetime"].is_monotonic_increasing:
        raise RuntimeError("Chronological sort check failed on cleaned dataset.")

    cleaned_df.to_parquet(cleaned_out_path, index=False, compression="snappy")
    logger.info("Saved cleaned dataset to %s (%d rows)", cleaned_out_path, len(cleaned_df))

    # Build pickup-zone-enriched version preserving chronological order
    enriched_df = cleaned_df.merge(
        lookup_df,
        left_on="PULocationID",
        right_on="LocationID",
        how="left",
    ).drop(columns=["LocationID"])

    enriched_df.to_parquet(enriched_out_path, index=False, compression="snappy")
    logger.info("Saved zone-enriched dataset to %s (%d rows)", enriched_out_path, len(enriched_df))

    summary = {
        "input_parquet_path": str(parquet_path),
        "cleaned_parquet_path": str(cleaned_out_path),
        "zone_enriched_parquet_path": str(enriched_out_path),
        "total_input_records": total_input_records,
        "retained_valid_records": int(len(cleaned_df)),
        "removed_invalid_records": total_removed_records,
        "retention_rate_pct": round((len(cleaned_df) / total_input_records) * 100, 4)
        if total_input_records
        else 0.0,
        "removal_reasons_counts": {k: int(v) for k, v in removal_reasons.items()},
        "is_chronologically_sorted": bool(cleaned_df["tpep_pickup_datetime"].is_monotonic_increasing),
        "cleaned_pickup_min": cleaned_df["tpep_pickup_datetime"].min().isoformat()
        if not cleaned_df.empty
        else None,
        "cleaned_pickup_max": cleaned_df["tpep_pickup_datetime"].max().isoformat()
        if not cleaned_df.empty
        else None,
        "cleaned_columns": list(cleaned_df.columns),
        "enriched_columns": list(enriched_df.columns),
        "cleaned_file_size_mb": round(cleaned_out_path.stat().st_size / (1024 * 1024), 2),
        "enriched_file_size_mb": round(enriched_out_path.stat().st_size / (1024 * 1024), 2),
    }

    summary_out_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    logger.info("Saved cleaning summary to %s", summary_out_path)
    return summary


if __name__ == "__main__":
    configure_logging()
    clean_and_enrich_trips()
