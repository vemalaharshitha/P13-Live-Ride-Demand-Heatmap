"""Data validation rules and streaming validation report generator for Phase 1."""

from __future__ import annotations

import json
import logging
from collections import Counter
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow.parquet as pq

from config.settings import (
    PARQUET_BATCH_SIZE,
    TRIP_DATA_PATH,
    VALIDATION_REPORT_PATH,
    ZONE_LOOKUP_PATH,
    configure_logging,
    ensure_output_directories,
)
from preprocessing.data_inspector import _count_exact_duplicates_streaming

logger = logging.getLogger(__name__)


def load_valid_location_ids(csv_path: Path = ZONE_LOOKUP_PATH) -> set[int]:
    """Load the set of valid LocationIDs from taxi_zone_lookup.csv."""
    if not csv_path.is_file():
        raise FileNotFoundError(f"Zone lookup CSV not found: {csv_path}")

    df = pd.read_csv(csv_path, usecols=["LocationID"], keep_default_na=False, na_values=[""])
    ids = pd.to_numeric(df["LocationID"], errors="coerce").dropna().astype(int)
    return set(ids.tolist())


def evaluate_validation_rules(
    df: pd.DataFrame,
    valid_location_ids: set[int],
) -> tuple[pd.DataFrame, pd.Series]:
    """Evaluate all Phase 1 validation rules on a trip DataFrame.

    Returns:
        invalid_reasons_df: DataFrame of boolean columns where True indicates a rule failure.
        is_valid_mask: Boolean Series where True indicates the record passes all rules.
    """
    pickup_ts = pd.to_datetime(df["tpep_pickup_datetime"], errors="coerce")
    dropoff_ts = pd.to_datetime(df["tpep_dropoff_datetime"], errors="coerce")
    pu_id = pd.to_numeric(df["PULocationID"], errors="coerce")
    do_id = pd.to_numeric(df["DOLocationID"], errors="coerce")
    trip_dist = pd.to_numeric(df["trip_distance"], errors="coerce")
    pax_count = pd.to_numeric(df["passenger_count"], errors="coerce")
    fare_amt = pd.to_numeric(df["fare_amount"], errors="coerce")

    missing_pickup_ts = pickup_ts.isna()
    missing_dropoff_ts = dropoff_ts.isna()
    pickup_after_dropoff = (~missing_pickup_ts) & (~missing_dropoff_ts) & (pickup_ts > dropoff_ts)

    invalid_pu_zone = pu_id.isna() | (~pu_id.isin(valid_location_ids))
    invalid_do_zone = do_id.isna() | (~do_id.isin(valid_location_ids))

    # Numeric rules: flag missing or negative for distance/fare; flag negative for passenger_count
    # (passenger_count nulls are reported in missing_values and retained unless negative)
    negative_trip_distance = trip_dist.isna() | (trip_dist < 0)
    negative_passenger_count = pax_count.notna() & (pax_count < 0)
    negative_fare_amount = fare_amt.isna() | (fare_amt < 0)

    reasons = pd.DataFrame(
        {
            "missing_pickup_timestamp": missing_pickup_ts,
            "missing_dropoff_timestamp": missing_dropoff_ts,
            "pickup_after_dropoff": pickup_after_dropoff,
            "invalid_or_unmapped_pickup_location": invalid_pu_zone,
            "invalid_or_unmapped_dropoff_location": invalid_do_zone,
            "negative_or_missing_trip_distance": negative_trip_distance,
            "negative_passenger_count": negative_passenger_count,
            "negative_or_missing_fare_amount": negative_fare_amount,
        },
        index=df.index,
    )

    is_valid_mask = ~reasons.any(axis=1)
    return reasons, is_valid_mask


def validate_parquet_dataset(
    parquet_path: Path = TRIP_DATA_PATH,
    csv_path: Path = ZONE_LOOKUP_PATH,
    output_path: Path = VALIDATION_REPORT_PATH,
    batch_size: int = PARQUET_BATCH_SIZE,
) -> dict[str, Any]:
    """Validate all trip records in streaming batches and generate a validation report."""
    ensure_output_directories()

    if not parquet_path.is_file():
        raise FileNotFoundError(f"Parquet file not found: {parquet_path}")

    valid_location_ids = load_valid_location_ids(csv_path)
    pf = pq.ParquetFile(parquet_path)

    total_records = 0
    valid_records = 0
    invalid_records = 0
    reason_counts: Counter[str] = Counter()
    missing_counts: Counter[str] = Counter()
    pu_special_zones: Counter[int] = Counter()
    do_special_zones: Counter[int] = Counter()

    logger.info("Validating dataset in batches (batch_size=%d): %s", batch_size, parquet_path)

    for batch in pf.iter_batches(batch_size=batch_size):
        df = batch.to_pandas()
        total_records += len(df)

        for col, cnt in df.isna().sum().items():
            missing_counts[col] += int(cnt)

        reasons_df, is_valid_mask = evaluate_validation_rules(df, valid_location_ids)
        batch_valid = int(is_valid_mask.sum())
        valid_records += batch_valid
        invalid_records += len(df) - batch_valid

        for col in reasons_df.columns:
            reason_counts[col] += int(reasons_df[col].sum())

        # Track special lookup IDs (264=Unknown, 265=Outside of NYC) for transparency
        for special_id in (264, 265):
            pu_special_zones[special_id] += int((df["PULocationID"] == special_id).sum())
            do_special_zones[special_id] += int((df["DOLocationID"] == special_id).sum())

    logger.info("Computing duplicate record count for validation report...")
    duplicate_records = _count_exact_duplicates_streaming(pf, batch_size=batch_size)

    rule_names = [
        "missing_pickup_timestamp",
        "missing_dropoff_timestamp",
        "pickup_after_dropoff",
        "invalid_or_unmapped_pickup_location",
        "invalid_or_unmapped_dropoff_location",
        "negative_or_missing_trip_distance",
        "negative_passenger_count",
        "negative_or_missing_fare_amount",
    ]

    report = {
        "parquet_path": str(parquet_path),
        "zone_lookup_path": str(csv_path),
        "total_records": total_records,
        "valid_records": valid_records,
        "invalid_records": invalid_records,
        "valid_percentage": round((valid_records / total_records) * 100, 4) if total_records else 0.0,
        "invalid_percentage": round((invalid_records / total_records) * 100, 4) if total_records else 0.0,
        "invalid_records_by_reason": {name: int(reason_counts[name]) for name in rule_names},
        "missing_values": {col: int(missing_counts[col]) for col in pf.schema_arrow.names},
        "duplicate_records": duplicate_records,
        "notes": {
            "passenger_count_missing_policy": (
                "Missing passenger_count values are tracked in missing_values and retained unless negative (< 0), "
                "because NYC TLC vendor/flex feeds frequently omit passenger_count on otherwise valid trips."
            ),
            "special_mapped_zone_counts": {
                "pickup_id_264_unknown": int(pu_special_zones[264]),
                "pickup_id_265_outside_nyc": int(pu_special_zones[265]),
                "dropoff_id_264_unknown": int(do_special_zones[264]),
                "dropoff_id_265_outside_nyc": int(do_special_zones[265]),
            },
        },
    }

    output_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    logger.info(
        "Validation complete: total=%d, valid=%d, invalid=%d. Report saved to %s",
        total_records,
        valid_records,
        invalid_records,
        output_path,
    )
    return report


if __name__ == "__main__":
    configure_logging()
    validate_parquet_dataset()
