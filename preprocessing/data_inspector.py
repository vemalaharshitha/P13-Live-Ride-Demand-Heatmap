"""Dataset inspection utilities for NYC TLC Yellow Taxi Parquet and Zone Lookup CSV."""

from __future__ import annotations

import json
import logging
from collections import Counter
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from config.settings import (
    INSPECTION_REPORT_PATH,
    PARQUET_BATCH_SIZE,
    TRIP_DATA_PATH,
    ZONE_LOOKUP_PATH,
    configure_logging,
    ensure_output_directories,
)

logger = logging.getLogger(__name__)


def _to_serializable(value: Any) -> Any:
    """Convert NumPy/Pandas/Arrow scalar values into JSON-serializable Python objects."""
    if value is None or pd.isna(value):
        return None
    if isinstance(value, pd.Timestamp):
        return value.isoformat()
    if isinstance(value, (np.integer,)):
        return int(value)
    if isinstance(value, (np.floating,)):
        return float(value)
    if isinstance(value, (np.bool_,)):
        return bool(value)
    return value


def _count_exact_duplicates_streaming(
    parquet_file: pq.ParquetFile,
    batch_size: int = PARQUET_BATCH_SIZE,
) -> int:
    """Count exact full-row duplicates across a Parquet file using a two-pass hash check.

    Pass 1 hashes every row per batch to identify candidate duplicate hashes without
    loading the full table into memory. Pass 2 collects only rows matching repeated
    hashes and verifies exact row equality.
    """
    seen_hashes: set[int] = set()
    repeated_hashes: set[int] = set()

    for batch in parquet_file.iter_batches(batch_size=batch_size):
        df_batch = batch.to_pandas()
        row_hashes = pd.util.hash_pandas_object(df_batch, index=False).to_numpy()
        for h in row_hashes:
            h_int = int(h)
            if h_int in seen_hashes:
                repeated_hashes.add(h_int)
            else:
                seen_hashes.add(h_int)

    if not repeated_hashes:
        return 0

    candidate_frames: list[pd.DataFrame] = []
    for batch in parquet_file.iter_batches(batch_size=batch_size):
        df_batch = batch.to_pandas()
        row_hashes = pd.util.hash_pandas_object(df_batch, index=False).to_numpy()
        mask = np.isin(row_hashes, list(repeated_hashes))
        if mask.any():
            candidate_frames.append(df_batch.loc[mask])

    if not candidate_frames:
        return 0

    candidates = pd.concat(candidate_frames, ignore_index=True)
    return int(candidates.duplicated(keep="first").sum())


def inspect_parquet_dataset(
    parquet_path: Path = TRIP_DATA_PATH,
    batch_size: int = PARQUET_BATCH_SIZE,
) -> dict[str, Any]:
    """Inspect a Parquet trip dataset using PyArrow streaming and Pandas."""
    if not parquet_path.is_file():
        raise FileNotFoundError(f"Parquet file not found: {parquet_path}")

    logger.info("Inspecting Parquet dataset: %s", parquet_path)
    pf = pq.ParquetFile(parquet_path)
    meta = pf.metadata
    schema = pf.schema_arrow

    num_rows = int(meta.num_rows)
    num_columns = int(meta.num_columns)
    num_row_groups = int(meta.num_row_groups)
    file_size_bytes = parquet_path.stat().st_size

    # Read first 10 records and derive pandas dtypes from the first slice
    first_10_records: list[dict[str, Any]] = []
    pandas_dtypes: dict[str, str] = {}
    for batch in pf.iter_batches(batch_size=10):
        sample_df = batch.to_pandas().head(10)
        pandas_dtypes = {col: str(dtype) for col, dtype in sample_df.dtypes.items()}
        first_10_records = [
            {col: _to_serializable(val) for col, val in row.items()}
            for row in sample_df.to_dict(orient="records")
        ]
        break

    schema_info = [
        {
            "column": field.name,
            "arrow_type": str(field.type),
            "pandas_dtype": pandas_dtypes.get(field.name, "unknown"),
            "nullable": bool(field.nullable),
        }
        for field in schema
    ]

    # Accumulators across streamed batches
    missing_counts: Counter[str] = Counter()
    min_pickup_ts: pd.Timestamp | None = None
    max_pickup_ts: pd.Timestamp | None = None
    unique_pu_zones: set[int] = set()
    unique_do_zones: set[int] = set()
    passenger_counts: Counter[str] = Counter()
    hourly_pickups: Counter[int] = Counter()
    pu_zone_counts: Counter[int] = Counter()

    # Streaming trip_distance statistics and buckets
    dist_count = 0
    dist_sum = 0.0
    dist_sum_sq = 0.0
    dist_min: float | None = None
    dist_max: float | None = None
    dist_buckets: Counter[str] = Counter()
    dist_samples: list[np.ndarray] = []

    for batch in pf.iter_batches(batch_size=batch_size):
        df = batch.to_pandas()

        # Missing values per column
        nulls = df.isna().sum()
        for col, cnt in nulls.items():
            missing_counts[col] += int(cnt)

        # Pickup timestamps min/max & hourly distribution
        if "tpep_pickup_datetime" in df.columns:
            pickup_ts = pd.to_datetime(df["tpep_pickup_datetime"], errors="coerce")
            valid_ts = pickup_ts.dropna()
            if not valid_ts.empty:
                b_min = valid_ts.min()
                b_max = valid_ts.max()
                if min_pickup_ts is None or b_min < min_pickup_ts:
                    min_pickup_ts = b_min
                if max_pickup_ts is None or b_max > max_pickup_ts:
                    max_pickup_ts = b_max

                hour_vc = valid_ts.dt.hour.value_counts()
                for hr, cnt in hour_vc.items():
                    hourly_pickups[int(hr)] += int(cnt)

        # Unique pickup and drop-off zone counts
        if "PULocationID" in df.columns:
            pu_valid = df["PULocationID"].dropna()
            if not pu_valid.empty:
                pu_int = pu_valid.astype(np.int64)
                unique_pu_zones.update(int(x) for x in pu_int.unique())
                vc = pu_int.value_counts()
                for z, cnt in vc.items():
                    pu_zone_counts[int(z)] += int(cnt)

        if "DOLocationID" in df.columns:
            do_valid = df["DOLocationID"].dropna()
            if not do_valid.empty:
                unique_do_zones.update(int(x) for x in do_valid.astype(np.int64).unique())

        # Passenger count distribution
        if "passenger_count" in df.columns:
            pax_series = df["passenger_count"]
            pax_vc = pax_series.value_counts(dropna=False)
            for val, cnt in pax_vc.items():
                key = "MISSING" if pd.isna(val) else str(int(val) if float(val).is_integer() else float(val))
                passenger_counts[key] += int(cnt)

        # Trip distance distribution
        if "trip_distance" in df.columns:
            td = pd.to_numeric(df["trip_distance"], errors="coerce").dropna().to_numpy(dtype=np.float64)
            if td.size > 0:
                dist_count += int(td.size)
                dist_sum += float(td.sum())
                dist_sum_sq += float(np.square(td).sum())
                b_dmin = float(td.min())
                b_dmax = float(td.max())
                dist_min = b_dmin if dist_min is None else min(dist_min, b_dmin)
                dist_max = b_dmax if dist_max is None else max(dist_max, b_dmax)
                dist_samples.append(td.astype(np.float32))

                dist_buckets["< 0 (negative)"] += int((td < 0).sum())
                dist_buckets["0 (zero)"] += int((td == 0).sum())
                dist_buckets["(0, 1] mi"] += int(((td > 0) & (td <= 1)).sum())
                dist_buckets["(1, 3] mi"] += int(((td > 1) & (td <= 3)).sum())
                dist_buckets["(3, 5] mi"] += int(((td > 3) & (td <= 5)).sum())
                dist_buckets["(5, 10] mi"] += int(((td > 5) & (td <= 10)).sum())
                dist_buckets["(10, 20] mi"] += int(((td > 10) & (td <= 20)).sum())
                dist_buckets["> 20 mi"] += int((td > 20).sum())

    logger.info("Computing exact full-row duplicate count...")
    duplicate_count = _count_exact_duplicates_streaming(pf, batch_size=batch_size)

    missing_summary = {
        col: {
            "missing_count": int(missing_counts[col]),
            "missing_pct": round((missing_counts[col] / num_rows) * 100, 4) if num_rows > 0 else 0.0,
        }
        for col in schema.names
    }

    dist_stats: dict[str, Any] = {}
    if dist_count > 0:
        mean_val = dist_sum / dist_count
        variance = max(0.0, (dist_sum_sq / dist_count) - (mean_val ** 2))
        all_td = np.concatenate(dist_samples) if dist_samples else np.array([], dtype=np.float32)
        quantiles = np.quantile(all_td, [0.25, 0.50, 0.75, 0.90, 0.95, 0.99]) if all_td.size > 0 else [0] * 6
        dist_stats = {
            "non_null_count": dist_count,
            "min": round(float(dist_min), 4) if dist_min is not None else None,
            "max": round(float(dist_max), 4) if dist_max is not None else None,
            "mean": round(mean_val, 4),
            "std": round(float(np.sqrt(variance)), 4),
            "p25": round(float(quantiles[0]), 4),
            "median_p50": round(float(quantiles[1]), 4),
            "p75": round(float(quantiles[2]), 4),
            "p90": round(float(quantiles[3]), 4),
            "p95": round(float(quantiles[4]), 4),
            "p99": round(float(quantiles[5]), 4),
            "buckets": {
                k: int(dist_buckets[k])
                for k in [
                    "< 0 (negative)",
                    "0 (zero)",
                    "(0, 1] mi",
                    "(1, 3] mi",
                    "(3, 5] mi",
                    "(5, 10] mi",
                    "(10, 20] mi",
                    "> 20 mi",
                ]
            },
        }

    hourly_distribution = {str(h): int(hourly_pickups.get(h, 0)) for h in range(24)}

    # Sort passenger_count distribution deterministically
    sorted_pax = dict(
        sorted(
            passenger_counts.items(),
            key=lambda kv: (kv[0] == "MISSING", float(kv[0]) if kv[0] != "MISSING" else 0.0),
        )
    )

    top_15_pu_zones = [
        {"PULocationID": zid, "trip_count": int(cnt)}
        for zid, cnt in pu_zone_counts.most_common(15)
    ]

    return {
        "file_path": str(parquet_path),
        "file_size_bytes": file_size_bytes,
        "file_size_mb": round(file_size_bytes / (1024 * 1024), 2),
        "dimensions": {
            "num_rows": num_rows,
            "num_columns": num_columns,
            "num_row_groups": num_row_groups,
        },
        "schema": schema_info,
        "first_10_records": first_10_records,
        "missing_values_per_column": missing_summary,
        "duplicate_record_count": duplicate_count,
        "pickup_timestamp_range": {
            "min": min_pickup_ts.isoformat() if min_pickup_ts is not None else None,
            "max": max_pickup_ts.isoformat() if max_pickup_ts is not None else None,
        },
        "unique_pickup_zone_count": len(unique_pu_zones),
        "unique_dropoff_zone_count": len(unique_do_zones),
        "passenger_count_distribution": sorted_pax,
        "trip_distance_distribution": dist_stats,
        "pickup_distribution_by_hour": hourly_distribution,
        "top_15_pickup_zone_ids": top_15_pu_zones,
    }


def inspect_zone_lookup(csv_path: Path = ZONE_LOOKUP_PATH) -> dict[str, Any]:
    """Inspect the NYC taxi_zone_lookup.csv reference table."""
    if not csv_path.is_file():
        raise FileNotFoundError(f"Zone lookup CSV not found: {csv_path}")

    logger.info("Inspecting Zone Lookup CSV: %s", csv_path)
    # Keep literal "N/A" strings intact while treating empty cells as missing
    df = pd.read_csv(csv_path, keep_default_na=False, na_values=[""])

    required_cols = {"LocationID", "Borough", "Zone", "service_zone"}
    missing_cols = sorted(required_cols - set(df.columns))
    if missing_cols:
        raise ValueError(f"Zone lookup CSV missing expected columns: {missing_cols}")

    location_ids = pd.to_numeric(df["LocationID"], errors="coerce")
    missing_location_ids = int(location_ids.isna().sum())
    valid_ids = location_ids.dropna().astype(int)
    dup_mask = valid_ids.duplicated(keep=False)
    duplicate_ids = sorted(valid_ids.loc[dup_mask].unique().tolist())

    borough_dist = {str(k): int(v) for k, v in df["Borough"].value_counts(dropna=False).items()}
    service_zone_dist = {
        str(k): int(v) for k, v in df["service_zone"].value_counts(dropna=False).items()
    }
    missing_per_col = {col: int(df[col].isna().sum()) for col in df.columns}
    zone_names = df["Zone"].dropna().astype(str).tolist()

    return {
        "file_path": str(csv_path),
        "columns": list(df.columns),
        "dtypes": {col: str(dtype) for col, dtype in df.dtypes.items()},
        "number_of_zones": int(len(df)),
        "unique_location_id_count": int(valid_ids.nunique()),
        "missing_location_id_count": missing_location_ids,
        "duplicate_location_id_count": int(valid_ids.duplicated().sum()),
        "duplicate_location_ids": duplicate_ids,
        "missing_values_per_column": missing_per_col,
        "borough_distribution": borough_dist,
        "service_zone_distribution": service_zone_dist,
        "unique_zone_name_count": int(df["Zone"].nunique(dropna=True)),
        "zone_names_sample_first_20": zone_names[:20],
        "zone_names": zone_names,
    }


def run_inspection(
    parquet_path: Path = TRIP_DATA_PATH,
    csv_path: Path = ZONE_LOOKUP_PATH,
    output_path: Path = INSPECTION_REPORT_PATH,
) -> dict[str, Any]:
    """Run full Phase 1 dataset inspection and write JSON report."""
    ensure_output_directories()
    parquet_summary = inspect_parquet_dataset(parquet_path)
    zone_lookup_summary = inspect_zone_lookup(csv_path)

    report = {
        "parquet_dataset": parquet_summary,
        "zone_lookup_csv": zone_lookup_summary,
    }
    output_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    logger.info("Saved inspection report to %s", output_path)
    return report


if __name__ == "__main__":
    configure_logging()
    run_inspection()
