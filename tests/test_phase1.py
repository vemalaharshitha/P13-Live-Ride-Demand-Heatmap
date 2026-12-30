"""Verification test suite for Phase 1 of P-13 Live Ride-Demand Heatmap."""

from __future__ import annotations

import json
import zipfile
from pathlib import Path

import geopandas as gpd
import pandas as pd
import pyarrow.parquet as pq
import pytest

from config.settings import (
    CLEANED_TRIPS_PATH,
    ENRICHED_TRIPS_PATH,
    EXTRACTED_ZONES_DIR,
    INSPECTION_REPORT_PATH,
    REPORTS_DIR,
    REQUIRED_CLEAN_COLUMNS,
    TRIP_DATA_PATH,
    VALIDATION_REPORT_PATH,
    ZONE_BOUNDARIES_GEOJSON_PATH,
    ZONE_BOUNDARIES_PARQUET_PATH,
    ZONE_LOOKUP_PATH,
    ZONE_MAPPING_REPORT_PATH,
    ZONE_SHAPES_ZIP_PATH,
)
from preprocessing.data_validator import evaluate_validation_rules, load_valid_location_ids
from preprocessing.zone_mapper import safe_extract_zip


def test_input_files_exist_and_readable() -> None:
    """Verify all raw input files exist and are non-empty."""
    for path in (TRIP_DATA_PATH, ZONE_LOOKUP_PATH, ZONE_SHAPES_ZIP_PATH):
        assert path.is_file(), f"Missing input file: {path}"
        assert path.stat().st_size > 0, f"Empty input file: {path}"


def test_parquet_schema_is_correct() -> None:
    """Verify raw Parquet file opens via PyArrow and contains all required columns."""
    pf = pq.ParquetFile(TRIP_DATA_PATH)
    assert pf.metadata.num_rows > 0
    schema_names = set(pf.schema_arrow.names)
    for col in REQUIRED_CLEAN_COLUMNS:
        assert col in schema_names, f"Missing expected Parquet column: {col}"


def test_csv_schema_is_correct() -> None:
    """Verify taxi_zone_lookup.csv schema, row count, and LocationID uniqueness."""
    df = pd.read_csv(ZONE_LOOKUP_PATH, keep_default_na=False, na_values=[""])
    assert list(df.columns) == ["LocationID", "Borough", "Zone", "service_zone"]
    assert len(df) == 265
    assert df["LocationID"].isna().sum() == 0
    assert df["LocationID"].duplicated().sum() == 0


def test_validation_rules_identify_invalid_records() -> None:
    """Unit test all 8 validation rules including timestamps, locations, and non-negativity."""
    valid_ids = {1, 161, 237}
    sample = pd.DataFrame(
        [
            # 0: valid row
            {
                "tpep_pickup_datetime": "2025-01-01 10:00:00",
                "tpep_dropoff_datetime": "2025-01-01 10:15:00",
                "PULocationID": 161,
                "DOLocationID": 237,
                "passenger_count": 1,
                "trip_distance": 2.5,
                "fare_amount": 12.0,
            },
            # 1: missing pickup timestamp
            {
                "tpep_pickup_datetime": None,
                "tpep_dropoff_datetime": "2025-01-01 10:15:00",
                "PULocationID": 161,
                "DOLocationID": 237,
                "passenger_count": 1,
                "trip_distance": 2.5,
                "fare_amount": 12.0,
            },
            # 2: missing dropoff timestamp
            {
                "tpep_pickup_datetime": "2025-01-01 10:00:00",
                "tpep_dropoff_datetime": None,
                "PULocationID": 161,
                "DOLocationID": 237,
                "passenger_count": 1,
                "trip_distance": 2.5,
                "fare_amount": 12.0,
            },
            # 3: pickup later than dropoff
            {
                "tpep_pickup_datetime": "2025-01-01 10:20:00",
                "tpep_dropoff_datetime": "2025-01-01 10:15:00",
                "PULocationID": 161,
                "DOLocationID": 237,
                "passenger_count": 1,
                "trip_distance": 2.5,
                "fare_amount": 12.0,
            },
            # 4: unmapped pickup & dropoff IDs
            {
                "tpep_pickup_datetime": "2025-01-01 10:00:00",
                "tpep_dropoff_datetime": "2025-01-01 10:15:00",
                "PULocationID": 999,
                "DOLocationID": 888,
                "passenger_count": 1,
                "trip_distance": 2.5,
                "fare_amount": 12.0,
            },
            # 5: negative distance, passenger_count, fare_amount
            {
                "tpep_pickup_datetime": "2025-01-01 10:00:00",
                "tpep_dropoff_datetime": "2025-01-01 10:15:00",
                "PULocationID": 1,
                "DOLocationID": 161,
                "passenger_count": -1,
                "trip_distance": -0.5,
                "fare_amount": -5.0,
            },
        ]
    )

    reasons, is_valid = evaluate_validation_rules(sample, valid_ids)
    assert list(is_valid) == [True, False, False, False, False, False]
    assert bool(reasons.loc[1, "missing_pickup_timestamp"])
    assert bool(reasons.loc[2, "missing_dropoff_timestamp"])
    assert bool(reasons.loc[3, "pickup_after_dropoff"])
    assert bool(reasons.loc[4, "invalid_or_unmapped_pickup_location"])
    assert bool(reasons.loc[4, "invalid_or_unmapped_dropoff_location"])
    assert bool(reasons.loc[5, "negative_or_missing_trip_distance"])
    assert bool(reasons.loc[5, "negative_passenger_count"])
    assert bool(reasons.loc[5, "negative_or_missing_fare_amount"])


def test_safe_zip_extraction_blocks_traversal(tmp_path: Path) -> None:
    """Verify safe_extract_zip prevents Zip Slip path traversal."""
    bad_zip = tmp_path / "malicious.zip"
    with zipfile.ZipFile(bad_zip, "w") as zf:
        zf.writestr("../../evil.txt", "blocked")

    with pytest.raises(ValueError, match="Unsafe zip entry"):
        safe_extract_zip(bad_zip, tmp_path / "out")


def test_processed_datasets_readable_valid_and_sorted() -> None:
    """Verify processed cleaned and enriched Parquet outputs reopen cleanly and are sorted."""
    assert CLEANED_TRIPS_PATH.is_file(), "Cleaned Parquet output missing"
    assert ENRICHED_TRIPS_PATH.is_file(), "Zone-enriched Parquet output missing"
    assert VALIDATION_REPORT_PATH.is_file(), "Validation report missing"

    validation = json.loads(VALIDATION_REPORT_PATH.read_text(encoding="utf-8"))
    cleaned_pf = pq.ParquetFile(CLEANED_TRIPS_PATH)
    enriched_pf = pq.ParquetFile(ENRICHED_TRIPS_PATH)

    assert cleaned_pf.metadata.num_rows == validation["valid_records"]
    assert enriched_pf.metadata.num_rows == validation["valid_records"]

    for col in REQUIRED_CLEAN_COLUMNS:
        assert col in cleaned_pf.schema_arrow.names
        assert col in enriched_pf.schema_arrow.names
    assert "pickup_borough" in enriched_pf.schema_arrow.names
    assert "pickup_zone" in enriched_pf.schema_arrow.names

    # Verify chronological sorting, non-negative constraints, and valid location IDs
    valid_ids = load_valid_location_ids(ZONE_LOOKUP_PATH)
    prev_max_ts: pd.Timestamp | None = None
    for batch in enriched_pf.iter_batches(batch_size=500_000):
        df = batch.to_pandas()
        assert df["tpep_pickup_datetime"].notna().all()
        assert df["tpep_dropoff_datetime"].notna().all()
        assert (df["tpep_pickup_datetime"] <= df["tpep_dropoff_datetime"]).all()
        assert df["tpep_pickup_datetime"].is_monotonic_increasing
        if prev_max_ts is not None:
            assert df["tpep_pickup_datetime"].iloc[0] >= prev_max_ts
        prev_max_ts = df["tpep_pickup_datetime"].iloc[-1]

        assert df["PULocationID"].isin(valid_ids).all()
        assert df["DOLocationID"].isin(valid_ids).all()
        assert (df["trip_distance"] >= 0).all()
        assert (df["fare_amount"] >= 0).all()
        pax_non_null = df["passenger_count"].dropna()
        assert (pax_non_null >= 0).all()
        assert df["pickup_borough"].notna().all()
        assert df["pickup_zone"].notna().all()


def test_zone_boundary_outputs_are_readable_and_mapped() -> None:
    """Verify extracted shapefile and enriched GeoJSON/GeoParquet outputs."""
    shp_files = list(EXTRACTED_ZONES_DIR.rglob("*.shp"))
    assert len(shp_files) == 1
    assert ZONE_BOUNDARIES_GEOJSON_PATH.is_file()
    assert ZONE_BOUNDARIES_PARQUET_PATH.is_file()
    assert ZONE_MAPPING_REPORT_PATH.is_file()

    gdf = gpd.read_file(ZONE_BOUNDARIES_GEOJSON_PATH)
    assert len(gdf) == 263
    assert str(gdf.crs) == "EPSG:4326"
    assert gdf["LocationID"].notna().all()
    assert gdf["Borough"].notna().all()
    assert gdf["Zone"].notna().all()
    assert gdf.geometry.is_valid.all()


def test_reports_and_visualizations_exist() -> None:
    """Verify JSON reports and all 5 Matplotlib PNG charts exist and are non-empty."""
    expected_files = [
        INSPECTION_REPORT_PATH,
        VALIDATION_REPORT_PATH,
        ZONE_MAPPING_REPORT_PATH,
        REPORTS_DIR / "cleaning_summary.json",
        REPORTS_DIR / "01_pickups_by_hour.png",
        REPORTS_DIR / "02_top_10_pickup_zones.png",
        REPORTS_DIR / "03_pickups_by_borough.png",
        REPORTS_DIR / "04_trip_distance_distribution.png",
        REPORTS_DIR / "05_missing_value_summary.png",
    ]
    for path in expected_files:
        assert path.is_file(), f"Missing report/chart: {path}"
        assert path.stat().st_size > 0, f"Empty report/chart: {path}"
