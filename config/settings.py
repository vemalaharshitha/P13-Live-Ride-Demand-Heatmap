"""Centralized path resolution and configuration settings for Phase 1."""

from __future__ import annotations

import logging
from pathlib import Path

# Project directories
PROJECT_ROOT: Path = Path(__file__).resolve().parent.parent
WORKSPACE_ROOT: Path = PROJECT_ROOT.parent

DATA_DIR: Path = PROJECT_ROOT / "data"
RAW_DATA_DIR: Path = DATA_DIR / "raw"
PROCESSED_DATA_DIR: Path = DATA_DIR / "processed"
REPORTS_DIR: Path = PROJECT_ROOT / "reports"
NOTEBOOKS_DIR: Path = PROJECT_ROOT / "notebooks"

# Expected raw filenames
TRIP_DATA_FILENAME = "yellow_tripdata_2025-01.parquet"
ZONE_LOOKUP_FILENAME = "taxi_zone_lookup.csv"
ZONE_SHAPES_ZIP_FILENAME = "taxi_zones.zip"


def resolve_raw_file(filename: str) -> Path:
    """Locate a raw input file across candidate directories without duplicating it.

    Checks ``data/raw/`` inside the project root first, then falls back to the
    parent workspace directory where the original files may reside.
    """
    candidates = [
        RAW_DATA_DIR / filename,
        WORKSPACE_ROOT / filename,
    ]
    for candidate in candidates:
        if candidate.is_file():
            return candidate
    searched = ", ".join(str(p) for p in candidates)
    raise FileNotFoundError(
        f"Required raw dataset file '{filename}' not found. Searched: {searched}"
    )


# Resolved raw dataset paths (discovered dynamically)
TRIP_DATA_PATH: Path = resolve_raw_file(TRIP_DATA_FILENAME)
ZONE_LOOKUP_PATH: Path = resolve_raw_file(ZONE_LOOKUP_FILENAME)
ZONE_SHAPES_ZIP_PATH: Path = resolve_raw_file(ZONE_SHAPES_ZIP_FILENAME)

# Processed dataset and zone outputs
EXTRACTED_ZONES_DIR: Path = PROCESSED_DATA_DIR / "taxi_zones_extracted"
CLEANED_TRIPS_PATH: Path = PROCESSED_DATA_DIR / "yellow_tripdata_2025-01_cleaned.parquet"
ENRICHED_TRIPS_PATH: Path = (
    PROCESSED_DATA_DIR / "yellow_tripdata_2025-01_zone_enriched.parquet"
)
ZONE_BOUNDARIES_GEOJSON_PATH: Path = PROCESSED_DATA_DIR / "taxi_zones_enriched.geojson"
ZONE_BOUNDARIES_PARQUET_PATH: Path = PROCESSED_DATA_DIR / "taxi_zones_enriched.parquet"

# Report outputs
INSPECTION_REPORT_PATH: Path = REPORTS_DIR / "dataset_inspection_report.json"
VALIDATION_REPORT_PATH: Path = REPORTS_DIR / "validation_report.json"
ZONE_MAPPING_REPORT_PATH: Path = REPORTS_DIR / "zone_mapping_report.json"

# Columns required in the cleaned Phase 1 dataset
REQUIRED_CLEAN_COLUMNS: list[str] = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "passenger_count",
    "trip_distance",
    "fare_amount",
]

# Memory-efficient batch size for PyArrow row-group / batch streaming
PARQUET_BATCH_SIZE: int = 250_000

# Target Elasticsearch CRS (WGS 84)
TARGET_GEO_CRS: str = "EPSG:4326"


def ensure_output_directories() -> None:
    """Create processed data and reports directories if they do not exist."""
    RAW_DATA_DIR.mkdir(parents=True, exist_ok=True)
    PROCESSED_DATA_DIR.mkdir(parents=True, exist_ok=True)
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    EXTRACTED_ZONES_DIR.mkdir(parents=True, exist_ok=True)


def configure_logging(level: int = logging.INFO) -> logging.Logger:
    """Configure consistent application-wide logging."""
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    return logging.getLogger("p13_ride_demand")
