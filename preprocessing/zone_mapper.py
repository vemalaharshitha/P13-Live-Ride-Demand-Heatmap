"""Safe extraction, inspection, and enrichment of NYC taxi zone boundaries."""

from __future__ import annotations

import json
import logging
import zipfile
from pathlib import Path
from typing import Any

import geopandas as gpd
import pandas as pd

from config.settings import (
    EXTRACTED_ZONES_DIR,
    TARGET_GEO_CRS,
    ZONE_BOUNDARIES_GEOJSON_PATH,
    ZONE_BOUNDARIES_PARQUET_PATH,
    ZONE_LOOKUP_PATH,
    ZONE_MAPPING_REPORT_PATH,
    ZONE_SHAPES_ZIP_PATH,
    configure_logging,
    ensure_output_directories,
)

logger = logging.getLogger(__name__)


def safe_extract_zip(zip_path: Path, extract_dir: Path) -> list[dict[str, Any]]:
    """Safely extract a zip archive preventing path traversal (Zip Slip)."""
    if not zip_path.is_file():
        raise FileNotFoundError(f"Zip archive not found: {zip_path}")

    extract_dir.mkdir(parents=True, exist_ok=True)
    target_root = extract_dir.resolve()
    extracted_entries: list[dict[str, Any]] = []

    with zipfile.ZipFile(zip_path, "r") as zf:
        for info in zf.infolist():
            member_path = (target_root / info.filename).resolve()
            if member_path != target_root and target_root not in member_path.parents:
                raise ValueError(
                    f"Unsafe zip entry detected (path traversal blocked): {info.filename}"
                )

            if info.is_dir():
                member_path.mkdir(parents=True, exist_ok=True)
            else:
                member_path.parent.mkdir(parents=True, exist_ok=True)
                with zf.open(info, "r") as src, open(member_path, "wb") as dst:
                    dst.write(src.read())

            extracted_entries.append(
                {
                    "filename": info.filename,
                    "is_dir": info.is_dir(),
                    "file_size_bytes": info.file_size,
                    "compressed_size_bytes": info.compress_size,
                }
            )

    logger.info("Safely extracted %d entries from %s to %s", len(extracted_entries), zip_path, extract_dir)
    return extracted_entries


def find_boundary_files(extract_dir: Path) -> dict[str, Any]:
    """Identify geographical boundary files inside the extracted directory."""
    all_files = sorted(p for p in extract_dir.rglob("*") if p.is_file())
    extensions_found = sorted({p.suffix.lower() for p in all_files})
    shapefiles = [p for p in all_files if p.suffix.lower() == ".shp"]
    geojsons = [p for p in all_files if p.suffix.lower() in {".geojson", ".json"}]

    primary_boundary: Path | None = None
    if shapefiles:
        primary_boundary = shapefiles[0]
    elif geojsons:
        primary_boundary = geojsons[0]
    else:
        raise FileNotFoundError(f"No .shp or .geojson boundary file found in {extract_dir}")

    return {
        "extracted_files": [str(p.relative_to(extract_dir)) for p in all_files],
        "extensions_found": extensions_found,
        "primary_boundary_file": str(primary_boundary),
    }


def build_enriched_zone_boundaries(
    zip_path: Path = ZONE_SHAPES_ZIP_PATH,
    csv_path: Path = ZONE_LOOKUP_PATH,
    extract_dir: Path = EXTRACTED_ZONES_DIR,
    geojson_out: Path = ZONE_BOUNDARIES_GEOJSON_PATH,
    parquet_out: Path = ZONE_BOUNDARIES_PARQUET_PATH,
    report_out: Path = ZONE_MAPPING_REPORT_PATH,
) -> tuple[gpd.GeoDataFrame, dict[str, Any]]:
    """Extract taxi zone shapes, join with lookup CSV, and export Elasticsearch-ready geo data."""
    ensure_output_directories()

    zip_entries = safe_extract_zip(zip_path, extract_dir)
    boundary_info = find_boundary_files(extract_dir)
    boundary_path = Path(boundary_info["primary_boundary_file"])

    logger.info("Reading boundary file: %s", boundary_path)
    gdf = gpd.read_file(boundary_path)
    source_crs = str(gdf.crs) if gdf.crs is not None else "UNKNOWN"
    logger.info("Boundary GeoDataFrame rows=%d, source CRS=%s", len(gdf), source_crs)

    if "LocationID" not in gdf.columns:
        raise KeyError(f"'LocationID' column not found in boundary file columns: {list(gdf.columns)}")

    gdf["LocationID"] = pd.to_numeric(gdf["LocationID"], errors="raise").astype(int)

    # Read lookup CSV preserving literal "N/A" strings
    lookup_df = pd.read_csv(csv_path, keep_default_na=False, na_values=[""])
    lookup_df["LocationID"] = pd.to_numeric(lookup_df["LocationID"], errors="raise").astype(int)

    # Rename shapefile's lowercase/original fields if needed while preserving lookup's canonical names
    # Keep original shapefile columns with explicit prefix where they collide with lookup columns
    rename_map: dict[str, str] = {}
    for col in ("borough", "zone"):
        if col in gdf.columns:
            rename_map[col] = f"shp_{col}"
    if rename_map:
        gdf = gdf.rename(columns=rename_map)

    # Left join geometries with lookup table on LocationID (does not invent geometries)
    enriched_gdf = gdf.merge(
        lookup_df[["LocationID", "Borough", "Zone", "service_zone"]],
        on="LocationID",
        how="left",
        validate="many_to_one",
    )

    # Reproject to EPSG:4326 (WGS 84) for Elasticsearch geo_shape compatibility
    if enriched_gdf.crs is not None and str(enriched_gdf.crs).upper() != TARGET_GEO_CRS:
        enriched_gdf = enriched_gdf.to_crs(TARGET_GEO_CRS)

    # Inspect geometry integrity without fabricating coordinates
    invalid_geom_count = int((~enriched_gdf.geometry.is_valid).sum())
    empty_geom_count = int(enriched_gdf.geometry.is_empty.sum())
    null_geom_count = int(enriched_gdf.geometry.isna().sum())

    # Identify matched vs lookup-only zones (e.g. 264 Unknown, 265 Outside of NYC)
    shape_ids = set(enriched_gdf["LocationID"].tolist())
    lookup_ids = set(lookup_df["LocationID"].tolist())
    unmatched_in_lookup = sorted(lookup_ids - shape_ids)
    unmatched_in_shapes = sorted(shape_ids - lookup_ids)
    duplicate_shape_ids = sorted(
        enriched_gdf.loc[enriched_gdf["LocationID"].duplicated(keep=False), "LocationID"]
        .unique()
        .tolist()
    )

    # Save GeoJSON (WGS 84) for Elasticsearch geo_shape indexing in later phases
    enriched_gdf.to_file(geojson_out, driver="GeoJSON")
    # Also save GeoParquet for fast local spatial joins if needed
    enriched_gdf.to_parquet(parquet_out, index=False)

    geometry_types = {str(k): int(v) for k, v in enriched_gdf.geometry.geom_type.value_counts().items()}

    report = {
        "zip_path": str(zip_path),
        "zip_entries": zip_entries,
        "boundary_files": boundary_info,
        "source_crs": source_crs,
        "target_crs": str(enriched_gdf.crs),
        "shape_feature_count": int(len(enriched_gdf)),
        "unique_shape_location_id_count": len(shape_ids),
        "duplicate_shape_location_ids": duplicate_shape_ids,
        "lookup_zone_count": int(len(lookup_df)),
        "matched_location_ids_count": len(shape_ids & lookup_ids),
        "lookup_ids_without_geometry": [
            {
                "LocationID": int(row["LocationID"]),
                "Borough": row["Borough"],
                "Zone": row["Zone"],
            }
            for _, row in lookup_df[lookup_df["LocationID"].isin(unmatched_in_lookup)].iterrows()
        ],
        "shape_ids_missing_from_lookup": unmatched_in_shapes,
        "geometry_types": geometry_types,
        "invalid_geometry_count": invalid_geom_count,
        "empty_geometry_count": empty_geom_count,
        "null_geometry_count": null_geom_count,
        "output_columns": list(enriched_gdf.columns),
        "outputs": {
            "geojson_path": str(geojson_out),
            "geoparquet_path": str(parquet_out),
        },
    }

    report_out.write_text(json.dumps(report, indent=2), encoding="utf-8")
    logger.info("Saved zone mapping report to %s", report_out)
    return enriched_gdf, report


if __name__ == "__main__":
    configure_logging()
    build_enriched_zone_boundaries()
