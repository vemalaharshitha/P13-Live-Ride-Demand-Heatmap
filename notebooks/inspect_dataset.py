"""Phase 1 runner and Matplotlib visualization generator for P-13 Ride-Demand Heatmap."""

from __future__ import annotations

import logging
import os
import tempfile
from collections import Counter
from pathlib import Path
from typing import Any

os.environ.setdefault("MPLCONFIGDIR", tempfile.gettempdir())
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from config.settings import (
    PARQUET_BATCH_SIZE,
    REPORTS_DIR,
    TRIP_DATA_PATH,
    ZONE_LOOKUP_PATH,
    configure_logging,
    ensure_output_directories,
)
from preprocessing.data_cleaner import clean_and_enrich_trips
from preprocessing.data_inspector import run_inspection
from preprocessing.data_validator import validate_parquet_dataset
from preprocessing.zone_mapper import build_enriched_zone_boundaries

logger = logging.getLogger(__name__)


def _compute_chart_aggregates(
    parquet_path: Path,
    lookup_csv_path: Path,
    batch_size: int = PARQUET_BATCH_SIZE,
) -> dict[str, Any]:
    """Stream trip Parquet columns to aggregate zone, borough, and clipped distance counts."""
    lookup_df = pd.read_csv(lookup_csv_path, keep_default_na=False, na_values=[""])
    lookup_df["LocationID"] = pd.to_numeric(lookup_df["LocationID"], errors="raise").astype(int)
    id_to_borough = dict(zip(lookup_df["LocationID"], lookup_df["Borough"]))
    id_to_zone = dict(zip(lookup_df["LocationID"], lookup_df["Zone"]))

    pf = pq.ParquetFile(parquet_path)
    pu_counts: Counter[int] = Counter()
    borough_counts: Counter[str] = Counter()

    # Fixed 0.5-mile histogram bins from 0 to 25 miles (50 bins)
    hist_edges = np.linspace(0.0, 25.0, 51)
    hist_counts = np.zeros(len(hist_edges) - 1, dtype=np.int64)
    distances_above_25 = 0
    distances_below_0 = 0

    for batch in pf.iter_batches(batch_size=batch_size, columns=["PULocationID", "trip_distance"]):
        df = batch.to_pandas()

        pu_vc = df["PULocationID"].dropna().astype(int).value_counts()
        for zid, cnt in pu_vc.items():
            zid_int = int(zid)
            cnt_int = int(cnt)
            pu_counts[zid_int] += cnt_int
            borough_counts[id_to_borough.get(zid_int, "Unmapped")] += cnt_int

        td = pd.to_numeric(df["trip_distance"], errors="coerce").dropna().to_numpy(dtype=np.float64)
        distances_below_0 += int((td < 0).sum())
        distances_above_25 += int((td > 25.0).sum())
        in_range = td[(td >= 0.0) & (td <= 25.0)]
        if in_range.size > 0:
            counts, _ = np.histogram(in_range, bins=hist_edges)
            hist_counts += counts

    top_10 = [
        {
            "LocationID": zid,
            "zone_label": f"{id_to_zone.get(zid, 'Unknown')} ({id_to_borough.get(zid, 'Unknown')}) [{zid}]",
            "trip_count": cnt,
        }
        for zid, cnt in pu_counts.most_common(10)
    ]

    return {
        "top_10_zones": top_10,
        "borough_counts": dict(borough_counts.most_common()),
        "hist_edges": hist_edges,
        "hist_counts": hist_counts,
        "distances_above_25": distances_above_25,
        "distances_below_0": distances_below_0,
    }


def generate_visualizations(
    inspection_report: dict[str, Any],
    parquet_path: Path = TRIP_DATA_PATH,
    lookup_csv_path: Path = ZONE_LOOKUP_PATH,
    reports_dir: Path = REPORTS_DIR,
) -> list[Path]:
    """Generate the five required Phase 1 Matplotlib visualizations in reports/."""
    ensure_output_directories()
    plt.style.use("seaborn-v0_8-whitegrid")

    parquet_stats = inspection_report["parquet_dataset"]
    aggregates = _compute_chart_aggregates(parquet_path, lookup_csv_path)
    generated_paths: list[Path] = []

    # 1. Taxi pickups by hour
    hourly = parquet_stats["pickup_distribution_by_hour"]
    hours = [int(h) for h in hourly.keys()]
    counts = [int(v) for v in hourly.values()]

    fig, ax = plt.subplots(figsize=(11, 5.5))
    bars = ax.bar(hours, counts, color="#1f77b4", edgecolor="#0f4c81", linewidth=0.8)
    ax.set_title("NYC Yellow Taxi Pickups by Hour (January 2025)", fontsize=14, fontweight="bold", pad=12)
    ax.set_xlabel("Pickup Hour of Day (0-23)", fontsize=11)
    ax.set_ylabel("Number of Pickups", fontsize=11)
    ax.set_xticks(hours)
    ax.yaxis.set_major_formatter(plt.FuncFormatter(lambda x, _: f"{int(x):,}"))
    peak_idx = int(np.argmax(counts))
    bars[peak_idx].set_color("#d62728")
    ax.annotate(
        f"Peak: {hours[peak_idx]:02d}:00 ({counts[peak_idx]:,})",
        xy=(hours[peak_idx], counts[peak_idx]),
        xytext=(hours[peak_idx] - 3.5 if hours[peak_idx] > 12 else hours[peak_idx] + 1, counts[peak_idx] * 1.03),
        fontsize=9,
        fontweight="bold",
        color="#d62728",
    )
    ax.set_ylim(0, max(counts) * 1.12)
    fig.tight_layout()
    chart1 = reports_dir / "01_pickups_by_hour.png"
    fig.savefig(chart1, dpi=150)
    plt.close(fig)
    generated_paths.append(chart1)

    # 2. Top 10 pickup zones
    top10 = list(reversed(aggregates["top_10_zones"]))
    labels = [item["zone_label"] for item in top10]
    zone_vals = [item["trip_count"] for item in top10]

    fig, ax = plt.subplots(figsize=(12, 6))
    y_pos = np.arange(len(labels))
    ax.barh(y_pos, zone_vals, color="#2ca02c", edgecolor="#1b6b1b", linewidth=0.8)
    ax.set_yticks(y_pos)
    ax.set_yticklabels(labels, fontsize=9.5)
    ax.set_xlabel("Number of Pickups", fontsize=11)
    ax.set_title("Top 10 NYC Taxi Pickup Zones (January 2025)", fontsize=14, fontweight="bold", pad=12)
    ax.xaxis.set_major_formatter(plt.FuncFormatter(lambda x, _: f"{int(x):,}"))
    for i, val in enumerate(zone_vals):
        ax.text(val + max(zone_vals) * 0.01, i, f"{val:,}", va="center", fontsize=8.5)
    ax.set_xlim(0, max(zone_vals) * 1.15)
    fig.tight_layout()
    chart2 = reports_dir / "02_top_10_pickup_zones.png"
    fig.savefig(chart2, dpi=150)
    plt.close(fig)
    generated_paths.append(chart2)

    # 3. Pickup distribution by borough
    boroughs = list(aggregates["borough_counts"].keys())
    b_vals = list(aggregates["borough_counts"].values())

    fig, ax = plt.subplots(figsize=(10, 5.5))
    x_pos = np.arange(len(boroughs))
    ax.bar(x_pos, b_vals, color="#ff7f0e", edgecolor="#b35400", linewidth=0.8)
    ax.set_xticks(x_pos)
    ax.set_xticklabels(boroughs, rotation=20, ha="right", fontsize=10)
    ax.set_ylabel("Number of Pickups (log scale)" if max(b_vals) > 100 * max(1, min(b_vals)) else "Number of Pickups", fontsize=11)
    ax.set_title("Taxi Pickup Distribution by Borough (January 2025)", fontsize=14, fontweight="bold", pad=12)
    # Use log scale when Manhattan dwarfs smaller boroughs so all boroughs remain visible
    if len(b_vals) > 1 and max(b_vals) > 100 * max(1, min(b_vals)):
        ax.set_yscale("log")
    total_b = sum(b_vals)
    for i, val in enumerate(b_vals):
        pct = (val / total_b) * 100 if total_b else 0
        ax.text(i, val * 1.15, f"{val:,}\n({pct:.2f}%)", ha="center", va="bottom", fontsize=8.5)
    ax.set_ylim(bottom=1, top=max(b_vals) * 2.5)
    fig.tight_layout()
    chart3 = reports_dir / "03_pickups_by_borough.png"
    fig.savefig(chart3, dpi=150)
    plt.close(fig)
    generated_paths.append(chart3)

    # 4. Trip distance distribution (0-25 miles histogram + bucket breakdown)
    hist_edges = aggregates["hist_edges"]
    hist_counts = aggregates["hist_counts"]
    centers = (hist_edges[:-1] + hist_edges[1:]) / 2.0
    widths = np.diff(hist_edges)
    dist_buckets = parquet_stats["trip_distance_distribution"]["buckets"]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14, 5.5))
    ax1.bar(centers, hist_counts, width=widths * 0.9, color="#17becf", edgecolor="#0d7480", linewidth=0.5)
    ax1.set_title("Trip Distance Histogram (0–25 miles)", fontsize=12.5, fontweight="bold")
    ax1.set_xlabel("Trip Distance (miles)", fontsize=10.5)
    ax1.set_ylabel("Trip Count", fontsize=10.5)
    ax1.yaxis.set_major_formatter(plt.FuncFormatter(lambda x, _: f"{int(x):,}"))
    ax1.text(
        0.97,
        0.93,
        f"> 25 mi excluded from zoom: {aggregates['distances_above_25']:,}",
        transform=ax1.transAxes,
        ha="right",
        va="top",
        fontsize=9,
        bbox=dict(boxstyle="round,pad=0.3", facecolor="white", alpha=0.85),
    )

    bucket_labels = list(dist_buckets.keys())
    bucket_vals = list(dist_buckets.values())
    y_b = np.arange(len(bucket_labels))
    ax2.barh(y_b, bucket_vals, color="#9467bd", edgecolor="#563578", linewidth=0.8)
    ax2.set_yticks(y_b)
    ax2.set_yticklabels(bucket_labels, fontsize=9.5)
    ax2.set_xlabel("Trip Count", fontsize=10.5)
    ax2.set_title("Trip Distance Bucket Breakdown (All Trips)", fontsize=12.5, fontweight="bold")
    ax2.xaxis.set_major_formatter(plt.FuncFormatter(lambda x, _: f"{int(x):,}"))
    for i, val in enumerate(bucket_vals):
        ax2.text(val + max(bucket_vals) * 0.015, i, f"{val:,}", va="center", fontsize=8.5)
    ax2.set_xlim(0, max(bucket_vals) * 1.2)

    fig.suptitle("NYC Yellow Taxi Trip Distance Distribution (January 2025)", fontsize=14, fontweight="bold")
    fig.tight_layout()
    chart4 = reports_dir / "04_trip_distance_distribution.png"
    fig.savefig(chart4, dpi=150)
    plt.close(fig)
    generated_paths.append(chart4)

    # 5. Missing-value summary
    missing_map = parquet_stats["missing_values_per_column"]
    cols_sorted = sorted(
        missing_map.keys(),
        key=lambda c: missing_map[c]["missing_count"],
    )
    missing_counts = [missing_map[c]["missing_count"] for c in cols_sorted]
    missing_pcts = [missing_map[c]["missing_pct"] for c in cols_sorted]

    fig, ax = plt.subplots(figsize=(11, 7))
    y_m = np.arange(len(cols_sorted))
    colors = ["#d62728" if cnt > 0 else "#7f7f7f" for cnt in missing_counts]
    ax.barh(y_m, missing_counts, color=colors, edgecolor="#333333", linewidth=0.6)
    ax.set_yticks(y_m)
    ax.set_yticklabels(cols_sorted, fontsize=9.5)
    ax.set_xlabel("Missing Value Count", fontsize=11)
    ax.set_title("Missing-Value Summary Across Dataset Columns", fontsize=14, fontweight="bold", pad=12)
    ax.xaxis.set_major_formatter(plt.FuncFormatter(lambda x, _: f"{int(x):,}"))
    max_m = max(missing_counts) if missing_counts else 1
    for i, (cnt, pct) in enumerate(zip(missing_counts, missing_pcts)):
        label = f"{cnt:,} ({pct:.2f}%)" if cnt > 0 else "0 (0.00%)"
        ax.text(cnt + max(max_m, 1) * 0.015, i, label, va="center", fontsize=8.5)
    ax.set_xlim(0, max(max_m, 1) * 1.25)
    fig.tight_layout()
    chart5 = reports_dir / "05_missing_value_summary.png"
    fig.savefig(chart5, dpi=150)
    plt.close(fig)
    generated_paths.append(chart5)

    for p in generated_paths:
        logger.info("Saved visualization: %s", p)

    return generated_paths


def main() -> None:
    """Execute the full Phase 1 pipeline: inspection, validation, zone mapping, cleaning, and charts."""
    configure_logging()
    ensure_output_directories()

    inspection_report = run_inspection()
    validation_report = validate_parquet_dataset()
    _, zone_report = build_enriched_zone_boundaries()
    cleaning_summary = clean_and_enrich_trips()
    charts = generate_visualizations(inspection_report)

    logger.info("=== PHASE 1 EXECUTION SUMMARY ===")
    logger.info("Raw rows: %s", f"{inspection_report['parquet_dataset']['dimensions']['num_rows']:,}")
    logger.info("Valid rows: %s", f"{validation_report['valid_records']:,}")
    logger.info("Invalid rows: %s", f"{validation_report['invalid_records']:,}")
    logger.info("Zone features mapped: %d", zone_report["matched_location_ids_count"])
    logger.info("Cleaned output: %s", cleaning_summary["cleaned_parquet_path"])
    logger.info("Enriched output: %s", cleaning_summary["zone_enriched_parquet_path"])
    logger.info("Charts generated: %d", len(charts))


if __name__ == "__main__":
    main()
