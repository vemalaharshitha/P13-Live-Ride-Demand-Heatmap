"""Matplotlib chart generator for Phase 6 Analytics and Evaluation (10 charts)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

_BOROUGH_COLORS = {
    "Manhattan": "#1f77b4",
    "Queens": "#ff7f0e",
    "Brooklyn": "#2ca02c",
    "Bronx": "#d62728",
    "Staten Island": "#9467bd",
    "N/A": "#7f7f7f",
    "Unknown": "#8c564b",
    "EWR": "#17becf",
}


def _configure_style() -> None:
    plt.rcParams.update(
        {
            "figure.facecolor": "white",
            "axes.facecolor": "#fbfcfe",
            "axes.edgecolor": "#cbd5e1",
            "axes.grid": True,
            "grid.color": "#e2e8f0",
            "grid.linestyle": "--",
            "grid.alpha": 0.7,
            "font.size": 10,
        }
    )


def generate_phase6_charts(
    output_dir: Path,
    temporal_df: pd.DataFrame,
    zone_df: pd.DataFrame,
    borough_df: pd.DataFrame,
    demand_df: pd.DataFrame,
    high_demand_df: pd.DataFrame,
    summary: dict[str, Any],
    phase5_dir: Path,
) -> list[Path]:
    """Generate the 10 Phase 6 analytical and evaluation charts in output_dir."""
    _configure_style()
    output_dir.mkdir(parents=True, exist_ok=True)
    generated: list[Path] = []

    prod_df = pd.read_csv(phase5_dir / "producer_performance.csv")
    cons_df = pd.read_csv(phase5_dir / "consumer_performance.csv")
    e2e_df = pd.read_csv(phase5_dir / "end_to_end_performance.csv")

    t_sum = summary["temporal_analysis"]
    base = t_sum.get("longer_term_baseline", {})

    # 1. Five-Minute Taxi Demand Trend
    p1 = output_dir / "01_five_minute_taxi_demand_trend.png"
    fig, ax = plt.subplots(figsize=(10, 5.2))
    if not temporal_df.empty:
        x_labels = [
            f"{str(r['window_start'])[11:16]}-{str(r['window_end'])[11:16]}"
            for _, r in temporal_df.iterrows()
        ]
        x = np.arange(len(x_labels))
        bars = ax.bar(
            x,
            temporal_df["total_pickups"],
            width=0.45,
            color=["#2563eb", "#60a5fa"][: len(x)],
            edgecolor="#1e3a8a",
            label="ES Stream Total Pickups / 5-Min Window",
        )
        ax.plot(
            x,
            temporal_df["total_pickups"],
            color="#dc2626",
            marker="o",
            linewidth=2,
            label="Observed Stream Trajectory",
        )
        if base.get("mean_pickups_per_5min_window"):
            ax.axhline(
                float(base["mean_pickups_per_5min_window"]),
                color="#059669",
                linestyle="--",
                linewidth=1.8,
                label=f"Jan 2025 Monthly Mean ({base['mean_pickups_per_5min_window']} trips/5-min)",
            )
        if base.get("max_pickups_per_5min_window"):
            ax.text(
                0.98,
                0.94,
                f"Full-Month 5-Min Peak: {base['max_pickups_per_5min_window']:,} trips\n"
                f"at {base.get('max_five_min_window_start', 'N/A')}",
                transform=ax.transAxes,
                ha="right",
                va="top",
                fontsize=9,
                bbox={"boxstyle": "round,pad=0.35", "facecolor": "#fef3c7", "edgecolor": "#f59e0b"},
            )
        for idx, bar in enumerate(bars):
            val = int(bar.get_height())
            hd_cnt = int(temporal_df.iloc[idx]["high_demand_window_count"])
            az_cnt = int(temporal_df.iloc[idx]["active_zones"])
            ax.text(
                bar.get_x() + bar.get_width() / 2,
                val + max(temporal_df["total_pickups"].max() * 0.02, 5),
                f"{val} trips\n({az_cnt} zones, {hd_cnt} high-demand)",
                ha="center",
                va="bottom",
                fontsize=9,
                fontweight="bold",
            )
        ax.set_xticks(x)
        ax.set_xticklabels(x_labels)
        ax.set_ylim(0, max(temporal_df["total_pickups"].max(), float(base.get("mean_pickups_per_5min_window", 0))) * 1.42)
    ax.set_title("Five-Minute Taxi Demand Trend (2025-01-01 Replayed Stream vs Monthly Baseline)")
    ax.set_xlabel("Five-Minute Tumbling Window (UTC)")
    ax.set_ylabel("Total Pickups (trips / 5 min)")
    ax.legend(loc="upper left", fontsize=8.5, ncol=1)
    fig.tight_layout()
    fig.savefig(p1, dpi=150)
    plt.close(fig)
    generated.append(p1)

    # 2. Top 10 Busiest Pickup Zones
    p2 = output_dir / "02_top_10_busiest_pickup_zones.png"
    fig, ax = plt.subplots(figsize=(10.5, 5.8))
    if not zone_df.empty:
        top10 = zone_df.head(10).iloc[::-1]
        labels = [f"{r['pickup_zone']} (#{int(r['PULocationID'])})" for _, r in top10.iterrows()]
        colors = [_BOROUGH_COLORS.get(str(r["pickup_borough"]), "#64748b") for _, r in top10.iterrows()]
        bars = ax.barh(labels, top10["total_pickups"], color=colors, edgecolor="#1e293b")
        for bar, (_, r) in zip(bars, top10.iterrows()):
            ax.text(
                bar.get_width() + 0.5,
                bar.get_y() + bar.get_height() / 2,
                f"{int(r['total_pickups'])} trips ({r['pct_of_total_demand']:.1f}%)",
                va="center",
                fontsize=9,
                fontweight="bold",
            )
        present_b = sorted(top10["pickup_borough"].unique())
        handles = [plt.Rectangle((0, 0), 1, 1, color=_BOROUGH_COLORS.get(b, "#64748b"), label=b) for b in present_b]
        ax.legend(handles=handles, title="Borough", loc="lower right", fontsize=8.5)
        ax.set_xlim(0, top10["total_pickups"].max() * 1.28)
    ax.set_title("Top 10 Busiest NYC Taxi Pickup Zones (Indexed Stream Demand)")
    ax.set_xlabel("Total Pickups (trips)")
    ax.set_ylabel("Taxi Pickup Zone (LocationID)")
    fig.tight_layout()
    fig.savefig(p2, dpi=150)
    plt.close(fig)
    generated.append(p2)

    # 3. Bottom 10 Active Pickup Zones
    p3 = output_dir / "03_bottom_10_active_pickup_zones.png"
    fig, ax = plt.subplots(figsize=(10.5, 5.8))
    if not zone_df.empty:
        bottom10 = (
            zone_df.sort_values(["total_pickups", "PULocationID"], ascending=[True, True])
            .head(10)
            .iloc[::-1]
        )
        labels = [
            f"{r['pickup_zone']} ({r['pickup_borough']}, #{int(r['PULocationID'])})"
            for _, r in bottom10.iterrows()
        ]
        colors = [_BOROUGH_COLORS.get(str(r["pickup_borough"]), "#64748b") for _, r in bottom10.iterrows()]
        bars = ax.barh(labels, bottom10["total_pickups"], color=colors, edgecolor="#1e293b")
        max_b = max(bottom10["total_pickups"].max(), 1)
        ax.set_xlim(0, max_b * 1.45)
        for bar, (_, r) in zip(bars, bottom10.iterrows()):
            ax.text(
                bar.get_width() + max_b * 0.03,
                bar.get_y() + bar.get_height() / 2,
                f"{int(r['total_pickups'])} trip ({r['pct_of_total_demand']:.2f}%, fare ${r['avg_fare_amount']:.2f})",
                va="center",
                fontsize=8.5,
            )
    ax.set_title("Bottom 10 Active Pickup Zones (Lowest Non-Zero Stream Volume)")
    ax.set_xlabel("Total Pickups (trips)")
    ax.set_ylabel("Taxi Pickup Zone (Borough, LocationID)")
    fig.tight_layout()
    fig.savefig(p3, dpi=150)
    plt.close(fig)
    generated.append(p3)

    # 4. Borough-Wise Pickup Demand
    p4 = output_dir / "04_borough_wise_pickup_demand.png"
    fig, ax = plt.subplots(figsize=(10, 5.4))
    if not borough_df.empty:
        colors = [_BOROUGH_COLORS.get(str(b), "#64748b") for b in borough_df["borough"]]
        x = np.arange(len(borough_df))
        bars = ax.bar(x, borough_df["total_pickups"], color=colors, edgecolor="#1e293b", width=0.58)
        for bar, (_, r) in zip(bars, borough_df.iterrows()):
            ax.text(
                bar.get_x() + bar.get_width() / 2,
                bar.get_height() + max(borough_df["total_pickups"].max() * 0.015, 4),
                f"{int(r['total_pickups'])}\n({int(r['active_zones'])}/{int(r['catalog_zones'])} zones)",
                ha="center",
                va="bottom",
                fontsize=8.5,
                fontweight="bold",
            )
        ax.set_xticks(x)
        ax.set_xticklabels(borough_df["borough"], rotation=20, ha="right")
        ax.set_ylim(0, max(borough_df["total_pickups"].max(), 10) * 1.18)
    ax.set_title("Borough-Wise Pickup Demand & Active Zone Coverage (All NYC Boroughs)")
    ax.set_xlabel("NYC Borough / Zone Category")
    ax.set_ylabel("Total Pickups (trips)")
    fig.tight_layout()
    fig.savefig(p4, dpi=150)
    plt.close(fig)
    generated.append(p4)

    # 5. Pickup Demand Distribution
    p5 = output_dir / "05_pickup_demand_distribution.png"
    fig, ax = plt.subplots(figsize=(10, 5.2))
    if not demand_df.empty:
        counts = demand_df["trip_count"].to_numpy()
        bins = np.arange(1, int(counts.max()) + 2) - 0.5
        ax.hist(counts, bins=bins, color="#3b82f6", edgecolor="#1e3a8a", alpha=0.85, label="Zone-Window Frequency")
        thresh = int(summary["high_demand_analysis"].get("configured_threshold") or 5)
        ax.axvline(
            thresh - 0.5,
            color="#dc2626",
            linestyle="--",
            linewidth=2,
            label=f"Configured High-Demand Threshold (>= {thresh} trips/5-min)",
        )
        mean_tc = float(counts.mean())
        ax.axvline(
            mean_tc,
            color="#059669",
            linestyle=":",
            linewidth=2,
            label=f"Mean Zone-Window Pickups ({mean_tc:.2f})",
        )
        ax.legend(loc="upper right", fontsize=8.5)
    ax.set_title("Pickup Demand Distribution Across 5-Minute Zone-Window Records (n=109)")
    ax.set_xlabel("Pickups per Zone per 5-Minute Window (trips)")
    ax.set_ylabel("Number of Zone-Window Documents (count)")
    fig.tight_layout()
    fig.savefig(p5, dpi=150)
    plt.close(fig)
    generated.append(p5)

    # 6. High-Demand Zone Frequency
    p6 = output_dir / "06_high_demand_zone_frequency.png"
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 5.4), gridspec_kw={"width_ratios": [1.5, 1.0]})
    if not high_demand_df.empty:
        top_hd = high_demand_df.head(15).iloc[::-1]
        labels = [f"{r['pickup_zone']} (#{int(r['PULocationID'])})" for _, r in top_hd.iterrows()]
        colors = [_BOROUGH_COLORS.get(str(r["pickup_borough"]), "#f59e0b") for _, r in top_hd.iterrows()]
        bars = ax1.barh(labels, top_hd["total_high_demand_pickups"], color=colors, edgecolor="#1e293b")
        for bar, (_, r) in zip(bars, top_hd.iterrows()):
            ax1.text(
                bar.get_width() + 0.4,
                bar.get_y() + bar.get_height() / 2,
                f"{int(r['total_high_demand_pickups'])} trips ({int(r['high_demand_windows'])} win)",
                va="center",
                fontsize=8,
            )
        ax1.set_xlim(0, top_hd["total_high_demand_pickups"].max() * 1.32)
        ax1.set_title("Top High-Demand Zones (Pickups & Window Frequency)")
        ax1.set_xlabel("Total High-Demand Pickups (trips)")
        ax1.set_ylabel("Pickup Zone")

        hd_b = pd.DataFrame(summary["high_demand_analysis"].get("high_demand_by_borough", []))
        if not hd_b.empty:
            b_colors = [_BOROUGH_COLORS.get(str(b), "#64748b") for b in hd_b["pickup_borough"]]
            bars2 = ax2.bar(
                hd_b["pickup_borough"],
                hd_b["high_demand_windows"],
                color=b_colors,
                edgecolor="#1e293b",
                width=0.5,
            )
            for bar, (_, r) in zip(bars2, hd_b.iterrows()):
                ax2.text(
                    bar.get_x() + bar.get_width() / 2,
                    bar.get_height() + 0.8,
                    f"{int(r['high_demand_windows'])} win\n({int(r['unique_high_demand_zones'])} zones)",
                    ha="center",
                    va="bottom",
                    fontsize=8.5,
                    fontweight="bold",
                )
            ax2.set_ylim(0, hd_b["high_demand_windows"].max() * 1.24)
        ax2.set_title("High-Demand Windows by Borough")
        ax2.set_xlabel("Borough")
        ax2.set_ylabel("Flagged High-Demand Windows (count)")
    fig.suptitle(
        f"High-Demand Zone Frequency (Threshold >= {summary['high_demand_analysis'].get('configured_threshold')} trips/5-min)",
        fontsize=12,
        fontweight="bold",
    )
    fig.tight_layout()
    fig.savefig(p6, dpi=150)
    plt.close(fig)
    generated.append(p6)

    # 7. Producer vs Consumer Throughput
    p7 = output_dir / "07_producer_vs_consumer_throughput.png"
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 5.2))
    prod_labels = [f"{r['replay_speed']:.0f}x\n({int(r['target_events'])})" for _, r in prod_df.iterrows()]
    e2e_labels = [f"E2E {int(r['target_events'])}\n({r['replay_speed']:.0f}x)" for _, r in e2e_df.iterrows()]
    x_left = np.arange(len(prod_labels) + len(e2e_labels))
    vals_left = list(prod_df["events_per_second"]) + list(e2e_df["throughput_events_per_s"])
    cols_left = ["#2563eb"] * len(prod_df) + ["#0d9488"] * len(e2e_df)
    bars_l = ax1.bar(x_left, vals_left, color=cols_left, edgecolor="#1e293b")
    for bar, val in zip(bars_l, vals_left):
        ax1.text(bar.get_x() + bar.get_width() / 2, val + 4, f"{val:.1f}", ha="center", va="bottom", fontsize=8.5)
    ax1.set_xticks(x_left)
    ax1.set_xticklabels(prod_labels + e2e_labels, fontsize=8.5)
    ax1.set_ylim(0, max(vals_left) * 1.30)
    ax1.set_title("Producer & End-to-End Streaming Throughput")
    ax1.set_xlabel("Stage Scenario (Replay Speed & Volume)")
    ax1.set_ylabel("Throughput (events / second)")
    ax1.legend(
        handles=[
            plt.Rectangle((0, 0), 1, 1, color="#2563eb", label="Kafka Producer (acks=all + replay pacing)"),
            plt.Rectangle((0, 0), 1, 1, color="#0d9488", label="End-to-End (Producer → Kafka → Consumer → ES)"),
        ],
        loc="upper left",
        fontsize=8,
    )

    cons_labels = [
        f"{int(r['target_events'])} ev\n({r['elasticsearch_enabled']})" for _, r in cons_df.iterrows()
    ]
    cols_c = ["#16a34a" if m == "JSONL_ONLY" else "#f97316" for m in cons_df["elasticsearch_enabled"]]
    bars_c = ax2.bar(cons_labels, cons_df["events_per_second"], color=cols_c, edgecolor="#1e293b")
    for bar, val in zip(bars_c, cons_df["events_per_second"]):
        ax2.text(bar.get_x() + bar.get_width() / 2, val + max(cons_df["events_per_second"].max() * 0.02, 50), f"{val:.1f}", ha="center", va="bottom", fontsize=8.5)
    ax2.set_ylim(0, cons_df["events_per_second"].max() * 1.18)
    ax2.set_title("Consumer Throughput (Memory+JSONL vs ES+JSONL Sink)")
    ax2.set_xlabel("Consumer Benchmark Scenario")
    ax2.set_ylabel("Throughput (events / second)")
    fig.suptitle("Phase 5 Pipeline Benchmark Comparison: Producer vs Consumer vs End-to-End", fontweight="bold")
    fig.tight_layout()
    fig.savefig(p7, dpi=150)
    plt.close(fig)
    generated.append(p7)

    # 8. End-to-End Latency Analysis
    p8 = output_dir / "08_end_to_end_latency_analysis.png"
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 5.2))
    stage_names = [f"Prod {r['replay_speed']:.0f}x" for _, r in prod_df.iterrows()] + [
        f"Cons {int(r['target_events'])}\n({r['elasticsearch_enabled']})" for _, r in cons_df.iterrows()
    ]
    stage_lat = list(prod_df["avg_publishing_latency_ms"]) + list(cons_df["avg_processing_latency_ms"])
    stage_cols = ["#f59e0b"] * len(prod_df) + ["#8b5cf6"] * len(cons_df)
    bars_s = ax1.bar(np.arange(len(stage_names)), stage_lat, color=stage_cols, edgecolor="#1e293b")
    for bar, val in zip(bars_s, stage_lat):
        ax1.text(bar.get_x() + bar.get_width() / 2, val + 0.3, f"{val:.2f}", ha="center", va="bottom", fontsize=8)
    ax1.set_xticks(np.arange(len(stage_names)))
    ax1.set_xticklabels(stage_names, rotation=25, ha="right", fontsize=8)
    ax1.set_ylim(0, max(stage_lat) * 1.18)
    ax1.set_title("Stage-Level Average Latency (ms / event)")
    ax1.set_ylabel("Average Latency (ms / event)")

    e2e_x = [f"{int(r['target_events'])} events\n({r['replay_speed']:.0f}x)" for _, r in e2e_df.iterrows()]
    bars_e = ax2.bar(e2e_x, e2e_df["avg_e2e_latency_ms"], color="#dc2626", edgecolor="#7f1d1d", width=0.5)
    for bar, (_, r) in zip(bars_e, e2e_df.iterrows()):
        ax2.text(
            bar.get_x() + bar.get_width() / 2,
            bar.get_height() + 0.4,
            f"{r['avg_e2e_latency_ms']:.2f} ms\n({r['data_delivery_pct']:.0f}% deliv.)",
            ha="center",
            va="bottom",
            fontsize=8.5,
            fontweight="bold",
        )
    ax2.set_ylim(0, e2e_df["avg_e2e_latency_ms"].max() * 1.24)
    ax2.set_title("End-to-End Pipeline Latency & Delivery Rate")
    ax2.set_xlabel("End-to-End Scenario")
    ax2.set_ylabel("Average End-to-End Latency (ms / event)")
    fig.suptitle("Stage & End-to-End Latency Analysis (Phase 5 Measured Benchmarks)", fontweight="bold")
    fig.tight_layout()
    fig.savefig(p8, dpi=150)
    plt.close(fig)
    generated.append(p8)

    # 9. Demand Contribution by Borough
    p9 = output_dir / "09_demand_contribution_by_borough.png"
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 5.2))
    if not borough_df.empty:
        active_b = borough_df[borough_df["total_pickups"] > 0].copy()
        if not active_b.empty:
            pie_colors = [_BOROUGH_COLORS.get(str(b), "#64748b") for b in active_b["borough"]]
            wedges, texts, autotexts = ax1.pie(
                active_b["total_pickups"],
                labels=None,
                autopct=lambda pct: f"{pct:.1f}%" if pct >= 1.0 else "",
                colors=pie_colors,
                startangle=140,
                wedgeprops={"width": 0.48, "edgecolor": "white"},
                pctdistance=0.76,
            )
            legend_labels = [
                f"{r['borough']}: {int(r['total_pickups'])} trips ({r['pct_of_total_demand']:.2f}%)"
                for _, r in active_b.iterrows()
            ]
            ax1.legend(wedges, legend_labels, title="Active Boroughs", loc="lower center", bbox_to_anchor=(0.5, -0.18), fontsize=8)
        ax1.set_title("Share of Total Pickups by Borough")

        x_b = np.arange(len(borough_df))
        width = 0.38
        ax2.bar(
            x_b - width / 2,
            borough_df["avg_pickups_per_active_zone"],
            width=width,
            color="#2563eb",
            label="Avg Pickups / Active Zone",
        )
        ax2.bar(
            x_b + width / 2,
            borough_df["avg_pickups_per_catalog_zone"],
            width=width,
            color="#93c5fd",
            label="Avg Pickups / Catalog Zone",
        )
        for idx, (_, r) in enumerate(borough_df.iterrows()):
            val = float(r["avg_pickups_per_active_zone"])
            if val > 0:
                ax2.text(idx - width / 2, val + 0.25, f"{val:.1f}", ha="center", va="bottom", fontsize=8)
        ax2.set_xticks(x_b)
        ax2.set_xticklabels(borough_df["borough"], rotation=22, ha="right", fontsize=8.5)
        ax2.set_ylim(0, max(borough_df["avg_pickups_per_active_zone"].max(), 5) * 1.22)
        ax2.set_ylabel("Average Pickups per Zone (trips)")
        ax2.set_title("Pickup Intensity per Zone Across NYC Boroughs")
        ax2.legend(loc="upper right", fontsize=8)
    fig.suptitle("Demand Contribution & Zone Intensity by Borough", fontweight="bold")
    fig.tight_layout()
    fig.savefig(p9, dpi=150)
    plt.close(fig)
    generated.append(p9)

    # 10. Peak-Demand Window Analysis
    p10 = output_dir / "10_peak_demand_window_analysis.png"
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12.5, 5.2))
    if not temporal_df.empty:
        win_lbls = [
            f"{str(r['window_start'])[11:16]}–{str(r['window_end'])[11:16]}"
            for _, r in temporal_df.iterrows()
        ]
        xw = np.arange(len(win_lbls))
        w = 0.28
        ax1.bar(xw - w, temporal_df["active_zones"], width=w, color="#0284c7", label="Active Zones")
        ax1.bar(xw, temporal_df["high_demand_window_count"], width=w, color="#dc2626", label="High-Demand Zones")
        ax1.bar(xw + w, temporal_df["max_zone_pickups"], width=w, color="#f59e0b", label="Peak Zone Pickups")
        for idx, (_, r) in enumerate(temporal_df.iterrows()):
            ax1.text(idx - w, r["active_zones"] + 1, str(int(r["active_zones"])), ha="center", fontsize=8.5)
            ax1.text(idx, r["high_demand_window_count"] + 1, str(int(r["high_demand_window_count"])), ha="center", fontsize=8.5)
            ax1.text(idx + w, r["max_zone_pickups"] + 1, str(int(r["max_zone_pickups"])), ha="center", fontsize=8.5)
        ax1.set_xticks(xw)
        ax1.set_xticklabels(win_lbls)
        ax1.set_ylim(0, max(temporal_df["active_zones"].max(), temporal_df["max_zone_pickups"].max()) * 1.22)
        ax1.set_title("ES Stream Window Anatomy (Active Zones vs Peak Intensity)")
        ax1.set_xlabel("Five-Minute Window (2025-01-01 UTC)")
        ax1.set_ylabel("Count (zones or trips)")
        ax1.legend(loc="upper right", fontsize=8)

    hourly = base.get("hourly_pickups", {})
    if hourly:
        hours = [int(h) for h in sorted(hourly.keys())]
        h_vals = [hourly[f"{h:02d}"] / 1000.0 for h in hours]
        ax2.plot(hours, h_vals, color="#0f766e", marker="o", linewidth=2, label="Jan 2025 Hourly Pickups (k)")
        ax2.axvspan(-0.4, 0.4, color="#fde68a", alpha=0.6, label="00:00h ES Stream Context Hour")
        peak_hr = int(str(base.get("peak_hour", "18:00")).split(":")[0])
        peak_val = max(h_vals)
        ax2.annotate(
            f"Monthly Peak Hour: {base.get('peak_hour')}\n({base.get('peak_hour_pickups', 0):,} trips)",
            xy=(peak_hr, peak_val),
            xytext=(3, peak_val * 1.03),
            arrowprops={"arrowstyle": "->", "color": "#dc2626"},
            fontsize=8.5,
            bbox={"boxstyle": "round,pad=0.3", "facecolor": "#fee2e2", "edgecolor": "#dc2626"},
        )
        ax2.set_ylim(0, peak_val * 1.20)
        ax2.set_xticks(range(0, 24, 2))
        ax2.set_xlabel("Hour of Day (00–23)")
        ax2.set_ylabel("Monthly Pickups (thousands of trips)")
        ax2.set_title("Longer-Term Jan 2025 Hourly Trend vs 00:05 ES Stream")
        ax2.legend(loc="lower right", fontsize=8)
    fig.suptitle("Peak-Demand Window Analysis: Observed Stream vs Longer-Term Trends", fontweight="bold")
    fig.tight_layout()
    fig.savefig(p10, dpi=150)
    plt.close(fig)
    generated.append(p10)

    return generated
