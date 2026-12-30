"""Matplotlib chart generators for Phase 5 performance and reliability reports."""

from __future__ import annotations

import logging
import os
import tempfile
from pathlib import Path
from typing import Any

os.environ.setdefault("MPLCONFIGDIR", tempfile.gettempdir())
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

logger = logging.getLogger(__name__)


def generate_phase5_charts(
    producer_rows: list[dict[str, Any]],
    consumer_rows: list[dict[str, Any]],
    e2e_rows: list[dict[str, Any]],
    reliability_rows: list[dict[str, Any]],
    output_dir: Path,
) -> list[Path]:
    """Generate the five Phase 5 performance and reliability Matplotlib charts."""
    output_dir.mkdir(parents=True, exist_ok=True)
    plt.style.use("seaborn-v0_8-whitegrid")
    generated: list[Path] = []

    # 1. Producer throughput
    labels_p = [f"{r['replay_speed']:.0f}x\n({r['target_events']} ev)" for r in producer_rows]
    tput_p = [float(r["events_per_second"]) for r in producer_rows]
    fig, ax = plt.subplots(figsize=(10, 5.5))
    x = np.arange(len(labels_p))
    bars = ax.bar(x, tput_p, color="#1f77b4", edgecolor="#0f4c81", linewidth=0.8)
    ax.set_xticks(x)
    ax.set_xticklabels(labels_p, fontsize=9.5)
    ax.set_ylabel("Events Produced / Second", fontsize=11)
    ax.set_title("Phase 5: Kafka Producer Throughput Across Replay Speeds", fontsize=13.5, fontweight="bold", pad=12)
    for b, val in zip(bars, tput_p):
        ax.text(b.get_x() + b.get_width() / 2, val + max(tput_p) * 0.02, f"{val:.2f}", ha="center", va="bottom", fontsize=9)
    ax.set_ylim(0, max(tput_p) * 1.15 if tput_p else 1)
    fig.tight_layout()
    p1 = output_dir / "01_producer_throughput.png"
    fig.savefig(p1, dpi=150)
    plt.close(fig)
    generated.append(p1)

    # 2. Consumer throughput
    labels_c = [f"{r['target_events']} events\n({r['elasticsearch_enabled']})" for r in consumer_rows]
    tput_c = [float(r["events_per_second"]) for r in consumer_rows]
    fig, ax = plt.subplots(figsize=(10, 5.5))
    xc = np.arange(len(labels_c))
    bars_c = ax.bar(xc, tput_c, color="#2ca02c", edgecolor="#1b6b1b", linewidth=0.8)
    ax.set_xticks(xc)
    ax.set_xticklabels(labels_c, fontsize=9.5)
    ax.set_ylabel("Events Processed / Second", fontsize=11)
    ax.set_title("Phase 5: Kafka Consumer & 5-Min Aggregation Throughput", fontsize=13.5, fontweight="bold", pad=12)
    for b, val in zip(bars_c, tput_c):
        ax.text(b.get_x() + b.get_width() / 2, val + max(tput_c) * 0.02, f"{val:.2f}", ha="center", va="bottom", fontsize=9)
    ax.set_ylim(0, max(tput_c) * 1.15 if tput_c else 1)
    fig.tight_layout()
    p2 = output_dir / "02_consumer_throughput.png"
    fig.savefig(p2, dpi=150)
    plt.close(fig)
    generated.append(p2)

    # 3. Processing latency (Producer publish vs Consumer processing latency)
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13.5, 5.2))
    lat_p = [float(r["avg_publishing_latency_ms"]) for r in producer_rows]
    bars_lp = ax1.bar(np.arange(len(labels_p)), lat_p, color="#ff7f0e", edgecolor="#b35400", linewidth=0.8)
    ax1.set_xticks(np.arange(len(labels_p)))
    ax1.set_xticklabels(labels_p, fontsize=9)
    ax1.set_ylabel("Avg Publish Latency (ms / event)", fontsize=10.5)
    ax1.set_title("Producer Average Event Latency", fontsize=12, fontweight="bold")
    for b, val in zip(bars_lp, lat_p):
        ax1.text(b.get_x() + b.get_width() / 2, val + max(lat_p) * 0.02, f"{val:.2f} ms", ha="center", va="bottom", fontsize=8.5)
    ax1.set_ylim(0, max(lat_p) * 1.18 if lat_p else 1)

    lat_c = [float(r["avg_processing_latency_ms"]) for r in consumer_rows]
    bars_lc = ax2.bar(np.arange(len(labels_c)), lat_c, color="#9467bd", edgecolor="#563578", linewidth=0.8)
    ax2.set_xticks(np.arange(len(labels_c)))
    ax2.set_xticklabels(labels_c, fontsize=9)
    ax2.set_ylabel("Avg Processing Latency (ms / event)", fontsize=10.5)
    ax2.set_title("Consumer Average Processing Latency", fontsize=12, fontweight="bold")
    for b, val in zip(bars_lc, lat_c):
        ax2.text(b.get_x() + b.get_width() / 2, val + max(lat_c) * 0.02, f"{val:.2f} ms", ha="center", va="bottom", fontsize=8.5)
    ax2.set_ylim(0, max(lat_c) * 1.18 if lat_c else 1)

    fig.suptitle("Phase 5: Per-Stage Event Processing Latency", fontsize=13.5, fontweight="bold")
    fig.tight_layout()
    p3 = output_dir / "03_processing_latency.png"
    fig.savefig(p3, dpi=150)
    plt.close(fig)
    generated.append(p3)

    # 4. End-to-end latency & throughput
    labels_e = [f"{r['target_events']} events\n({r['replay_speed']:.0f}x)" for r in e2e_rows]
    lat_e = [float(r["avg_e2e_latency_ms"]) for r in e2e_rows]
    tput_e = [float(r["throughput_events_per_s"]) for r in e2e_rows]

    fig, (ax_l, ax_r) = plt.subplots(1, 2, figsize=(13.5, 5.2))
    xe = np.arange(len(labels_e))
    bl = ax_l.bar(xe, lat_e, color="#d62728", edgecolor="#8b1a1a", linewidth=0.8)
    ax_l.set_xticks(xe)
    ax_l.set_xticklabels(labels_e, fontsize=9.5)
    ax_l.set_ylabel("Avg End-to-End Latency (ms / event)", fontsize=10.5)
    ax_l.set_title("End-to-End Latency (Producer → ES)", fontsize=12, fontweight="bold")
    for b, val in zip(bl, lat_e):
        ax_l.text(b.get_x() + b.get_width() / 2, val + max(lat_e) * 0.02, f"{val:.2f} ms", ha="center", va="bottom", fontsize=9)
    ax_l.set_ylim(0, max(lat_e) * 1.18 if lat_e else 1)

    br = ax_r.bar(xe, tput_e, color="#17becf", edgecolor="#0d7480", linewidth=0.8)
    ax_r.set_xticks(xe)
    ax_r.set_xticklabels(labels_e, fontsize=9.5)
    ax_r.set_ylabel("End-to-End Throughput (events / sec)", fontsize=10.5)
    ax_r.set_title("End-to-End Throughput (Producer → ES)", fontsize=12, fontweight="bold")
    for b, val in zip(br, tput_e):
        ax_r.text(b.get_x() + b.get_width() / 2, val + max(tput_e) * 0.02, f"{val:.2f}", ha="center", va="bottom", fontsize=9)
    ax_r.set_ylim(0, max(tput_e) * 1.18 if tput_e else 1)

    fig.suptitle("Phase 5: End-to-End Streaming Pipeline Performance", fontsize=13.5, fontweight="bold")
    fig.tight_layout()
    p4 = output_dir / "04_end_to_end_latency.png"
    fig.savefig(p4, dpi=150)
    plt.close(fig)
    generated.append(p4)

    # 5. Reliability test results
    rel_names = [r["scenario_name"] for r in reliability_rows]
    rel_durations = [float(r["duration_ms"]) for r in reliability_rows]
    rel_colors = ["#2ca02c" if r["status"] == "PASS" else "#d62728" for r in reliability_rows]

    fig, ax = plt.subplots(figsize=(12, 6.2))
    yr = np.arange(len(rel_names))
    ax.barh(yr, rel_durations, color=rel_colors, edgecolor="#333333", linewidth=0.7)
    ax.set_yticks(yr)
    ax.set_yticklabels(rel_names, fontsize=9.5)
    ax.invert_yaxis()
    ax.set_xlabel("Scenario Execution Duration (ms)", fontsize=11)
    ax.set_title("Phase 5: Reliability & Fault-Tolerance Test Results (10 Scenarios)", fontsize=13.5, fontweight="bold", pad=12)
    max_d = max(rel_durations) if rel_durations else 1.0
    for i, (dur, row) in enumerate(zip(rel_durations, reliability_rows)):
        ax.text(dur + max_d * 0.015, i, f"{row['status']} ({dur:.1f} ms)", va="center", fontsize=8.5, fontweight="bold")
    ax.set_xlim(0, max_d * 1.28)
    fig.tight_layout()
    p5 = output_dir / "05_reliability_test_results.png"
    fig.savefig(p5, dpi=150)
    plt.close(fig)
    generated.append(p5)

    for path in generated:
        logger.info("Saved Phase 5 chart: %s", path)
    return generated
