"""Generate Phase 7 System Architecture and Data Flow diagrams."""

from __future__ import annotations

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

OUTPUT_DIR = Path(__file__).resolve().parent


def _draw_box(
    ax,
    x: float,
    y: float,
    w: float,
    h: float,
    title: str,
    subtitle: str = "",
    facecolor: str = "#eff6ff",
    edgecolor: str = "#1d4ed8",
    title_color: str = "#0f172a",
    fontsize: float = 9.5,
    sub_fontsize: float = 7.6,
    lw: float = 1.6,
) -> None:
    box = FancyBboxPatch(
        (x, y),
        w,
        h,
        boxstyle="round,pad=0.012,rounding_size=0.018",
        facecolor=facecolor,
        edgecolor=edgecolor,
        linewidth=lw,
        zorder=3,
    )
    ax.add_patch(box)
    if subtitle:
        ax.text(
            x + w / 2,
            y + h * 0.65,
            title,
            ha="center",
            va="center",
            fontsize=fontsize,
            fontweight="bold",
            color=title_color,
            zorder=4,
        )
        ax.text(
            x + w / 2,
            y + h * 0.30,
            subtitle,
            ha="center",
            va="center",
            fontsize=sub_fontsize,
            color="#334155",
            zorder=4,
        )
    else:
        ax.text(
            x + w / 2,
            y + h / 2,
            title,
            ha="center",
            va="center",
            fontsize=fontsize,
            fontweight="bold",
            color=title_color,
            zorder=4,
        )


def _draw_arrow(ax, x1: float, y1: float, x2: float, y2: float, label: str = "", color: str = "#334155", style: str = "-|>", ls: str = "-") -> None:
    arr = FancyArrowPatch(
        (x1, y1),
        (x2, y2),
        arrowstyle=style,
        mutation_scale=13,
        linewidth=1.6,
        color=color,
        linestyle=ls,
        zorder=2,
    )
    ax.add_patch(arr)
    if label:
        mx, my = (x1 + x2) / 2, (y1 + y2) / 2
        ax.text(
            mx,
            my + 0.022,
            label,
            ha="center",
            va="bottom",
            fontsize=7.0,
            color="#1e293b",
            bbox={"boxstyle": "round,pad=0.14", "facecolor": "white", "edgecolor": "none", "alpha": 0.85},
            zorder=5,
        )


def build_system_architecture() -> Path:
    fig, ax = plt.subplots(figsize=(15.5, 8.8))
    ax.set_xlim(0, 1)
    ax.set_ylim(0, 1)
    ax.axis("off")
    fig.patch.set_facecolor("white")

    # Title
    ax.text(
        0.5,
        0.955,
        "P-13 Live Ride-Demand Heatmap — System Architecture",
        ha="center",
        va="center",
        fontsize=16,
        fontweight="bold",
        color="#0f172a",
    )
    ax.text(
        0.5,
        0.918,
        "Course: MDI3005 – Advanced Data Engineering  |  Historical NYC TLC Yellow Taxi Records Replayed as a Streaming Pipeline (No Live GPS, No ML)",
        ha="center",
        va="center",
        fontsize=9.5,
        color="#475569",
    )

    # Docker Compose Container Boundary
    docker_zone = FancyBboxPatch(
        (0.355, 0.25),
        0.625,
        0.59,
        boxstyle="round,pad=0.012,rounding_size=0.02",
        facecolor="#f8fafc",
        edgecolor="#64748b",
        linewidth=1.5,
        linestyle="--",
        zorder=1,
    )
    ax.add_patch(docker_zone)
    ax.text(
        0.37,
        0.822,
        "Docker Compose Stack (Persistent Volumes: kafka_data, es_data)",
        ha="left",
        va="center",
        fontsize=9.5,
        fontweight="bold",
        color="#334155",
    )

    # Row 1: Raw Data & Preprocessing (Left)
    _draw_box(
        ax, 0.02, 0.62, 0.135, 0.15,
        "NYC Taxi Dataset",
        "yellow_tripdata_2025-01.parquet\n3,475,226 raw trips (20 cols)\ntaxi_zone_lookup.csv (265)\ntaxi_zones.zip (263 shapes)",
        facecolor="#fef3c7", edgecolor="#d97706", fontsize=9.0, sub_fontsize=6.7,
    )
    _draw_box(
        ax, 0.195, 0.62, 0.135, 0.15,
        "Phase 1 Preprocessing",
        "preprocessing/\nClean, validate & sort\n3,330,984 valid trips\nGeoJSON EPSG:4326",
        facecolor="#dbeafe", edgecolor="#2563eb", fontsize=8.8, sub_fontsize=6.8,
    )

    # Row 2: Python Producer
    _draw_box(
        ax, 0.195, 0.36, 0.135, 0.15,
        "Python Producer",
        "producer/producer.py\nAccelerated replay\nJSON + UUID event_id\nCheckpoint & retry",
        facecolor="#e0f2fe", edgecolor="#0284c7", fontsize=9.0, sub_fontsize=6.8,
    )

    # Docker: Apache Kafka (KRaft)
    _draw_box(
        ax, 0.38, 0.56, 0.15, 0.17,
        "Apache Kafka 3.9.0",
        "p13-kafka (KRaft mode)\nNo Zookeeper | Port 9092\nTopic: taxi-trips\n1 partition | Vol: kafka_data",
        facecolor="#ede9fe", edgecolor="#6d28d9", fontsize=9.2, sub_fontsize=7.0,
    )

    # Docker-connected Host Consumer
    _draw_box(
        ax, 0.38, 0.30, 0.15, 0.18,
        "Python Consumer",
        "consumer/consumer.py\n1. Event Validation\n2. Dedup Cache (event_id)\n3. 5-Min Tumbling Windows\n4. State Checkpoint",
        facecolor="#dcfce7", edgecolor="#15803d", fontsize=9.2, sub_fontsize=6.9,
    )

    # Docker: Elasticsearch 8.17.3
    _draw_box(
        ax, 0.59, 0.45, 0.17, 0.25,
        "Elasticsearch 8.17.3",
        "p13-elasticsearch (Port 9200)\nSingle-node | Vol: es_data\n\n• taxi-demand-windows\n  (geo_point, date, 109 demo docs)\n• taxi-zones\n  (geo_shape, 263 polygons)",
        facecolor="#fef9c3", edgecolor="#ca8a04", fontsize=9.5, sub_fontsize=6.9,
    )

    # Docker: Kibana 8.17.3
    _draw_box(
        ax, 0.805, 0.52, 0.155, 0.23,
        "Kibana 8.17.3",
        "p13-kibana (Port 5601)\nData Views: p13-taxi-*\n\n• NYC Live Ride-Demand\n  Heatmap (7 panels)\n• NYC Taxi Demand\n  Analytics (4 panels)",
        facecolor="#fce7f3", edgecolor="#be185d", fontsize=9.5, sub_fontsize=6.9,
    )

    # Phase 6 Enrichment Reference Box (outside docker, bottom left)
    _draw_box(
        ax, 0.02, 0.36, 0.135, 0.15,
        "Zone Geo Enrichment",
        "taxi_zones_enriched.geojson\n263 WGS 84 polygons\n263 centroids (264/265 null)\nBorough & service_zone",
        facecolor="#f0fdf4", edgecolor="#16a34a", fontsize=8.6, sub_fontsize=6.7,
    )

    # Bottom Cross-Cutting Layer: Phase 5 & Phase 6
    _draw_box(
        ax, 0.06, 0.065, 0.27, 0.125,
        "Phase 5: Benchmarks & Reliability",
        "benchmarks/phase5_suite.py\nIsolated topics (p13-p5-*) & indices\n10/10 reliability tests | 7/7 consistency\nreports/phase5/ (5 CSVs, 5 PNGs, MD)",
        facecolor="#fff7ed", edgecolor="#ea580c", fontsize=9.2, sub_fontsize=7.0,
    )
    _draw_box(
        ax, 0.37, 0.065, 0.27, 0.125,
        "Phase 6: Analytics & Reporting",
        "analytics/phase6_analytics.py\nTemporal, Zone, Borough, High-Demand\n& Pipeline Performance Evaluation\nreports/phase6/ (5 CSVs, JSON, 10 PNGs)",
        facecolor="#ecfeff", edgecolor="#0891b2", fontsize=9.2, sub_fontsize=7.0,
    )
    _draw_box(
        ax, 0.68, 0.065, 0.27, 0.125,
        "Testing & Verification",
        "tests/ (pytest)\n46 tests: unit, artifact & live E2E\nKafka + ES + Kibana + Phase 5 & 6\n46/46 passing (env flags enabled)",
        facecolor="#f1f5f9", edgecolor="#475569", fontsize=9.2, sub_fontsize=7.0,
    )

    # Arrows — Main Data Path
    _draw_arrow(ax, 0.155, 0.695, 0.195, 0.695, "read")
    _draw_arrow(ax, 0.262, 0.62, 0.262, 0.51, "cleaned\nparquet")
    _draw_arrow(ax, 0.155, 0.435, 0.195, 0.435, "zone\nmeta", color="#16a34a", ls="--")
    _draw_arrow(ax, 0.087, 0.62, 0.087, 0.51, "shapes", color="#16a34a")
    _draw_arrow(ax, 0.33, 0.455, 0.38, 0.615, "JSON\nacks=all", color="#6d28d9")
    _draw_arrow(ax, 0.455, 0.56, 0.455, 0.48, "poll()\nmanual commit", color="#15803d")
    _draw_arrow(ax, 0.53, 0.39, 0.59, 0.525, "bulk\nupsert", color="#ca8a04")
    _draw_arrow(ax, 0.76, 0.60, 0.805, 0.62, "query &\nrender", color="#be185d")

    # Zone Geo to ES arrow
    _draw_arrow(ax, 0.17, 0.39, 0.38, 0.34, "", color="#16a34a", ls=":")
    _draw_arrow(ax, 0.53, 0.46, 0.59, 0.49, "", color="#16a34a", ls=":")

    # Feedback / Eval arrows (dashed)
    _draw_arrow(ax, 0.26, 0.19, 0.38, 0.30, "isolated test", color="#ea580c", ls="--")
    _draw_arrow(ax, 0.53, 0.19, 0.64, 0.45, "ES read", color="#0891b2", ls="--")
    _draw_arrow(ax, 0.81, 0.19, 0.86, 0.52, "API check", color="#475569", ls="--")

    # Legend note
    ax.text(
        0.5,
        0.018,
        "Solid arrows = primary data & streaming path   |   Dashed arrows = enrichment, isolated benchmarking, analytics reads & automated verification",
        ha="center",
        va="center",
        fontsize=8.2,
        color="#64748b",
    )

    out_path = OUTPUT_DIR / "system_architecture.png"
    fig.tight_layout(pad=0.6)
    fig.savefig(out_path, dpi=150)
    plt.close(fig)
    return out_path


def build_data_flow_diagram() -> Path:
    fig, ax = plt.subplots(figsize=(15.5, 7.6))
    ax.set_xlim(0, 1)
    ax.set_ylim(0, 1)
    ax.axis("off")
    fig.patch.set_facecolor("white")

    ax.text(
        0.5,
        0.945,
        "P-13 Event-Processing & Data-Flow Workflow",
        ha="center",
        va="center",
        fontsize=16,
        fontweight="bold",
        color="#0f172a",
    )
    ax.text(
        0.5,
        0.903,
        "Chronological Event Serialization → Kafka Streaming → Validation → Deduplication → 5-Min Tumbling Windows → Idempotent ES Indexing",
        ha="center",
        va="center",
        fontsize=9.5,
        color="#475569",
    )

    # Top row (Stages 1 to 4)
    _draw_box(
        ax, 0.03, 0.56, 0.20, 0.22,
        "1. Cleaned Trip Record",
        "yellow_tripdata_2025-01_\ncleaned.parquet\nSorted by tpep_pickup_datetime\n7 core columns (3.33M rows)",
        facecolor="#fef3c7", edgecolor="#d97706", fontsize=9.5, sub_fontsize=7.3,
    )
    _draw_box(
        ax, 0.275, 0.56, 0.20, 0.22,
        "2. Event Serialization",
        "event_serializer.py\nJSON payload + UUID event_id\nISO-8601 pickup/dropoff ts\nNullable passenger_count safe\nKey: PULocationID",
        facecolor="#e0f2fe", edgecolor="#0284c7", fontsize=9.5, sub_fontsize=7.2,
    )
    _draw_box(
        ax, 0.52, 0.56, 0.20, 0.22,
        "3. Kafka Topic Ingestion",
        "Topic: taxi-trips (KRaft)\nAccelerated replay pacing:\ndelay = Δt / replay_speed\nDelivery callbacks & flush\nCheckpoint JSON persisted",
        facecolor="#ede9fe", edgecolor="#6d28d9", fontsize=9.5, sub_fontsize=7.2,
    )
    _draw_box(
        ax, 0.765, 0.56, 0.205, 0.22,
        "4. Event Validation",
        "event_validator.py\n• Parse JSON safely\n• Required fields check\n• Valid timestamps (pu <= do)\n• Valid zone IDs & fare >= 0",
        facecolor="#dcfce7", edgecolor="#15803d", fontsize=9.5, sub_fontsize=7.2,
    )

    # Bottom row (Stages 8 to 5, flowing right to left cleanly)
    _draw_box(
        ax, 0.765, 0.16, 0.205, 0.22,
        "5. Duplicate & Watermark",
        "window_aggregator.py\n• LRU event_id dedup cache\n• Watermark grace (60s)\n• Late-event policy:\n  drop | side_output | accept_update",
        facecolor="#dbeafe", edgecolor="#2563eb", fontsize=9.5, sub_fontsize=7.1,
    )
    _draw_box(
        ax, 0.52, 0.16, 0.20, 0.22,
        "6. 5-Min Tumbling Window",
        "Group by (window_start,\nPULocationID)\nCompute trip_count, passengers,\ndistance, fare, is_high_demand\n(threshold >= 5 demo / 10 default)",
        facecolor="#fef9c3", edgecolor="#ca8a04", fontsize=9.2, sub_fontsize=7.1,
    )
    _draw_box(
        ax, 0.275, 0.16, 0.20, 0.22,
        "7. Idempotent ES Indexing",
        "es_indexer.py\nDeterministic _id:\n{window_start}_{PULocationID}\nBulk upsert + retry backoff\nNull centroid omitted (264/265)",
        facecolor="#ffedd5", edgecolor="#ea580c", fontsize=9.3, sub_fontsize=7.1,
    )
    _draw_box(
        ax, 0.03, 0.16, 0.20, 0.22,
        "8. Commit, State & UI",
        "1. Persist ES + JSONL first\n2. Save consumer_state.json\n3. Manual Kafka offset commit\n4. Live Kibana Heatmaps &\n   Phase 6 Analytics Reports",
        facecolor="#fce7f3", edgecolor="#be185d", fontsize=9.3, sub_fontsize=7.1,
    )

    # Rejected events side box (positioned between columns 3 and 4, clear of Stage 4 -> 5 flow)
    _draw_box(
        ax, 0.535, 0.425, 0.17, 0.085,
        "Rejected Events Log",
        "Counted by reason | Never crashes",
        facecolor="#fee2e2", edgecolor="#dc2626", fontsize=8.3, sub_fontsize=6.8,
    )

    # Arrows
    _draw_arrow(ax, 0.23, 0.67, 0.275, 0.67, "read\nbatch")
    _draw_arrow(ax, 0.475, 0.67, 0.52, 0.67, "publish\nJSON")
    _draw_arrow(ax, 0.72, 0.67, 0.765, 0.67, "poll()")
    _draw_arrow(ax, 0.79, 0.56, 0.705, 0.47, "", color="#dc2626", ls="--")
    ax.text(0.752, 0.525, "invalid", fontsize=7.2, color="#b91c1c", ha="center", fontweight="bold")
    _draw_arrow(ax, 0.867, 0.56, 0.867, 0.38, "", color="#15803d")
    ax.text(0.882, 0.47, "valid\nevents", fontsize=7.2, color="#15803d", ha="left", va="center", fontweight="bold")
    _draw_arrow(ax, 0.765, 0.27, 0.72, 0.27, "unique &\nin-time")
    _draw_arrow(ax, 0.52, 0.27, 0.475, 0.27, "closed /\nflushed")
    _draw_arrow(ax, 0.275, 0.27, 0.23, 0.27, "after ES\nsuccess")
    ax.text(
        0.5,
        0.06,
        "Reliability Guarantee: Kafka offsets are manually committed ONLY after Elasticsearch persistence succeeds, preventing silent data loss on outages.",
        ha="center",
        va="center",
        fontsize=9.0,
        fontweight="bold",
        color="#1e3a8a",
        bbox={"boxstyle": "round,pad=0.35", "facecolor": "#eff6ff", "edgecolor": "#93c5fd"},
    )

    out_path = OUTPUT_DIR / "data_flow_diagram.png"
    fig.tight_layout(pad=0.6)
    fig.savefig(out_path, dpi=150)
    plt.close(fig)
    return out_path


def main() -> None:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    p1 = build_system_architecture()
    p2 = build_data_flow_diagram()
    print(f"Generated: {p1}")
    print(f"Generated: {p2}")


if __name__ == "__main__":
    main()
