"""Unit, output-artifact, Kibana, and live-ES consistency tests for Phase 6."""

from __future__ import annotations

import json
import os
from pathlib import Path

import pandas as pd
import pytest

from analytics.phase6_analytics import (
    PHASE5_REPORTS_DIR,
    PHASE6_REPORTS_DIR,
    analyze_borough_demand,
    analyze_high_demand,
    analyze_temporal_demand,
    analyze_zone_demand,
    evaluate_pipeline_performance,
    fetch_es_documents,
    normalize_demand_dataframe,
)
from elastic.es_config import ElasticConfig
from elastic.kibana_setup import (
    ANALYTICS_DASHBOARD_ID,
    DASHBOARD_ID,
    build_analytics_dashboard_objects,
    build_kibana_objects,
)


def _sample_demand_docs() -> list[dict]:
    return [
        {
            "document_id": "2025-01-01T00:05:00_114",
            "window_start": "2025-01-01T00:05:00",
            "window_end": "2025-01-01T00:10:00",
            "window_size_minutes": 5,
            "PULocationID": 114,
            "pickup_zone": "Greenwich Village South",
            "pickup_borough": "Manhattan",
            "pickup_service_zone": "Yellow Zone",
            "trip_count": 20,
            "total_passengers": 25,
            "known_passenger_trips": 19,
            "null_passenger_trips": 1,
            "total_trip_distance": 45.0,
            "avg_trip_distance": 2.25,
            "total_fare_amount": 300.0,
            "avg_fare_amount": 15.0,
            "is_high_demand": True,
            "high_demand_threshold": 5,
            "demand_level": "HIGH",
            "zone_centroid": {"lat": 40.728, "lon": -73.997},
        },
        {
            "document_id": "2025-01-01T00:05:00_132",
            "window_start": "2025-01-01T00:05:00",
            "window_end": "2025-01-01T00:10:00",
            "window_size_minutes": 5,
            "PULocationID": 132,
            "pickup_zone": "JFK Airport",
            "pickup_borough": "Queens",
            "pickup_service_zone": "Airports",
            "trip_count": 10,
            "total_passengers": 12,
            "known_passenger_trips": 10,
            "null_passenger_trips": 0,
            "total_trip_distance": 150.0,
            "avg_trip_distance": 15.0,
            "total_fare_amount": 600.0,
            "avg_fare_amount": 60.0,
            "is_high_demand": True,
            "high_demand_threshold": 5,
            "demand_level": "HIGH",
            "zone_centroid": {"lat": 40.646, "lon": -73.786},
        },
        {
            "document_id": "2025-01-01T00:10:00_114",
            "window_start": "2025-01-01T00:10:00",
            "window_end": "2025-01-01T00:15:00",
            "window_size_minutes": 5,
            "PULocationID": 114,
            "pickup_zone": "Greenwich Village South",
            "pickup_borough": "Manhattan",
            "pickup_service_zone": "Yellow Zone",
            "trip_count": 6,
            "total_passengers": 8,
            "known_passenger_trips": 6,
            "null_passenger_trips": 0,
            "total_trip_distance": 12.0,
            "avg_trip_distance": 2.0,
            "total_fare_amount": 90.0,
            "avg_fare_amount": 15.0,
            "is_high_demand": True,
            "high_demand_threshold": 5,
            "demand_level": "HIGH",
            "zone_centroid": {"lat": 40.728, "lon": -73.997},
        },
        {
            "document_id": "2025-01-01T00:10:00_265",
            "window_start": "2025-01-01T00:10:00",
            "window_end": "2025-01-01T00:15:00",
            "window_size_minutes": 5,
            "PULocationID": 265,
            "pickup_zone": "Outside of NYC",
            "pickup_borough": None,  # missing value should map to 'Unknown'
            "pickup_service_zone": "N/A",
            "trip_count": 4,
            "total_passengers": 0,
            "known_passenger_trips": 0,
            "null_passenger_trips": 4,
            "total_trip_distance": 8.0,
            "avg_trip_distance": 2.0,
            "total_fare_amount": 100.0,
            "avg_fare_amount": 25.0,
            "is_high_demand": False,
            "high_demand_threshold": 5,
            "demand_level": "NORMAL",
            "zone_centroid": None,
        },
    ]


def _sample_lookup() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {"LocationID": 114, "Borough": "Manhattan", "Zone": "Greenwich Village South", "service_zone": "Yellow Zone"},
            {"LocationID": 132, "Borough": "Queens", "Zone": "JFK Airport", "service_zone": "Airports"},
            {"LocationID": 17, "Borough": "Brooklyn", "Zone": "Bedford", "service_zone": "Boro Zone"},
            {"LocationID": 3, "Borough": "Bronx", "Zone": "Allerton/Pelham Gardens", "service_zone": "Boro Zone"},
            {"LocationID": 5, "Borough": "Staten Island", "Zone": "Arden Heights", "service_zone": "Boro Zone"},
            {"LocationID": 265, "Borough": "N/A", "Zone": "Outside of NYC", "service_zone": "N/A"},
        ]
    )


def test_temporal_analysis_calculations() -> None:
    df = normalize_demand_dataframe(_sample_demand_docs())
    t_df, t_sum = analyze_temporal_demand(
        df,
        baseline_stats={"mean_pickups_per_5min_window": 372.55, "max_pickups_per_5min_window": 1103},
    )
    assert t_sum["window_count"] == 2
    assert t_sum["total_pickups"] == 40
    assert t_sum["avg_pickups_per_window"] == 20.0
    assert t_sum["max_demand_window"]["window_start"] == "2025-01-01T00:05:00"
    assert t_sum["max_demand_window"]["total_pickups"] == 30
    assert t_sum["min_demand_window"]["window_start"] == "2025-01-01T00:10:00"
    assert t_sum["min_demand_window"]["total_pickups"] == 10
    assert t_df["pct_of_stream_demand"].sum() == pytest.approx(100.0, abs=0.05)


def test_zone_and_borough_demand_and_missing_values() -> None:
    df = normalize_demand_dataframe(_sample_demand_docs())
    lookup = _sample_lookup()

    z_df, z_sum = analyze_zone_demand(df, lookup)
    assert z_sum["active_zones"] == 3
    assert z_sum["inactive_zones"] == 3
    assert z_sum["total_pickups"] == 40
    assert z_df["pct_of_total_demand"].sum() == pytest.approx(100.0, abs=0.05)
    assert z_sum["zones_without_centroid"] == [265]
    assert z_df.iloc[0]["PULocationID"] == 114
    assert z_df.iloc[0]["total_pickups"] == 26
    assert z_df.iloc[0]["pct_of_total_demand"] == 65.0

    b_df, b_sum = analyze_borough_demand(df, lookup)
    assert set(["Manhattan", "Queens", "Brooklyn", "Bronx", "Staten Island", "N/A", "Unknown"]).issubset(
        set(b_df["borough"])
    )
    assert b_sum["highest_demand_borough"] == "Manhattan"
    assert b_sum["highest_demand_borough_pickups"] == 26
    assert b_sum["na_or_unknown_pickups"] == 4
    assert b_df["pct_of_total_demand"].sum() == pytest.approx(100.0, abs=0.05)
    bronx_row = b_df[b_df["borough"] == "Bronx"].iloc[0]
    assert bronx_row["total_pickups"] == 0
    assert bronx_row["avg_pickups_per_active_zone"] == 0.0


def test_high_demand_threshold_preservation_and_frequency() -> None:
    df = normalize_demand_dataframe(_sample_demand_docs())
    hd_df, hd_sum = analyze_high_demand(df)
    assert hd_sum["configured_threshold"] == 5
    assert hd_sum["high_demand_window_count"] == 3
    assert hd_sum["unique_high_demand_zones"] == 2
    assert hd_sum["highest_observed_trip_count"] == 20
    assert hd_df.iloc[0]["PULocationID"] == 114
    assert hd_df.iloc[0]["high_demand_windows"] == 2


def test_phase6_outputs_exist_and_match_phase5_and_es_totals() -> None:
    expected_files = [
        "temporal_demand_analysis.csv",
        "zone_demand_analysis.csv",
        "borough_demand_analysis.csv",
        "high_demand_analysis.csv",
        "pipeline_performance_evaluation.csv",
        "phase6_summary.json",
        "PHASE6_REPORT.md",
        "01_five_minute_taxi_demand_trend.png",
        "02_top_10_busiest_pickup_zones.png",
        "03_bottom_10_active_pickup_zones.png",
        "04_borough_wise_pickup_demand.png",
        "05_pickup_demand_distribution.png",
        "06_high_demand_zone_frequency.png",
        "07_producer_vs_consumer_throughput.png",
        "08_end_to_end_latency_analysis.png",
        "09_demand_contribution_by_borough.png",
        "10_peak_demand_window_analysis.png",
    ]
    for name in expected_files:
        path = PHASE6_REPORTS_DIR / name
        assert path.is_file() and path.stat().st_size > 0, f"Missing/empty Phase 6 output: {path}"

    summary = json.loads((PHASE6_REPORTS_DIR / "phase6_summary.json").read_text(encoding="utf-8"))
    temporal_df = pd.read_csv(PHASE6_REPORTS_DIR / "temporal_demand_analysis.csv")
    zone_df = pd.read_csv(PHASE6_REPORTS_DIR / "zone_demand_analysis.csv")
    borough_df = pd.read_csv(PHASE6_REPORTS_DIR / "borough_demand_analysis.csv")
    high_demand_df = pd.read_csv(PHASE6_REPORTS_DIR / "high_demand_analysis.csv")
    _, p5_eval_sum = evaluate_pipeline_performance(PHASE5_REPORTS_DIR)

    # Cross-check totals across all generated analytical tables
    total_trips = summary["sources"]["total_indexed_trips"]
    assert total_trips == int(temporal_df["total_pickups"].sum())
    assert total_trips == int(zone_df["total_pickups"].sum())
    assert total_trips == int(borough_df["total_pickups"].sum())
    assert temporal_df["pct_of_stream_demand"].sum() == pytest.approx(100.0, abs=0.1)
    assert zone_df["pct_of_total_demand"].sum() == pytest.approx(100.0, abs=0.25)
    assert borough_df["pct_of_total_demand"].sum() == pytest.approx(100.0, abs=0.1)
    assert int(high_demand_df["high_demand_windows"].sum()) == summary["high_demand_analysis"]["high_demand_window_count"]
    assert summary["pipeline_evaluation"]["reliability"]["success_pct"] == p5_eval_sum["reliability"]["success_pct"]
    assert summary["pipeline_evaluation"]["data_consistency"]["success_pct"] == p5_eval_sum["data_consistency"]["success_pct"]


def test_kibana_companion_analytics_dashboard_preserves_original() -> None:
    orig_objs = build_kibana_objects()
    orig_dash = next(o for o in orig_objs if o["type"] == "dashboard")
    assert orig_dash["id"] == DASHBOARD_ID
    assert len(json.loads(orig_dash["attributes"]["panelsJSON"])) == 7

    ana_objs = build_analytics_dashboard_objects()
    ana_dash = next(o for o in ana_objs if o["type"] == "dashboard")
    assert ana_dash["id"] == ANALYTICS_DASHBOARD_ID
    assert ana_dash["attributes"]["title"] == "NYC Taxi Demand Analytics"
    assert len(json.loads(ana_dash["attributes"]["panelsJSON"])) == 4


@pytest.mark.skipif(
    os.getenv("RUN_ELASTIC_INTEGRATION") != "1" and os.getenv("RUN_PHASE6_INTEGRATION") != "1",
    reason="Set RUN_ELASTIC_INTEGRATION=1 or RUN_PHASE6_INTEGRATION=1 to verify against live Elasticsearch",
)
def test_live_phase6_matches_elasticsearch_indices() -> None:
    cfg = ElasticConfig()
    demand_docs = fetch_es_documents(cfg.es_url, cfg.demand_index_name)
    zone_docs = fetch_es_documents(cfg.es_url, cfg.zones_index_name)
    summary = json.loads((PHASE6_REPORTS_DIR / "phase6_summary.json").read_text(encoding="utf-8"))

    assert len(demand_docs) == summary["sources"]["demand_doc_count"] == 109
    assert len(zone_docs) == summary["sources"]["zones_doc_count"] == 263
    assert sum(d["trip_count"] for d in demand_docs) == summary["sources"]["total_indexed_trips"] == 600
