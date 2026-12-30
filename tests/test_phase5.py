r"""Automated tests for Phase 5 Reliability, Consistency, and Performance Reporting.

Unit & artifact tests run by default:
    .\.venv\Scripts\python.exe -m pytest tests/test_phase5.py -v

Live consistency integration check (requires Kafka on 9092 and Elasticsearch on 9200):
    $env:RUN_PHASE5_INTEGRATION = "1"
    .\.venv\Scripts\python.exe -m pytest tests/test_phase5.py -v
"""

from __future__ import annotations

import csv
import os
from pathlib import Path

import pytest
from elasticsearch import Elasticsearch

from benchmarks.phase5_charts import generate_phase5_charts
from benchmarks.phase5_suite import (
    PHASE5_REPORTS_DIR,
    _write_phase5_markdown_report,
    run_data_consistency_check,
)
from elastic.es_config import ElasticConfig

PHASE5_LIVE_ENABLED = os.getenv("RUN_PHASE5_INTEGRATION") == "1"


def test_generate_phase5_charts_creates_five_pngs(tmp_path: Path) -> None:
    """Verify Matplotlib chart generator creates all 5 non-empty Phase 5 PNG charts."""
    prod_rows = [
        {"replay_speed": 100.0, "target_events": 200, "events_per_second": 70.0, "avg_publishing_latency_ms": 14.2},
        {"replay_speed": 1000.0, "target_events": 500, "events_per_second": 150.0, "avg_publishing_latency_ms": 6.6},
    ]
    cons_rows = [
        {"target_events": 500, "elasticsearch_enabled": "JSONL_ONLY", "events_per_second": 450.0, "avg_processing_latency_ms": 2.2},
        {"target_events": 1000, "elasticsearch_enabled": "ES+JSONL", "events_per_second": 380.0, "avg_processing_latency_ms": 2.6},
    ]
    e2e_rows = [
        {"target_events": 250, "replay_speed": 10000.0, "avg_e2e_latency_ms": 8.0, "throughput_events_per_s": 125.0},
    ]
    rel_rows = [
        {"scenario_id": "REL-01", "scenario_name": "Duplicate event injection", "status": "PASS", "duration_ms": 120.5},
        {"scenario_id": "REL-02", "scenario_name": "Invalid JSON messages", "status": "PASS", "duration_ms": 95.2},
    ]

    charts = generate_phase5_charts(prod_rows, cons_rows, e2e_rows, rel_rows, tmp_path)
    assert len(charts) == 5
    for chart in charts:
        assert chart.is_file()
        assert chart.stat().st_size > 0


def test_write_phase5_markdown_report(tmp_path: Path) -> None:
    """Verify PHASE5_REPORT.md writer outputs all required sections."""
    report_path = tmp_path / "PHASE5_REPORT.md"
    _write_phase5_markdown_report(
        report_path=report_path,
        producer_rows=[{"scenario_id": "prod_1", "events_per_second": 100.0}],
        consumer_rows=[{"scenario_id": "cons_1", "events_per_second": 200.0}],
        e2e_rows=[{"scenario_id": "e2e_1", "data_delivery_pct": 100.0}],
        reliability_rows=[{"scenario_id": "REL-01", "scenario_name": "Dup", "status": "PASS", "duration_ms": 50.0, "details": "ok"}],
        consistency_rows=[{"check_name": "Check 1", "expected_value": 10, "actual_value": 10, "discrepancy": 0, "status": "PASS"}],
        chart_paths=[tmp_path / "01_producer_throughput.png"],
    )
    text = report_path.read_text(encoding="utf-8")
    assert "Producer Performance Results" in text
    assert "Consumer Performance Results" in text
    assert "End-to-End Pipeline Performance Results" in text
    assert "Reliability & Fault-Tolerance Results" in text
    assert "Data Consistency Verification" in text


def test_phase5_reports_and_charts_exist_and_passed() -> None:
    """Verify generated Phase 5 CSVs, charts, and report exist and show all checks passed."""
    expected_csvs = [
        "producer_performance.csv",
        "consumer_performance.csv",
        "end_to_end_performance.csv",
        "reliability_test_results.csv",
        "data_consistency_report.csv",
    ]
    expected_charts = [
        "01_producer_throughput.png",
        "02_consumer_throughput.png",
        "03_processing_latency.png",
        "04_end_to_end_latency.png",
        "05_reliability_test_results.png",
    ]
    for name in expected_csvs + expected_charts + ["PHASE5_REPORT.md"]:
        p = PHASE5_REPORTS_DIR / name
        assert p.is_file(), f"Missing Phase 5 artifact: {p}"
        assert p.stat().st_size > 0, f"Empty Phase 5 artifact: {p}"

    with open(PHASE5_REPORTS_DIR / "reliability_test_results.csv", encoding="utf-8") as fh:
        rel_rows = list(csv.DictReader(fh))
    assert len(rel_rows) == 10
    assert all(r["status"] == "PASS" for r in rel_rows)

    with open(PHASE5_REPORTS_DIR / "data_consistency_report.csv", encoding="utf-8") as fh:
        consist_rows = list(csv.DictReader(fh))
    assert len(consist_rows) == 7
    assert all(r["status"] == "PASS" for r in consist_rows)


@pytest.mark.skipif(
    not PHASE5_LIVE_ENABLED,
    reason="Requires running Kafka (9092) and Elasticsearch (9200) with RUN_PHASE5_INTEGRATION=1.",
)
def test_live_phase5_data_consistency_and_demo_preservation() -> None:
    """Run live isolated consistency check and confirm Phase 4 demo indices remain intact."""
    checks = run_data_consistency_check(target_events=100)
    assert len(checks) == 7
    assert all(c["status"] == "PASS" for c in checks)

    es = Elasticsearch(**ElasticConfig().to_client_kwargs())
    try:
        assert es.count(index="taxi-demand-windows")["count"] == 109
        assert es.count(index="taxi-zones")["count"] == 263
    finally:
        es.close()
