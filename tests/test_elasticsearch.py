r"""Unit and opt-in live integration tests for Phase 4 Elasticsearch & Kibana.

Run unit tests (no live ES/Kibana needed):
    .\.venv\Scripts\python.exe -m pytest tests/test_elasticsearch.py -v

Run including live Elasticsearch & Kibana integration tests:
    $env:RUN_ELASTIC_INTEGRATION = "1"
    .\.venv\Scripts\python.exe -m pytest tests/test_elasticsearch.py -v
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
import requests
from elasticsearch import ConnectionError as ESConnectionError, Elasticsearch

from consumer.consumer import TaxiDemandKafkaConsumer
from consumer.consumer_config import ConsumerConfig
from elastic.es_config import ElasticConfig
from elastic.es_indexer import ElasticsearchIndexer
from elastic.es_mappings import get_demand_windows_index_body, get_taxi_zones_index_body
from elastic.kibana_setup import DASHBOARD_ID, DEMAND_DATA_VIEW_ID, build_kibana_objects

ELASTIC_INTEGRATION_ENABLED = os.getenv("RUN_ELASTIC_INTEGRATION") == "1"


class MockIndicesClient:
    def __init__(self, initially_exists: bool = False) -> None:
        self.created: list[tuple[str, dict[str, Any]]] = []
        self.existing: set[str] = {"taxi-demand-windows"} if initially_exists else set()

    def exists(self, *, index: str) -> bool:
        return index in self.existing

    def create(self, *, index: str, body: dict[str, Any]) -> dict[str, Any]:
        self.existing.add(index)
        self.created.append((index, body))
        return {"acknowledged": True, "index": index}


class MockESClient:
    def __init__(self, initially_exists: bool = False) -> None:
        self.indices = MockIndicesClient(initially_exists=initially_exists)


@dataclass
class MockRecord:
    topic: str
    partition: int
    offset: int
    value: bytes


class MockKafkaConsumerForES:
    def __init__(self, batches: list[dict[Any, list[MockRecord]]]) -> None:
        self._batches = list(batches)
        self.commit_calls = 0
        self.closed = False

    def subscribe(self, topics: list[str] | tuple[str, ...]) -> None:
        return None

    def poll(self, timeout_ms: int = 0, max_records: int | None = None) -> dict[Any, list[MockRecord]]:
        if not self._batches:
            return {}
        return self._batches.pop(0)

    def commit(self) -> None:
        self.commit_calls += 1

    def close(self, autocommit: bool = True) -> None:
        self.closed = True


def _sample_window_doc(
    window_start: str = "2025-01-01T00:00:00",
    pu_id: int = 161,
    trip_count: int = 12,
    centroid: dict[str, float] | None = None,
    is_late_update: bool = False,
) -> dict[str, Any]:
    return {
        "document_id": f"{window_start}_{pu_id}",
        "@timestamp": window_start,
        "window_start": window_start,
        "window_end": "2025-01-01T00:05:00",
        "window_size_minutes": 5,
        "PULocationID": pu_id,
        "pickup_zone": "Midtown Center" if pu_id == 161 else "Unknown",
        "pickup_borough": "Manhattan" if pu_id == 161 else "Unknown",
        "pickup_service_zone": "Yellow Zone",
        "trip_count": trip_count,
        "total_passengers": trip_count,
        "known_passenger_trips": trip_count,
        "null_passenger_trips": 0,
        "total_trip_distance": 24.0,
        "avg_trip_distance": 2.0,
        "total_fare_amount": 180.0,
        "avg_fare_amount": 15.0,
        "is_high_demand": trip_count >= 10,
        "high_demand_threshold": 10,
        "demand_level": "HIGH" if trip_count >= 10 else "NORMAL",
        "zone_centroid": centroid,
        "is_late_update": is_late_update,
        "updated_at": "2026-12-14T07:00:00",
    }


def test_es_mappings_include_geo_and_date_fields() -> None:
    """Verify demand window and taxi zone index mappings cover all required Phase 4 fields."""
    demand_body = get_demand_windows_index_body()
    props = demand_body["mappings"]["properties"]
    assert props["PULocationID"]["type"] == "integer"
    assert props["pickup_zone"]["type"] == "keyword"
    assert props["pickup_borough"]["type"] == "keyword"
    assert props["pickup_service_zone"]["type"] == "keyword"
    assert props["trip_count"]["type"] == "integer"
    assert props["@timestamp"]["type"] == "date"
    assert props["window_start"]["type"] == "date"
    assert props["window_end"]["type"] == "date"
    assert props["is_high_demand"]["type"] == "boolean"
    assert props["zone_centroid"]["type"] == "geo_point"

    zones_body = get_taxi_zones_index_body()
    z_props = zones_body["mappings"]["properties"]
    assert z_props["LocationID"]["type"] == "integer"
    assert z_props["geometry"]["type"] == "geo_shape"
    assert z_props["zone_centroid"]["type"] == "geo_point"


def test_es_indexer_deterministic_ids_null_centroid_and_late_updates() -> None:
    """Verify auto index creation, deterministic _id, null centroid removal, and late updates."""
    mock_es = MockESClient(initially_exists=False)
    captured_actions: list[dict[str, Any]] = []

    def fake_bulk(_client: Any, actions: list[dict[str, Any]], **_kwargs: Any) -> tuple[int, list[Any]]:
        captured_actions.extend(actions)
        return len(actions), []

    indexer = ElasticsearchIndexer(
        config=ElasticConfig(es_url="http://localhost:9200", max_retries=2),
        client=mock_es,
        bulk_fn=fake_bulk,
        sleep_fn=lambda _: None,
    )

    docs = [
        _sample_window_doc(pu_id=161, trip_count=12, centroid={"lat": 40.758, "lon": -73.9777}),
        _sample_window_doc(pu_id=264, trip_count=2, centroid=None, is_late_update=True),
    ]
    count = indexer.index_windows(docs)

    assert count == 2
    assert len(mock_es.indices.created) == 1
    assert mock_es.indices.created[0][0] == "taxi-demand-windows"
    assert captured_actions[0]["_id"] == "2025-01-01T00:00:00_161"
    assert captured_actions[0]["_source"]["zone_centroid"] == {"lat": 40.758, "lon": -73.9777}
    assert captured_actions[1]["_id"] == "2025-01-01T00:00:00_264"
    assert "zone_centroid" not in captured_actions[1]["_source"]
    assert indexer.stats.late_updates_indexed == 1


def test_es_indexer_retries_transient_connection_errors() -> None:
    """Verify exponential backoff retry behavior on transient ES connection errors."""
    mock_es = MockESClient(initially_exists=True)
    attempts = 0
    sleeps: list[float] = []

    def flaky_bulk(_client: Any, actions: list[dict[str, Any]], **_kwargs: Any) -> tuple[int, list[Any]]:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise ESConnectionError("Temporary connection refused")
        return len(actions), []

    indexer = ElasticsearchIndexer(
        config=ElasticConfig(max_retries=3, retry_backoff_seconds=0.5),
        client=mock_es,
        bulk_fn=flaky_bulk,
        sleep_fn=sleeps.append,
    )
    count = indexer.index_windows([_sample_window_doc()])

    assert count == 1
    assert attempts == 3
    assert indexer.stats.retries_used == 2
    assert sleeps == [0.5, 1.0]


def test_consumer_commits_only_after_es_indexing_and_recovers_open_state(tmp_path: Path) -> None:
    """Verify offsets are uncommitted on ES failure and open-window state survives restarts."""
    state_file = tmp_path / "consumer_state.json"
    out_file = tmp_path / "out.jsonl"

    def make_trip(eid: str, ts: str, pu: int = 161) -> bytes:
        return json.dumps(
            {
                "event_id": eid,
                "tpep_pickup_datetime": ts,
                "tpep_dropoff_datetime": "2025-01-01T00:20:00",
                "PULocationID": pu,
                "DOLocationID": 237,
                "passenger_count": 1,
                "trip_distance": 2.0,
                "fare_amount": 12.0,
            }
        ).encode("utf-8")

    # Part 1: Run 1 processes 2 events in open window [00:00, 00:05) then stops WITHOUT closing window
    # Wait: run() flushes on normal completion, so test export/restore + ES failure commit guard directly
    mock_es = MockESClient(initially_exists=True)

    def failing_bulk(_client: Any, actions: list[dict[str, Any]], **_kwargs: Any) -> tuple[int, list[Any]]:
        raise ESConnectionError("Elasticsearch unreachable")

    failing_indexer = ElasticsearchIndexer(
        config=ElasticConfig(max_retries=0),
        client=mock_es,
        bulk_fn=failing_bulk,
        sleep_fn=lambda _: None,
    )
    kafka_fail = MockKafkaConsumerForES(
        [
            {
                "tp0": [
                    MockRecord("taxi-trips", 0, 0, make_trip("e1", "2025-01-01T00:01:00")),
                    MockRecord("taxi-trips", 0, 1, make_trip("e2", "2025-01-01T00:07:00")),
                ]
            }
        ]
    )
    cfg_fail = ConsumerConfig(
        output_path=out_file,
        state_checkpoint_path=state_file,
        enable_elasticsearch=True,
        idle_timeout_seconds=0.05,
        poll_timeout_ms=10,
    )
    consumer_fail = TaxiDemandKafkaConsumer(
        config=cfg_fail,
        kafka_consumer=kafka_fail,
        es_indexer=failing_indexer,
    )
    with pytest.raises(RuntimeError, match="Elasticsearch bulk indexing failed"):
        consumer_fail.run()

    # Kafka offset must NOT have been committed when ES persistence failed
    assert kafka_fail.commit_calls == 0

    # Part 2: Verify state snapshot restores open window counts cleanly on restart
    indexed_docs: list[dict[str, Any]] = []

    def ok_bulk(_client: Any, actions: list[dict[str, Any]], **_kwargs: Any) -> tuple[int, list[Any]]:
        indexed_docs.extend(a["_source"] for a in actions)
        return len(actions), []

    ok_indexer = ElasticsearchIndexer(
        config=ElasticConfig(max_retries=0),
        client=MockESClient(initially_exists=True),
        bulk_fn=ok_bulk,
        sleep_fn=lambda _: None,
    )
    # Seed state with 2 open events in [00:00, 00:05) for zone 161
    seed_cfg = ConsumerConfig(
        output_path=None,
        state_checkpoint_path=state_file,
        high_demand_threshold=3,
    )
    seed_consumer = TaxiDemandKafkaConsumer(
        config=seed_cfg,
        kafka_consumer=MockKafkaConsumerForES([]),
    )
    for eid, ts in [("s1", "2025-01-01T00:01:00"), ("s2", "2025-01-01T00:02:00")]:
        res = seed_consumer.validator.validate_raw(make_trip(eid, ts, pu=161))
        assert res.event is not None
        seed_consumer.aggregator.process_event(res.event)
    seed_consumer._save_state_checkpoint()

    # Restart consumer with resume_state=True, process 1 more event in [00:00, 00:05) + closing event
    kafka_resume = MockKafkaConsumerForES(
        [
            {
                "tp0": [
                    MockRecord("taxi-trips", 0, 2, make_trip("s3", "2025-01-01T00:03:00", pu=161)),
                    MockRecord("taxi-trips", 0, 3, make_trip("s4", "2025-01-01T00:06:30", pu=237)),
                ]
            }
        ]
    )
    resume_cfg = ConsumerConfig(
        output_path=tmp_path / "resumed.jsonl",
        state_checkpoint_path=state_file,
        resume_state=True,
        enable_elasticsearch=True,
        high_demand_threshold=3,
        allowed_lateness_seconds=60,
        idle_timeout_seconds=0.05,
        poll_timeout_ms=10,
    )
    resumed_consumer = TaxiDemandKafkaConsumer(
        config=resume_cfg,
        kafka_consumer=kafka_resume,
        es_indexer=ok_indexer,
    )
    metrics = resumed_consumer.run()

    assert metrics.es_documents_indexed == 2
    assert kafka_resume.commit_calls >= 1
    z161_doc = next(d for d in indexed_docs if d["PULocationID"] == 161)
    assert z161_doc["trip_count"] == 3
    assert z161_doc["is_high_demand"] is True


def test_kibana_dashboard_definition_structure() -> None:
    """Verify Kibana dashboard title, map, visualizations, and data view references."""
    objects = build_kibana_objects()
    by_id = {obj["id"]: obj for obj in objects}

    assert DASHBOARD_ID in by_id
    dashboard = by_id[DASHBOARD_ID]
    assert dashboard["type"] == "dashboard"
    assert dashboard["attributes"]["title"] == "NYC Live Ride-Demand Heatmap"
    assert len(dashboard["references"]) == 7

    geo_map = by_id["p13-viz-geo-heatmap"]
    assert geo_map["type"] == "map"
    assert any(ref["id"] == DEMAND_DATA_VIEW_ID for ref in geo_map["references"])
    layers = json.loads(geo_map["attributes"]["layerListJSON"])
    assert [layer["type"] for layer in layers] == [
        "EMS_VECTOR_TILE",
        "GEOJSON_VECTOR",
        "HEATMAP",
        "GEOJSON_VECTOR",
    ]
    assert all("sourceDescriptor" in layer for layer in layers)

    kpi_vis = json.loads(by_id["p13-viz-kpi-metrics"]["attributes"]["visState"])
    assert kpi_vis["params"]["metric"]["colorsRange"]

    trend_vis = json.loads(by_id["p13-viz-demand-trend"]["attributes"]["visState"])
    assert trend_vis["params"]["valueAxes"][0]["scale"]["mode"] == "normal"


@pytest.mark.skipif(
    not ELASTIC_INTEGRATION_ENABLED,
    reason="Requires running Elasticsearch (9200) and Kibana (5601) with RUN_ELASTIC_INTEGRATION=1.",
)
def test_live_elasticsearch_and_kibana_integration() -> None:
    """Verify live Elasticsearch health, indexed documents, mappings, and Kibana dashboard."""
    cfg = ElasticConfig()
    es = Elasticsearch(**cfg.to_client_kwargs())
    try:
        health = es.cluster.health()
        assert health["status"] in {"green", "yellow"}
        assert es.indices.exists(index=cfg.demand_index_name)

        mapping = es.indices.get_mapping(index=cfg.demand_index_name)
        props = mapping[cfg.demand_index_name]["mappings"]["properties"]
        assert props["zone_centroid"]["type"] == "geo_point"
        assert props["@timestamp"]["type"] == "date"

        count_resp = es.count(index=cfg.demand_index_name)
        assert count_resp["count"] > 0
    finally:
        es.close()

    kibana_status = requests.get(f"{cfg.kibana_url}/api/status", timeout=10)
    assert kibana_status.status_code == 200
    status_data = kibana_status.json()
    assert status_data["status"]["overall"]["level"] == "available"

    dash_resp = requests.get(
        f"{cfg.kibana_url}/api/saved_objects/dashboard/{DASHBOARD_ID}",
        headers={"kbn-xsrf": "true"},
        timeout=10,
    )
    assert dash_resp.status_code == 200
    assert dash_resp.json()["attributes"]["title"] == "NYC Live Ride-Demand Heatmap"


@pytest.mark.skipif(
    not (ELASTIC_INTEGRATION_ENABLED and os.getenv("RUN_KAFKA_INTEGRATION") == "1"),
    reason="Requires running Kafka (9092) and Elasticsearch (9200) with RUN_KAFKA_INTEGRATION=1 and RUN_ELASTIC_INTEGRATION=1.",
)
def test_live_kafka_consumer_to_elasticsearch_pipeline(tmp_path: Path) -> None:
    """Verify Kafka -> Phase 3 Consumer -> 5-min Aggregation -> Elasticsearch live pipeline."""
    test_index = "taxi-demand-windows-it"
    es = Elasticsearch(**ElasticConfig().to_client_kwargs())
    try:
        if es.indices.exists(index=test_index):
            es.indices.delete(index=test_index)

        cfg = ConsumerConfig(
            group_id="p13-it-kafka-to-es",
            auto_offset_reset="earliest",
            max_messages=50,
            idle_timeout_seconds=2.0,
            high_demand_threshold=3,
            enable_elasticsearch=True,
            elasticsearch_index=test_index,
            output_path=tmp_path / "it_windows.jsonl",
            state_checkpoint_path=tmp_path / "it_state.json",
        )
        metrics = TaxiDemandKafkaConsumer(config=cfg).run()

        assert metrics.completion_status == "completed"
        assert metrics.messages_consumed == 50
        assert metrics.valid_events == 50
        assert metrics.es_documents_indexed > 0
        assert metrics.es_documents_indexed == metrics.windows_emitted

        es.indices.refresh(index=test_index)
        count_resp = es.count(index=test_index)
        assert count_resp["count"] == metrics.es_documents_indexed
    finally:
        if es.indices.exists(index=test_index):
            es.indices.delete(index=test_index)
        es.close()
