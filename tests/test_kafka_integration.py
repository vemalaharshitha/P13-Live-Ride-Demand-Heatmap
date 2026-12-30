r"""Live Kafka integration test (requires running Docker Kafka broker on localhost:9092).

Run explicitly with:
    $env:RUN_KAFKA_INTEGRATION = "1"
    .\.venv\Scripts\python.exe -m pytest tests/test_kafka_integration.py -v
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import pandas as pd
import pytest
from kafka import KafkaConsumer, TopicPartition

from config.settings import CLEANED_TRIPS_PATH, ZONE_LOOKUP_PATH
from preprocessing.data_validator import load_valid_location_ids
from producer.producer import TaxiTripReplayProducer
from producer.replay_config import ReplayConfig

INTEGRATION_ENABLED = os.getenv("RUN_KAFKA_INTEGRATION") == "1"


@pytest.mark.skipif(
    not INTEGRATION_ENABLED,
    reason="Requires running Kafka broker on localhost:9092 (set RUN_KAFKA_INTEGRATION=1 to run).",
)
def test_live_producer_to_kafka_roundtrip(tmp_path: Path) -> None:
    """Verify live end-to-end replay into Kafka 'taxi-trips' including nullable passenger_count."""
    if not CLEANED_TRIPS_PATH.is_file():
        pytest.skip(f"Cleaned dataset not found: {CLEANED_TRIPS_PATH}")

    topic = "taxi-trips"
    bootstrap = "localhost:9092"
    partition = TopicPartition(topic, 0)

    # Record current topic end offset before producing
    probe_consumer = KafkaConsumer(
        bootstrap_servers=[bootstrap],
        enable_auto_commit=False,
        consumer_timeout_ms=3000,
    )
    try:
        start_offset = probe_consumer.end_offsets([partition])[partition]
    finally:
        probe_consumer.close()

    # Window around 00:04:30-00:05:00 includes records with missing passenger_count
    config = ReplayConfig(
        bootstrap_servers=bootstrap,
        topic=topic,
        input_parquet_path=CLEANED_TRIPS_PATH,
        zone_lookup_path=ZONE_LOOKUP_PATH,
        checkpoint_path=tmp_path / "integration_ckpt.json",
        start_timestamp="2025-01-01T00:04:30",
        end_timestamp="2025-01-01T00:05:00",
        max_records=25,
        replay_speed=10000.0,
    )
    metrics = TaxiTripReplayProducer(config=config).run()

    assert metrics.completion_status == "completed"
    assert metrics.records_attempted == 25
    assert metrics.records_sent == 25
    assert metrics.failed_deliveries == 0

    consumer = KafkaConsumer(
        bootstrap_servers=[bootstrap],
        enable_auto_commit=False,
        consumer_timeout_ms=4000,
    )
    try:
        consumer.assign([partition])
        consumer.seek(partition, start_offset)
        consumed = [msg for _, msg in zip(range(25), consumer)]
    finally:
        consumer.close()

    assert len(consumed) == 25

    valid_ids = load_valid_location_ids(ZONE_LOOKUP_PATH)
    required_fields = {
        "event_id",
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
        "PULocationID",
        "DOLocationID",
        "passenger_count",
        "trip_distance",
        "fare_amount",
    }

    payloads = [json.loads(msg.value.decode("utf-8")) for msg in consumed]
    timestamps = [pd.Timestamp(p["tpep_pickup_datetime"]) for p in payloads]
    event_ids = [p["event_id"] for p in payloads]

    assert all(required_fields.issubset(p.keys()) for p in payloads)
    assert len(set(event_ids)) == 25
    assert timestamps == sorted(timestamps)
    assert all(p["PULocationID"] in valid_ids and p["DOLocationID"] in valid_ids for p in payloads)
    assert any(p["passenger_count"] is None for p in payloads)
