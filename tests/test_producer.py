"""Unit tests for Phase 2 Apache Kafka Producer (using mock Kafka clients)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Callable

import numpy as np
import pandas as pd
import pytest
from kafka.errors import KafkaError

from config.settings import CLEANED_TRIPS_PATH
from producer.event_serializer import build_trip_event_dict, serialize_trip_event
from producer.producer import TaxiTripReplayProducer, calculate_simulated_delay
from producer.replay_config import ReplayConfig


class MockFuture:
    """In-memory future matching kafka-python-ng's FutureRecordMetadata interface."""

    def __init__(self, metadata: dict[str, Any] | None = None, error: Exception | None = None) -> None:
        self._metadata = metadata
        self._error = error

    def add_callback(self, fn: Callable[[Any], Any], *args: Any, **kwargs: Any) -> "MockFuture":
        if self._error is None:
            fn(self._metadata, *args, **kwargs)
        return self

    def add_errback(self, fn: Callable[[Any], Any], *args: Any, **kwargs: Any) -> "MockFuture":
        if self._error is not None:
            fn(self._error, *args, **kwargs)
        return self


class MockKafkaProducer:
    """In-memory mock replacement for kafka.KafkaProducer."""

    def __init__(
        self,
        fail_indices: set[int] | None = None,
        buffer_error_once_at: int | None = None,
        raise_kafka_error_at: int | None = None,
    ) -> None:
        self.fail_indices = fail_indices or set()
        self.buffer_error_once_at = buffer_error_once_at
        self.raise_kafka_error_at = raise_kafka_error_at
        self._buffer_errored = False
        self.produced_records: list[tuple[str, bytes | None, bytes | None]] = []
        self.flush_calls = 0
        self.close_calls = 0
        self._attempt_counter = 0

    def send(
        self,
        topic: str,
        value: bytes | None = None,
        key: bytes | None = None,
    ) -> MockFuture:
        idx = self._attempt_counter
        if self.buffer_error_once_at == idx and not self._buffer_errored:
            self._buffer_errored = True
            raise BufferError("Local: Queue full")
        if self.raise_kafka_error_at == idx:
            self._attempt_counter += 1
            raise KafkaError("Simulated broker send error")

        self._attempt_counter += 1
        self.produced_records.append((topic, key, value))
        if idx in self.fail_indices:
            return MockFuture(error=KafkaError("Simulated delivery timeout"))
        return MockFuture(metadata={"topic": topic, "offset": idx})

    def flush(self, timeout: float | None = None) -> None:
        self.flush_calls += 1

    def close(self, timeout: float | None = None) -> None:
        self.close_calls += 1


def _write_sample_parquet(path: Path, rows: list[dict[str, Any]]) -> None:
    if not rows:
        df = pd.DataFrame(
            {
                "tpep_pickup_datetime": pd.Series(dtype="datetime64[us]"),
                "tpep_dropoff_datetime": pd.Series(dtype="datetime64[us]"),
                "PULocationID": pd.Series(dtype="int32"),
                "DOLocationID": pd.Series(dtype="int32"),
                "passenger_count": pd.Series(dtype="Int64"),
                "trip_distance": pd.Series(dtype="float64"),
                "fare_amount": pd.Series(dtype="float64"),
            }
        )
    else:
        df = pd.DataFrame(rows)
        df["tpep_pickup_datetime"] = pd.to_datetime(df["tpep_pickup_datetime"])
        df["tpep_dropoff_datetime"] = pd.to_datetime(df["tpep_dropoff_datetime"])
        df["PULocationID"] = df["PULocationID"].astype("int32")
        df["DOLocationID"] = df["DOLocationID"].astype("int32")
        df["passenger_count"] = df["passenger_count"].astype("Int64")
        df["trip_distance"] = df["trip_distance"].astype("float64")
        df["fare_amount"] = df["fare_amount"].astype("float64")
    df.to_parquet(path, index=False)


def test_json_and_timestamp_serialization() -> None:
    """Verify required fields, unique event_id, and accurate ISO-8601 timestamps."""
    row = {
        "tpep_pickup_datetime": pd.Timestamp("2025-01-01 00:18:38.123456"),
        "tpep_dropoff_datetime": pd.Timestamp("2025-01-01 00:26:59"),
        "PULocationID": 229,
        "DOLocationID": 237,
        "passenger_count": 2,
        "trip_distance": 1.6,
        "fare_amount": 10.0,
    }

    key_bytes, val_bytes, event_dict = serialize_trip_event(row, record_index=0)
    decoded = json.loads(val_bytes.decode("utf-8"))

    assert key_bytes == b"229"
    assert decoded == event_dict
    assert decoded["tpep_pickup_datetime"] == "2025-01-01T00:18:38.123456"
    assert decoded["tpep_dropoff_datetime"] == "2025-01-01T00:26:59"
    assert decoded["PULocationID"] == 229
    assert decoded["DOLocationID"] == 237
    assert decoded["passenger_count"] == 2
    assert decoded["trip_distance"] == 1.6
    assert decoded["fare_amount"] == 10.0
    assert isinstance(decoded["event_id"], str) and len(decoded["event_id"]) == 36

    _, _, event_dict_2 = serialize_trip_event(row, record_index=1)
    assert event_dict["event_id"] != event_dict_2["event_id"]


@pytest.mark.parametrize("missing_pax", [None, np.nan, pd.NA])
def test_missing_passenger_count_serializes_cleanly(missing_pax: Any) -> None:
    """Verify None, np.nan, and pd.NA passenger_count serialize to JSON null without crashing."""
    row = {
        "tpep_pickup_datetime": pd.Timestamp("2025-01-01 00:05:00"),
        "tpep_dropoff_datetime": pd.Timestamp("2025-01-01 00:12:00"),
        "PULocationID": 161,
        "DOLocationID": 237,
        "passenger_count": missing_pax,
        "trip_distance": 1.2,
        "fare_amount": 8.5,
    }
    payload = build_trip_event_dict(row, record_index=5)
    assert payload["passenger_count"] is None

    _, val_bytes, _ = serialize_trip_event(row, record_index=5)
    decoded = json.loads(val_bytes.decode("utf-8"))
    assert decoded["passenger_count"] is None


def test_replay_speed_delay_calculations() -> None:
    """Verify simulated_delay = actual_time_difference / replay_speed formula."""
    t0 = pd.Timestamp("2025-01-01 00:00:00")
    t1 = pd.Timestamp("2025-01-01 00:01:00")  # +60s
    t2 = pd.Timestamp("2025-01-01 00:01:30")  # +30s

    assert calculate_simulated_delay(None, t0, 60.0) == 0.0
    assert calculate_simulated_delay(t0, t1, 60.0) == pytest.approx(1.0)
    assert calculate_simulated_delay(t0, t1, 120.0) == pytest.approx(0.5)
    assert calculate_simulated_delay(t1, t2, 30.0) == pytest.approx(1.0)
    assert calculate_simulated_delay(t1, t1, 60.0) == 0.0

    with pytest.raises(ValueError, match="replay_speed must be positive"):
        calculate_simulated_delay(t0, t1, 0.0)
    with pytest.raises(ValueError, match="replay_speed must be positive"):
        ReplayConfig(replay_speed=-10.0)


def test_chronological_ordering_and_sleep_delays(tmp_path: Path) -> None:
    """Verify unsorted input is sorted chronologically and exact replay delays are applied."""
    parquet_path = tmp_path / "unsorted.parquet"
    _write_sample_parquet(
        parquet_path,
        [
            {
                "tpep_pickup_datetime": "2025-01-01 00:02:00",
                "tpep_dropoff_datetime": "2025-01-01 00:10:00",
                "PULocationID": 162,
                "DOLocationID": 237,
                "passenger_count": 1,
                "trip_distance": 2.0,
                "fare_amount": 12.0,
            },
            {
                "tpep_pickup_datetime": "2025-01-01 00:00:00",
                "tpep_dropoff_datetime": "2025-01-01 00:05:00",
                "PULocationID": 161,
                "DOLocationID": 162,
                "passenger_count": pd.NA,
                "trip_distance": 0.9,
                "fare_amount": 7.0,
            },
            {
                "tpep_pickup_datetime": "2025-01-01 00:01:00",
                "tpep_dropoff_datetime": "2025-01-01 00:08:00",
                "PULocationID": 237,
                "DOLocationID": 141,
                "passenger_count": 2,
                "trip_distance": 1.5,
                "fare_amount": 9.5,
            },
        ],
    )

    recorded_delays: list[float] = []
    mock_client = MockKafkaProducer()
    config = ReplayConfig(
        input_parquet_path=parquet_path,
        checkpoint_path=tmp_path / "ckpt.json",
        replay_speed=60.0,
    )
    producer = TaxiTripReplayProducer(
        config=config,
        kafka_producer=mock_client,
        sleep_fn=recorded_delays.append,
    )
    metrics = producer.run()

    assert metrics.total_records_available == 3
    assert metrics.records_sent == 3
    assert metrics.failed_deliveries == 0
    assert metrics.completion_status == "completed"

    sent_timestamps = [
        json.loads(val.decode("utf-8"))["tpep_pickup_datetime"]
        for _, _, val in mock_client.produced_records
    ]
    assert sent_timestamps == [
        "2025-01-01T00:00:00",
        "2025-01-01T00:01:00",
        "2025-01-01T00:02:00",
    ]
    assert recorded_delays == [pytest.approx(1.0), pytest.approx(1.0)]


def test_kafka_delivery_failures_and_backpressure_handling(tmp_path: Path) -> None:
    """Verify errback delivery failures, BufferError retries, and KafkaError tracking."""
    parquet_path = tmp_path / "trips.parquet"
    _write_sample_parquet(
        parquet_path,
        [
            {
                "tpep_pickup_datetime": f"2025-01-01 00:0{i}:00",
                "tpep_dropoff_datetime": f"2025-01-01 00:1{i}:00",
                "PULocationID": 161,
                "DOLocationID": 237,
                "passenger_count": 1,
                "trip_distance": 1.0,
                "fare_amount": 8.0,
            }
            for i in range(4)
        ],
    )

    # Row 0: BufferError once then succeeds; Row 1: async errback failure;
    # Row 2: KafkaError during send; Row 3: succeeds
    mock_client = MockKafkaProducer(
        fail_indices={1},
        buffer_error_once_at=0,
        raise_kafka_error_at=2,
    )
    config = ReplayConfig(
        input_parquet_path=parquet_path,
        checkpoint_path=tmp_path / "ckpt.json",
        replay_speed=10000.0,
    )
    producer = TaxiTripReplayProducer(
        config=config,
        kafka_producer=mock_client,
        sleep_fn=lambda _: None,
    )
    metrics = producer.run()

    assert metrics.records_attempted == 4
    assert metrics.records_sent == 2
    assert metrics.failed_deliveries == 2
    assert len(metrics.delivery_errors) == 2
    assert mock_client.flush_calls >= 2


def test_empty_input_dataset_and_empty_filter_range(tmp_path: Path) -> None:
    """Verify empty Parquet datasets and non-matching time windows complete cleanly."""
    empty_path = tmp_path / "empty.parquet"
    _write_sample_parquet(empty_path, [])

    mock_client = MockKafkaProducer()
    config = ReplayConfig(
        input_parquet_path=empty_path,
        checkpoint_path=tmp_path / "ckpt.json",
        replay_speed=60.0,
    )
    metrics = TaxiTripReplayProducer(config=config, kafka_producer=mock_client).run()
    assert metrics.total_records_available == 0
    assert metrics.records_sent == 0
    assert metrics.completion_status == "completed_empty"

    non_empty_path = tmp_path / "one.parquet"
    _write_sample_parquet(
        non_empty_path,
        [
            {
                "tpep_pickup_datetime": "2025-01-01 00:00:00",
                "tpep_dropoff_datetime": "2025-01-01 00:05:00",
                "PULocationID": 161,
                "DOLocationID": 237,
                "passenger_count": 1,
                "trip_distance": 1.0,
                "fare_amount": 8.0,
            }
        ],
    )
    filtered_config = ReplayConfig(
        input_parquet_path=non_empty_path,
        checkpoint_path=tmp_path / "ckpt2.json",
        start_timestamp="2025-02-01 00:00:00",
    )
    metrics2 = TaxiTripReplayProducer(config=filtered_config, kafka_producer=mock_client).run()
    assert metrics2.total_records_available == 0
    assert metrics2.records_sent == 0
    assert metrics2.completion_status == "completed_empty"


def test_timestamp_filters_max_records_and_restartable_resume(tmp_path: Path) -> None:
    """Verify time window filters, max_records cap, and checkpoint resume without duplicates."""
    parquet_path = tmp_path / "series.parquet"
    _write_sample_parquet(
        parquet_path,
        [
            {
                "tpep_pickup_datetime": f"2025-01-01 00:0{i}:00",
                "tpep_dropoff_datetime": f"2025-01-01 00:1{i}:00",
                "PULocationID": 100 + i,
                "DOLocationID": 200 + i,
                "passenger_count": 1,
                "trip_distance": float(i + 1),
                "fare_amount": 10.0 + i,
            }
            for i in range(6)
        ],
    )
    ckpt = tmp_path / "resume_ckpt.json"

    mock1 = MockKafkaProducer()
    cfg1 = ReplayConfig(
        input_parquet_path=parquet_path,
        checkpoint_path=ckpt,
        start_timestamp="2025-01-01 00:01:00",
        end_timestamp="2025-01-01 00:04:00",
        max_records=2,
        replay_speed=1000.0,
    )
    m1 = TaxiTripReplayProducer(cfg1, kafka_producer=mock1, sleep_fn=lambda _: None).run()
    assert m1.total_records_available == 4
    assert m1.records_sent == 2
    ts1 = [json.loads(v.decode("utf-8"))["tpep_pickup_datetime"] for _, _, v in mock1.produced_records]
    assert ts1 == ["2025-01-01T00:01:00", "2025-01-01T00:02:00"]

    mock2 = MockKafkaProducer()
    cfg2 = ReplayConfig(
        input_parquet_path=parquet_path,
        checkpoint_path=ckpt,
        start_timestamp="2025-01-01 00:01:00",
        end_timestamp="2025-01-01 00:04:00",
        resume_from_checkpoint=True,
        replay_speed=1000.0,
    )
    m2 = TaxiTripReplayProducer(cfg2, kafka_producer=mock2, sleep_fn=lambda _: None).run()
    assert m2.records_sent == 2
    ts2 = [json.loads(v.decode("utf-8"))["tpep_pickup_datetime"] for _, _, v in mock2.produced_records]
    assert ts2 == ["2025-01-01T00:03:00", "2025-01-01T00:04:00"]


def test_graceful_shutdown_stops_cleanly(tmp_path: Path) -> None:
    """Verify request_stop() stops the replay loop cleanly and flushes messages."""
    parquet_path = tmp_path / "stop.parquet"
    _write_sample_parquet(
        parquet_path,
        [
            {
                "tpep_pickup_datetime": f"2025-01-01 00:0{i}:00",
                "tpep_dropoff_datetime": f"2025-01-01 00:1{i}:00",
                "PULocationID": 161,
                "DOLocationID": 237,
                "passenger_count": 1,
                "trip_distance": 1.0,
                "fare_amount": 8.0,
            }
            for i in range(5)
        ],
    )

    mock_client = MockKafkaProducer()
    config = ReplayConfig(
        input_parquet_path=parquet_path,
        checkpoint_path=tmp_path / "ckpt.json",
        replay_speed=100.0,
    )
    producer = TaxiTripReplayProducer(config=config, kafka_producer=mock_client)

    def stop_on_first_sleep(_seconds: float) -> None:
        producer.request_stop()

    producer._sleep_fn = stop_on_first_sleep
    metrics = producer.run()

    assert metrics.completion_status == "interrupted"
    assert metrics.records_sent == 1
    assert mock_client.flush_calls >= 1


def test_sample_replay_from_phase1_cleaned_parquet(tmp_path: Path) -> None:
    """Verify end-to-end sample replay of 25 records from the actual Phase 1 cleaned Parquet."""
    if not CLEANED_TRIPS_PATH.is_file():
        pytest.skip("Phase 1 cleaned Parquet file not present")

    mock_client = MockKafkaProducer()
    config = ReplayConfig(
        input_parquet_path=CLEANED_TRIPS_PATH,
        checkpoint_path=tmp_path / "sample_ckpt.json",
        replay_speed=100000.0,
        max_records=25,
    )
    metrics = TaxiTripReplayProducer(
        config=config,
        kafka_producer=mock_client,
        sleep_fn=lambda _: None,
    ).run()

    assert metrics.total_records_available == 3_330_984
    assert metrics.records_sent == 25
    assert metrics.failed_deliveries == 0
    assert metrics.completion_status == "completed"

    timestamps = [
        pd.Timestamp(json.loads(v.decode("utf-8"))["tpep_pickup_datetime"])
        for _, _, v in mock_client.produced_records
    ]
    assert timestamps == sorted(timestamps)
