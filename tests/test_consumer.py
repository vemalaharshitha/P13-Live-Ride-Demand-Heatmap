"""Unit tests for Phase 3 Kafka streaming consumer, validation, and 5-minute windowing."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest

from consumer.consumer import TaxiDemandKafkaConsumer
from consumer.consumer_config import ConsumerConfig
from consumer.event_validator import EventValidator, ValidatedTripEvent
from consumer.window_aggregator import WindowedDemandAggregator, compute_tumbling_window


@dataclass
class MockConsumerRecord:
    """Minimal Kafka ConsumerRecord stand-in for mock polling."""

    topic: str
    partition: int
    offset: int
    value: bytes | str | None
    key: bytes | None = None


class MockKafkaConsumer:
    """In-memory mock replacement for kafka.KafkaConsumer."""

    def __init__(self, poll_batches: list[dict[Any, list[MockConsumerRecord]]]) -> None:
        self._batches = list(poll_batches)
        self.subscribed_topics: list[str] = []
        self.commit_calls = 0
        self.closed = False

    def subscribe(self, topics: list[str] | tuple[str, ...]) -> None:
        self.subscribed_topics.extend(topics)

    def poll(
        self,
        timeout_ms: int = 0,
        max_records: int | None = None,
    ) -> dict[Any, list[MockConsumerRecord]]:
        if not self._batches:
            return {}
        return self._batches.pop(0)

    def commit(self) -> None:
        self.commit_calls += 1

    def close(self, autocommit: bool = True) -> None:
        self.closed = True


def _make_raw_event(
    event_id: str = "evt-1",
    pickup_iso: str = "2025-01-01T00:01:00",
    dropoff_iso: str = "2025-01-01T00:08:00",
    pu_id: int = 161,
    do_id: int = 237,
    passenger_count: int | None = 1,
    trip_distance: float = 2.0,
    fare_amount: float = 12.5,
) -> bytes:
    return json.dumps(
        {
            "event_id": event_id,
            "tpep_pickup_datetime": pickup_iso,
            "tpep_dropoff_datetime": dropoff_iso,
            "PULocationID": pu_id,
            "DOLocationID": do_id,
            "passenger_count": passenger_count,
            "trip_distance": trip_distance,
            "fare_amount": fare_amount,
        }
    ).encode("utf-8")


def _make_validated_event(
    event_id: str = "evt-1",
    pickup_iso: str = "2025-01-01T00:01:00",
    dropoff_iso: str = "2025-01-01T00:08:00",
    pu_id: int = 161,
    do_id: int = 237,
    passenger_count: int | None = 1,
    trip_distance: float = 2.0,
    fare_amount: float = 12.5,
) -> ValidatedTripEvent:
    return ValidatedTripEvent(
        event_id=event_id,
        pickup_datetime=datetime.fromisoformat(pickup_iso),
        dropoff_datetime=datetime.fromisoformat(dropoff_iso),
        pu_location_id=pu_id,
        do_location_id=do_id,
        passenger_count=passenger_count,
        trip_distance=trip_distance,
        fare_amount=fare_amount,
    )


def _sample_zone_meta() -> dict[int, dict[str, str]]:
    return {
        161: {"zone": "Midtown Center", "borough": "Manhattan", "service_zone": "Yellow Zone"},
        237: {"zone": "Upper East Side South", "borough": "Manhattan", "service_zone": "Yellow Zone"},
        132: {"zone": "JFK Airport", "borough": "Queens", "service_zone": "Airports"},
    }


def _sample_centroids() -> dict[int, dict[str, float]]:
    return {
        161: {"lat": 40.758, "lon": -73.9777},
        237: {"lat": 40.7685, "lon": -73.9656},
        132: {"lat": 40.6469, "lon": -73.7865},
    }


def test_validator_accepts_valid_event_and_null_passenger_count() -> None:
    """Verify valid JSON events and null passenger_count are accepted accurately."""
    validator = EventValidator(valid_location_ids={161, 237})

    res1 = validator.validate_raw(_make_raw_event(event_id="evt-ok", passenger_count=2))
    res2 = validator.validate_raw(_make_raw_event(event_id="evt-null-pax", passenger_count=None))

    assert res1.is_valid and res1.event is not None
    assert res1.event.passenger_count == 2
    assert res2.is_valid and res2.event is not None
    assert res2.event.passenger_count is None
    assert validator.tracker.accepted == 2
    assert validator.tracker.rejected == 0


def test_validator_rejects_invalid_events_and_missing_fields() -> None:
    """Verify malformed JSON, missing fields, invalid timestamps, zones, and negatives are rejected."""
    validator = EventValidator(valid_location_ids={161, 237})

    # Malformed JSON & wrong JSON root type
    r_bad_json = validator.validate_raw(b"{not valid json")
    r_list_json = validator.validate_raw(b"[1, 2, 3]")
    # Missing required fields
    missing_payload = json.dumps({"event_id": "e1", "PULocationID": 161}).encode("utf-8")
    r_missing = validator.validate_raw(missing_payload)
    # Invalid pickup timestamp
    r_bad_ts = validator.validate_raw(_make_raw_event(pickup_iso="not-a-timestamp"))
    # Pickup after dropoff
    r_order = validator.validate_raw(
        _make_raw_event(pickup_iso="2025-01-01T00:20:00", dropoff_iso="2025-01-01T00:10:00")
    )
    # Unmapped pickup and dropoff zone IDs
    r_bad_pu = validator.validate_raw(_make_raw_event(pu_id=999))
    r_bad_do = validator.validate_raw(_make_raw_event(do_id=888))
    # Negative values
    r_neg_pax = validator.validate_raw(_make_raw_event(passenger_count=-1))
    r_neg_dist = validator.validate_raw(_make_raw_event(trip_distance=-0.5))
    r_neg_fare = validator.validate_raw(_make_raw_event(fare_amount=-3.0))

    assert not r_bad_json.is_valid and r_bad_json.rejection_reason == "malformed_json"
    assert not r_list_json.is_valid and r_list_json.rejection_reason == "invalid_json_type"
    assert not r_missing.is_valid and str(r_missing.rejection_reason).startswith("missing_required_fields:")
    assert not r_bad_ts.is_valid and r_bad_ts.rejection_reason == "invalid_pickup_timestamp"
    assert not r_order.is_valid and r_order.rejection_reason == "pickup_after_dropoff"
    assert not r_bad_pu.is_valid and r_bad_pu.rejection_reason == "invalid_pickup_location_id"
    assert not r_bad_do.is_valid and r_bad_do.rejection_reason == "invalid_dropoff_location_id"
    assert not r_neg_pax.is_valid and r_neg_pax.rejection_reason == "invalid_passenger_count"
    assert not r_neg_dist.is_valid and r_neg_dist.rejection_reason == "invalid_trip_distance"
    assert not r_neg_fare.is_valid and r_neg_fare.rejection_reason == "invalid_fare_amount"
    assert validator.tracker.accepted == 0
    assert validator.tracker.rejected == 10


def test_window_boundary_behavior() -> None:
    """Verify [window_start, window_end) 5-minute boundary alignment."""
    w_start_1, w_end_1 = compute_tumbling_window(datetime(2025, 1, 1, 0, 0, 0), 5)
    w_start_2, w_end_2 = compute_tumbling_window(datetime(2025, 1, 1, 0, 4, 59, 999999), 5)
    w_start_3, w_end_3 = compute_tumbling_window(datetime(2025, 1, 1, 0, 5, 0), 5)

    assert (w_start_1, w_end_1) == (datetime(2025, 1, 1, 0, 0, 0), datetime(2025, 1, 1, 0, 5, 0))
    assert (w_start_2, w_end_2) == (datetime(2025, 1, 1, 0, 0, 0), datetime(2025, 1, 1, 0, 5, 0))
    assert (w_start_3, w_end_3) == (datetime(2025, 1, 1, 0, 5, 0), datetime(2025, 1, 1, 0, 10, 0))


def test_duplicate_event_ids_not_counted_twice() -> None:
    """Verify duplicate event_ids are skipped and never inflate trip counts."""
    agg = WindowedDemandAggregator(
        window_size_minutes=5,
        allowed_lateness_seconds=60,
        high_demand_threshold=5,
        zone_metadata=_sample_zone_meta(),
        zone_centroids=_sample_centroids(),
    )

    evt = _make_validated_event(event_id="dup-1", pickup_iso="2025-01-01T00:01:00", pu_id=161)
    agg.process_event(evt)
    agg.process_event(evt)  # exact duplicate
    emitted = agg.flush_all()

    assert len(emitted) == 1
    assert emitted[0]["trip_count"] == 1
    assert agg.stats.duplicate_events_skipped == 1


def test_five_minute_aggregation_multiple_zones_and_null_passenger_count() -> None:
    """Verify 5-minute aggregation across multiple zones with nullable passenger counts."""
    agg = WindowedDemandAggregator(
        window_size_minutes=5,
        allowed_lateness_seconds=60,
        high_demand_threshold=3,
        zone_metadata=_sample_zone_meta(),
        zone_centroids=_sample_centroids(),
    )

    events = [
        _make_validated_event("e1", "2025-01-01T00:00:10", pu_id=161, passenger_count=2, trip_distance=1.5, fare_amount=10.0),
        _make_validated_event("e2", "2025-01-01T00:02:00", pu_id=161, passenger_count=None, trip_distance=2.5, fare_amount=14.0),
        _make_validated_event("e3", "2025-01-01T00:04:59", pu_id=161, passenger_count=1, trip_distance=2.0, fare_amount=12.0),
        _make_validated_event("e4", "2025-01-01T00:03:00", pu_id=132, passenger_count=1, trip_distance=15.0, fare_amount=65.0),
        # Advances watermark past 00:05:00 + 60s = 00:06:00 -> closes 00:00-00:05 window!
        _make_validated_event("e5", "2025-01-01T00:06:30", pu_id=237, passenger_count=1, trip_distance=1.0, fare_amount=8.0),
    ]

    emitted_during_stream: list[dict[str, Any]] = []
    for ev in events:
        emitted_during_stream.extend(agg.process_event(ev))

    assert len(emitted_during_stream) == 2
    by_zone = {doc["PULocationID"]: doc for doc in emitted_during_stream}

    assert set(by_zone.keys()) == {132, 161}

    z161 = by_zone[161]
    assert z161["document_id"] == "2025-01-01T00:00:00_161"
    assert z161["window_start"] == "2025-01-01T00:00:00"
    assert z161["window_end"] == "2025-01-01T00:05:00"
    assert z161["pickup_zone"] == "Midtown Center"
    assert z161["pickup_borough"] == "Manhattan"
    assert z161["trip_count"] == 3
    assert z161["total_passengers"] == 3
    assert z161["known_passenger_trips"] == 2
    assert z161["null_passenger_trips"] == 1
    assert z161["avg_trip_distance"] == pytest.approx(2.0)
    assert z161["avg_fare_amount"] == pytest.approx(12.0)
    assert z161["is_high_demand"] is True
    assert z161["demand_level"] == "HIGH"
    assert z161["zone_centroid"] == {"lat": 40.758, "lon": -73.9777}

    z132 = by_zone[132]
    assert z132["pickup_zone"] == "JFK Airport"
    assert z132["trip_count"] == 1
    assert z132["is_high_demand"] is False
    assert z132["demand_level"] == "NORMAL"

    # Flushing emits the remaining open 00:05-00:10 window for zone 237
    remaining = agg.flush_all()
    assert len(remaining) == 1
    assert remaining[0]["PULocationID"] == 237
    assert remaining[0]["window_start"] == "2025-01-01T00:05:00"


@pytest.mark.parametrize("policy", ["drop", "side_output", "accept_update"])
def test_late_arriving_event_policies(policy: str) -> None:
    """Verify drop, side_output, and accept_update policies for late events past watermark."""
    agg = WindowedDemandAggregator(
        window_size_minutes=5,
        allowed_lateness_seconds=60,
        late_event_policy=policy,
        high_demand_threshold=2,
        zone_metadata=_sample_zone_meta(),
        zone_centroids=_sample_centroids(),
    )

    # Event in [00:00, 00:05), then event at 00:06:10 sets watermark = 00:05:10 -> closes [00:00, 00:05)
    agg.process_event(_make_validated_event("on-time-1", "2025-01-01T00:01:00", pu_id=161))
    closed = agg.process_event(_make_validated_event("advance-wm", "2025-01-01T00:06:10", pu_id=237))
    assert len(closed) == 1
    assert closed[0]["trip_count"] == 1

    # Late event belonging to closed window [00:00, 00:05)
    late_evt = _make_validated_event("late-1", "2025-01-01T00:03:00", pu_id=161)
    late_emitted = agg.process_event(late_evt)

    if policy == "drop":
        assert late_emitted == []
        assert agg.stats.late_events_dropped == 1
    elif policy == "side_output":
        assert late_emitted == []
        assert agg.stats.late_events_side_output == 1
        assert len(agg.late_side_output_events) == 1
        assert agg.late_side_output_events[0]["event_id"] == "late-1"
    else:
        assert len(late_emitted) == 1
        assert late_emitted[0]["trip_count"] == 2
        assert late_emitted[0]["is_high_demand"] is True
        assert late_emitted[0]["is_late_update"] is True
        assert agg.stats.late_events_accepted == 1


def test_kafka_consumer_end_to_end_with_mock_commits_and_jsonl_output(tmp_path: Path) -> None:
    """Verify KafkaConsumer loop, malformed event resilience, manual commits, and JSONL output."""
    out_file = tmp_path / "windowed_demand.jsonl"
    poll_batches = [
        {
            "tp0": [
                MockConsumerRecord("taxi-trips", 0, 0, _make_raw_event("c1", "2025-01-01T00:01:00", pu_id=161)),
                MockConsumerRecord("taxi-trips", 0, 1, b"corrupt-json"),
                MockConsumerRecord("taxi-trips", 0, 2, _make_raw_event("c2", "2025-01-01T00:02:00", pu_id=161, passenger_count=None)),
                MockConsumerRecord("taxi-trips", 0, 3, _make_raw_event("c2", "2025-01-01T00:02:00", pu_id=161, passenger_count=None)),
                MockConsumerRecord("taxi-trips", 0, 4, _make_raw_event("c3", "2025-01-01T00:06:30", pu_id=237)),
            ]
        }
    ]
    mock_kafka = MockKafkaConsumer(poll_batches)
    config = ConsumerConfig(
        output_path=out_file,
        high_demand_threshold=2,
        allowed_lateness_seconds=60,
        idle_timeout_seconds=0.05,
        poll_timeout_ms=10,
    )
    consumer = TaxiDemandKafkaConsumer(config=config, kafka_consumer=mock_kafka)
    metrics = consumer.run()

    assert mock_kafka.subscribed_topics == ["taxi-trips"]
    assert mock_kafka.closed is True
    assert mock_kafka.commit_calls == 1
    assert metrics.messages_consumed == 5
    assert metrics.valid_events == 4
    assert metrics.rejected_events == 1
    assert metrics.duplicate_events == 1
    assert metrics.windows_emitted == 2
    assert metrics.high_demand_windows == 1
    assert metrics.completion_status == "completed"

    lines = [json.loads(line) for line in out_file.read_text(encoding="utf-8").splitlines()]
    assert len(lines) == 2
    assert lines[0]["PULocationID"] == 161
    assert lines[0]["trip_count"] == 2
    assert lines[0]["is_high_demand"] is True
    assert lines[1]["PULocationID"] == 237
    assert lines[1]["trip_count"] == 1
    assert lines[1]["is_high_demand"] is False
