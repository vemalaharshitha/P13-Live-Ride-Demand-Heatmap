"""JSON deserialization and event-level validation for Phase 3 Kafka consumer."""

from __future__ import annotations

import json
import math
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

from config.settings import ZONE_LOOKUP_PATH

REQUIRED_EVENT_FIELDS: tuple[str, ...] = (
    "event_id",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "passenger_count",
    "trip_distance",
    "fare_amount",
)


@dataclass(frozen=True, slots=True)
class ValidatedTripEvent:
    """Normalized and validated taxi trip event parsed from Kafka JSON."""

    event_id: str
    pickup_datetime: datetime
    dropoff_datetime: datetime
    pu_location_id: int
    do_location_id: int
    passenger_count: int | None
    trip_distance: float
    fare_amount: float


@dataclass(frozen=True, slots=True)
class ValidationResult:
    """Outcome of deserializing and validating a single raw Kafka payload."""

    is_valid: bool
    event: ValidatedTripEvent | None = None
    rejection_reason: str | None = None


@dataclass
class ValidationTracker:
    """Tracks accepted, rejected, and per-reason counts for stream validation."""

    total_received: int = 0
    accepted: int = 0
    rejected: int = 0
    rejection_reasons: Counter[str] = field(default_factory=Counter)

    def record(self, result: ValidationResult) -> None:
        self.total_received += 1
        if result.is_valid:
            self.accepted += 1
        else:
            self.rejected += 1
            reason = result.rejection_reason or "unknown_error"
            self.rejection_reasons[reason] += 1

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_received": self.total_received,
            "accepted": self.accepted,
            "rejected": self.rejected,
            "rejection_reasons": dict(self.rejection_reasons),
        }


def load_zone_metadata(csv_path: Path = ZONE_LOOKUP_PATH) -> dict[int, dict[str, str]]:
    """Load LocationID -> {borough, zone, service_zone} metadata from taxi_zone_lookup.csv."""
    if not csv_path.is_file():
        raise FileNotFoundError(f"Zone lookup CSV not found: {csv_path}")

    df = pd.read_csv(csv_path, keep_default_na=False, na_values=[""])
    metadata: dict[int, dict[str, str]] = {}
    for _, row in df.iterrows():
        loc_id = int(row["LocationID"])
        metadata[loc_id] = {
            "borough": str(row["Borough"]),
            "zone": str(row["Zone"]),
            "service_zone": str(row["service_zone"]),
        }
    return metadata


def _parse_strict_int(value: Any) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value) or not value.is_integer():
            return None
        return int(value)
    if isinstance(value, str):
        stripped = value.strip()
        if not stripped:
            return None
        try:
            return int(stripped)
        except ValueError:
            return None
    return None


def _parse_finite_float(value: Any) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(parsed):
        return None
    return parsed


def _parse_iso_datetime(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        dt = datetime.fromisoformat(value.strip())
    except ValueError:
        return None
    # Normalize timezone-aware timestamps to naive UTC for consistent window arithmetic
    if dt.tzinfo is not None:
        dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt


class EventValidator:
    """Deserializes and validates JSON trip messages against Phase 2/3 schema rules."""

    def __init__(self, valid_location_ids: set[int] | None = None, zone_csv_path: Path = ZONE_LOOKUP_PATH) -> None:
        if valid_location_ids is not None:
            self.valid_location_ids = set(valid_location_ids)
        else:
            self.valid_location_ids = set(load_zone_metadata(zone_csv_path).keys())
        self.tracker = ValidationTracker()

    def deserialize_payload(self, raw_value: bytes | str | None) -> tuple[dict[str, Any] | None, str | None]:
        """Safely decode UTF-8 JSON bytes into a dictionary."""
        if raw_value is None:
            return None, "empty_payload"
        try:
            text = raw_value.decode("utf-8") if isinstance(raw_value, (bytes, bytearray)) else str(raw_value)
            parsed = json.loads(text)
        except (UnicodeDecodeError, json.JSONDecodeError):
            return None, "malformed_json"

        if not isinstance(parsed, dict):
            return None, "invalid_json_type"
        return parsed, None

    def validate_dict(self, payload: dict[str, Any]) -> ValidationResult:
        """Validate a decoded JSON dictionary and return a normalized ValidatedTripEvent."""
        missing_fields = [f for f in REQUIRED_EVENT_FIELDS if f not in payload]
        if missing_fields:
            return ValidationResult(
                is_valid=False,
                rejection_reason=f"missing_required_fields:{','.join(missing_fields)}",
            )

        raw_event_id = payload["event_id"]
        if not isinstance(raw_event_id, str) or not raw_event_id.strip():
            return ValidationResult(is_valid=False, rejection_reason="invalid_event_id")

        pickup_dt = _parse_iso_datetime(payload["tpep_pickup_datetime"])
        if pickup_dt is None:
            return ValidationResult(is_valid=False, rejection_reason="invalid_pickup_timestamp")

        dropoff_dt = _parse_iso_datetime(payload["tpep_dropoff_datetime"])
        if dropoff_dt is None:
            return ValidationResult(is_valid=False, rejection_reason="invalid_dropoff_timestamp")

        if pickup_dt > dropoff_dt:
            return ValidationResult(is_valid=False, rejection_reason="pickup_after_dropoff")

        pu_id = _parse_strict_int(payload["PULocationID"])
        if pu_id is None or pu_id not in self.valid_location_ids:
            return ValidationResult(is_valid=False, rejection_reason="invalid_pickup_location_id")

        do_id = _parse_strict_int(payload["DOLocationID"])
        if do_id is None or do_id not in self.valid_location_ids:
            return ValidationResult(is_valid=False, rejection_reason="invalid_dropoff_location_id")

        raw_pax = payload["passenger_count"]
        if raw_pax is None:
            passenger_count: int | None = None
        else:
            passenger_count = _parse_strict_int(raw_pax)
            if passenger_count is None or passenger_count < 0:
                return ValidationResult(is_valid=False, rejection_reason="invalid_passenger_count")

        trip_distance = _parse_finite_float(payload["trip_distance"])
        if trip_distance is None or trip_distance < 0:
            return ValidationResult(is_valid=False, rejection_reason="invalid_trip_distance")

        fare_amount = _parse_finite_float(payload["fare_amount"])
        if fare_amount is None or fare_amount < 0:
            return ValidationResult(is_valid=False, rejection_reason="invalid_fare_amount")

        event = ValidatedTripEvent(
            event_id=raw_event_id.strip(),
            pickup_datetime=pickup_dt,
            dropoff_datetime=dropoff_dt,
            pu_location_id=pu_id,
            do_location_id=do_id,
            passenger_count=passenger_count,
            trip_distance=trip_distance,
            fare_amount=fare_amount,
        )
        return ValidationResult(is_valid=True, event=event)

    def validate_raw(self, raw_value: bytes | str | None) -> ValidationResult:
        """Deserialize and validate a raw Kafka message payload, updating validation metrics."""
        payload, err = self.deserialize_payload(raw_value)
        if err is not None or payload is None:
            result = ValidationResult(is_valid=False, rejection_reason=err)
        else:
            result = self.validate_dict(payload)
        self.tracker.record(result)
        return result
