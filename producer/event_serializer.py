"""JSON event serialization for NYC Yellow Taxi Kafka messages."""

from __future__ import annotations

import json
import math
import uuid
from datetime import datetime
from typing import Any

import pandas as pd

_EVENT_NAMESPACE = uuid.UUID("c7f19f12-7b4d-4d62-9f4e-7383a51b8d42")


def _format_timestamp(ts: Any) -> str:
    """Convert a timestamp value to an accurate ISO-8601 string."""
    if ts is None or pd.isna(ts):
        raise ValueError("Timestamp cannot be null or NaT when serializing a trip event.")
    if isinstance(ts, pd.Timestamp):
        dt = ts.to_pydatetime()
    elif isinstance(ts, datetime):
        dt = ts
    else:
        dt = pd.Timestamp(ts).to_pydatetime()
    return dt.isoformat()


def _normalize_passenger_count(value: Any) -> int | None:
    """Safely normalize passenger_count, returning None for missing values."""
    if value is None or pd.isna(value):
        return None
    if isinstance(value, float) and math.isnan(value):
        return None
    return int(value)


def generate_event_id(
    record_index: int,
    pickup_iso: str,
    dropoff_iso: str,
    pu_location_id: int,
    do_location_id: int,
    trip_distance: float,
    fare_amount: float,
) -> str:
    """Generate a deterministic, unique UUIDv5 identifier for a trip event."""
    seed = (
        f"{record_index}|{pickup_iso}|{dropoff_iso}|"
        f"{pu_location_id}|{do_location_id}|{trip_distance:.4f}|{fare_amount:.4f}"
    )
    return str(uuid.uuid5(_EVENT_NAMESPACE, seed))


def build_trip_event_dict(
    row: dict[str, Any] | pd.Series,
    record_index: int = 0,
) -> dict[str, Any]:
    """Build a JSON-serializable event payload from a cleaned trip record."""
    pickup_iso = _format_timestamp(row["tpep_pickup_datetime"])
    dropoff_iso = _format_timestamp(row["tpep_dropoff_datetime"])
    pu_location_id = int(row["PULocationID"])
    do_location_id = int(row["DOLocationID"])
    passenger_count = _normalize_passenger_count(row.get("passenger_count"))
    trip_distance = float(row["trip_distance"])
    fare_amount = float(row["fare_amount"])

    event_id = generate_event_id(
        record_index=record_index,
        pickup_iso=pickup_iso,
        dropoff_iso=dropoff_iso,
        pu_location_id=pu_location_id,
        do_location_id=do_location_id,
        trip_distance=trip_distance,
        fare_amount=fare_amount,
    )

    return {
        "event_id": event_id,
        "tpep_pickup_datetime": pickup_iso,
        "tpep_dropoff_datetime": dropoff_iso,
        "PULocationID": pu_location_id,
        "DOLocationID": do_location_id,
        "passenger_count": passenger_count,
        "trip_distance": trip_distance,
        "fare_amount": fare_amount,
    }


def serialize_trip_event(
    row: dict[str, Any] | pd.Series,
    record_index: int = 0,
) -> tuple[bytes, bytes, dict[str, Any]]:
    """Serialize a trip record into Kafka (key_bytes, value_bytes, event_dict)."""
    payload = build_trip_event_dict(row=row, record_index=record_index)
    key_bytes = str(payload["PULocationID"]).encode("utf-8")
    value_bytes = json.dumps(payload, separators=(",", ":"), allow_nan=False).encode("utf-8")
    return key_bytes, value_bytes, payload
