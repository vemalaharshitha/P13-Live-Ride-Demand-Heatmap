"""Event-time 5-minute tumbling window aggregator and high-demand detector (Phase 3)."""

from __future__ import annotations

import json
import logging
from collections import OrderedDict
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from shapely.geometry import shape

from config.settings import ZONE_BOUNDARIES_GEOJSON_PATH, ZONE_LOOKUP_PATH
from consumer.consumer_config import VALID_LATE_EVENT_POLICIES
from consumer.event_validator import ValidatedTripEvent, load_zone_metadata

logger = logging.getLogger(__name__)

_EPOCH = datetime(1970, 1, 1)


def compute_tumbling_window(
    event_time: datetime,
    window_size_minutes: int = 5,
) -> tuple[datetime, datetime]:
    """Map an event timestamp to a half-open [window_start, window_end) tumbling window."""
    if window_size_minutes <= 0:
        raise ValueError(f"window_size_minutes must be positive, got {window_size_minutes}")
    window_seconds = window_size_minutes * 60
    seconds_since_epoch = int((event_time - _EPOCH).total_seconds())
    # Floor division handles both positive and pre-1970 timestamps deterministically
    start_sec = (seconds_since_epoch // window_seconds) * window_seconds
    window_start = _EPOCH + timedelta(seconds=start_sec)
    window_end = window_start + timedelta(seconds=window_seconds)
    return window_start, window_end


def load_zone_centroids(geojson_path: Path | None = ZONE_BOUNDARIES_GEOJSON_PATH) -> dict[int, dict[str, float]]:
    """Compute actual WGS 84 centroids from enriched zone boundaries without fabricating coords."""
    if geojson_path is None or not geojson_path.is_file():
        return {}
    data = json.loads(geojson_path.read_text(encoding="utf-8"))
    centroids: dict[int, dict[str, float]] = {}
    for feature in data.get("features", []):
        props = feature.get("properties") or {}
        geom = feature.get("geometry")
        loc_id = props.get("LocationID")
        if loc_id is None or geom is None:
            continue
        pt = shape(geom).centroid
        centroids[int(loc_id)] = {
            "lat": round(float(pt.y), 6),
            "lon": round(float(pt.x), 6),
        }
    return centroids


@dataclass
class ZoneWindowAccumulator:
    """Mutable per-(window_start, PULocationID) demand accumulator."""

    window_start: datetime
    window_end: datetime
    window_size_minutes: int
    pu_location_id: int
    pickup_zone: str
    pickup_borough: str
    pickup_service_zone: str
    zone_centroid: dict[str, float] | None
    high_demand_threshold: int

    trip_count: int = 0
    total_passengers: int = 0
    known_passenger_trips: int = 0
    null_passenger_trips: int = 0
    total_trip_distance: float = 0.0
    total_fare_amount: float = 0.0
    is_finalized: bool = False
    is_late_update: bool = False

    def add_event(self, event: ValidatedTripEvent, is_late_update: bool = False) -> None:
        self.trip_count += 1
        if event.passenger_count is None:
            self.null_passenger_trips += 1
        else:
            self.known_passenger_trips += 1
            self.total_passengers += event.passenger_count
        self.total_trip_distance += event.trip_distance
        self.total_fare_amount += event.fare_amount
        if is_late_update:
            self.is_late_update = True

    @property
    def is_high_demand(self) -> bool:
        return self.trip_count >= self.high_demand_threshold

    def to_output_dict(self) -> dict[str, Any]:
        """Serialize window aggregate into an Elasticsearch/Kibana-ready document schema."""
        window_start_iso = self.window_start.isoformat()
        window_end_iso = self.window_end.isoformat()
        avg_distance = (
            round(self.total_trip_distance / self.trip_count, 4) if self.trip_count > 0 else 0.0
        )
        avg_fare = (
            round(self.total_fare_amount / self.trip_count, 4) if self.trip_count > 0 else 0.0
        )
        high_demand = self.is_high_demand

        return {
            "document_id": f"{window_start_iso}_{self.pu_location_id}",
            "@timestamp": window_start_iso,
            "window_start": window_start_iso,
            "window_end": window_end_iso,
            "window_size_minutes": self.window_size_minutes,
            "PULocationID": self.pu_location_id,
            "pickup_zone": self.pickup_zone,
            "pickup_borough": self.pickup_borough,
            "pickup_service_zone": self.pickup_service_zone,
            "trip_count": self.trip_count,
            "total_passengers": self.total_passengers,
            "known_passenger_trips": self.known_passenger_trips,
            "null_passenger_trips": self.null_passenger_trips,
            "total_trip_distance": round(self.total_trip_distance, 4),
            "avg_trip_distance": avg_distance,
            "total_fare_amount": round(self.total_fare_amount, 4),
            "avg_fare_amount": avg_fare,
            "is_high_demand": high_demand,
            "high_demand_threshold": self.high_demand_threshold,
            "demand_level": "HIGH" if high_demand else "NORMAL",
            "zone_centroid": self.zone_centroid,
            "is_late_update": self.is_late_update,
            "updated_at": datetime.now(timezone.utc).replace(tzinfo=None).isoformat(),
        }


@dataclass
class AggregatorStats:
    """Operational metrics for the event-time windowed aggregation engine."""

    valid_events_processed: int = 0
    duplicate_events_skipped: int = 0
    late_events_dropped: int = 0
    late_events_side_output: int = 0
    late_events_accepted: int = 0
    windows_emitted: int = 0
    high_demand_windows_emitted: int = 0
    max_event_time: str | None = None
    watermark: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "valid_events_processed": self.valid_events_processed,
            "duplicate_events_skipped": self.duplicate_events_skipped,
            "late_events_dropped": self.late_events_dropped,
            "late_events_side_output": self.late_events_side_output,
            "late_events_accepted": self.late_events_accepted,
            "windows_emitted": self.windows_emitted,
            "high_demand_windows_emitted": self.high_demand_windows_emitted,
            "max_event_time": self.max_event_time,
            "watermark": self.watermark,
        }


class WindowedDemandAggregator:
    """Aggregates validated taxi trip events into 5-minute pickup-zone demand windows."""

    def __init__(
        self,
        window_size_minutes: int = 5,
        allowed_lateness_seconds: int = 60,
        late_event_policy: str = "drop",
        high_demand_threshold: int = 10,
        dedup_cache_size: int = 500_000,
        zone_metadata: dict[int, dict[str, str]] | None = None,
        zone_centroids: dict[int, dict[str, float]] | None = None,
        zone_csv_path: Path = ZONE_LOOKUP_PATH,
        zone_geojson_path: Path | None = ZONE_BOUNDARIES_GEOJSON_PATH,
    ) -> None:
        if window_size_minutes <= 0:
            raise ValueError(f"window_size_minutes must be positive, got {window_size_minutes}")
        if allowed_lateness_seconds < 0:
            raise ValueError(
                f"allowed_lateness_seconds must be >= 0, got {allowed_lateness_seconds}"
            )
        if late_event_policy not in VALID_LATE_EVENT_POLICIES:
            raise ValueError(
                f"late_event_policy must be one of {sorted(VALID_LATE_EVENT_POLICIES)}, "
                f"got {late_event_policy!r}"
            )
        if high_demand_threshold <= 0:
            raise ValueError(f"high_demand_threshold must be positive, got {high_demand_threshold}")
        if dedup_cache_size <= 0:
            raise ValueError(f"dedup_cache_size must be positive, got {dedup_cache_size}")

        self.window_size_minutes = window_size_minutes
        self.allowed_lateness = timedelta(seconds=allowed_lateness_seconds)
        self.late_event_policy = late_event_policy
        self.high_demand_threshold = high_demand_threshold
        self.dedup_cache_size = dedup_cache_size

        self.zone_metadata = (
            zone_metadata if zone_metadata is not None else load_zone_metadata(zone_csv_path)
        )
        self.zone_centroids = (
            zone_centroids
            if zone_centroids is not None
            else load_zone_centroids(zone_geojson_path)
        )

        self._seen_event_ids: OrderedDict[str, None] = OrderedDict()
        self._open_windows: dict[tuple[datetime, int], ZoneWindowAccumulator] = {}
        self._closed_windows: dict[tuple[datetime, int], ZoneWindowAccumulator] = {}
        self.late_side_output_events: list[dict[str, Any]] = []

        self._max_event_time: datetime | None = None
        self._watermark: datetime | None = None
        self.stats = AggregatorStats()

    def _is_duplicate_event(self, event_id: str) -> bool:
        if event_id in self._seen_event_ids:
            self._seen_event_ids.move_to_end(event_id)
            return True
        self._seen_event_ids[event_id] = None
        if len(self._seen_event_ids) > self.dedup_cache_size:
            self._seen_event_ids.popitem(last=False)
        return False

    def _get_or_create_accumulator(
        self,
        window_key: tuple[datetime, int],
        window_start: datetime,
        window_end: datetime,
        store: dict[tuple[datetime, int], ZoneWindowAccumulator],
    ) -> ZoneWindowAccumulator:
        acc = store.get(window_key)
        if acc is None:
            pu_id = window_key[1]
            meta = self.zone_metadata.get(
                pu_id,
                {"zone": "Unknown", "borough": "Unknown", "service_zone": "N/A"},
            )
            acc = ZoneWindowAccumulator(
                window_start=window_start,
                window_end=window_end,
                window_size_minutes=self.window_size_minutes,
                pu_location_id=pu_id,
                pickup_zone=meta["zone"],
                pickup_borough=meta["borough"],
                pickup_service_zone=meta["service_zone"],
                zone_centroid=self.zone_centroids.get(pu_id),
                high_demand_threshold=self.high_demand_threshold,
            )
            store[window_key] = acc
        return acc

    def _advance_watermark_and_emit(self, event_time: datetime) -> list[dict[str, Any]]:
        if self._max_event_time is None or event_time > self._max_event_time:
            self._max_event_time = event_time
            self._watermark = event_time - self.allowed_lateness
            self.stats.max_event_time = self._max_event_time.isoformat()
            self.stats.watermark = self._watermark.isoformat()

        if self._watermark is None:
            return []

        ready_keys = sorted(
            (
                key
                for key, acc in self._open_windows.items()
                if acc.window_end <= self._watermark
            ),
            key=lambda k: (k[0], k[1]),
        )

        emitted: list[dict[str, Any]] = []
        for key in ready_keys:
            acc = self._open_windows.pop(key)
            acc.is_finalized = True
            if self.late_event_policy == "accept_update":
                self._closed_windows[key] = acc
            doc = acc.to_output_dict()
            emitted.append(doc)
            self._record_emission(doc)
        return emitted

    def _record_emission(self, doc: dict[str, Any]) -> None:
        self.stats.windows_emitted += 1
        if doc["is_high_demand"]:
            self.stats.high_demand_windows_emitted += 1
            logger.warning(
                "HIGH DEMAND DETECTED | zone=%s (%s) [%d] | window=[%s, %s) | trips=%d (threshold=%d)",
                doc["pickup_zone"],
                doc["pickup_borough"],
                doc["PULocationID"],
                doc["window_start"],
                doc["window_end"],
                doc["trip_count"],
                doc["high_demand_threshold"],
            )

    def process_event(self, event: ValidatedTripEvent) -> list[dict[str, Any]]:
        """Process a single validated trip event and return any newly finalized windows."""
        if self._is_duplicate_event(event.event_id):
            self.stats.duplicate_events_skipped += 1
            logger.debug("Skipping duplicate event_id=%s", event.event_id)
            return []

        window_start, window_end = compute_tumbling_window(
            event_time=event.pickup_datetime,
            window_size_minutes=self.window_size_minutes,
        )
        window_key = (window_start, event.pu_location_id)

        # Check lateness against current watermark before advancing watermark
        is_late = self._watermark is not None and window_end <= self._watermark
        if is_late:
            if self.late_event_policy == "drop":
                self.stats.late_events_dropped += 1
                logger.warning(
                    "Dropping late event | event_id=%s | pickup_ts=%s | window_end=%s <= watermark=%s",
                    event.event_id,
                    event.pickup_datetime.isoformat(),
                    window_end.isoformat(),
                    self._watermark.isoformat(),
                )
                return []

            if self.late_event_policy == "side_output":
                self.stats.late_events_side_output += 1
                self.late_side_output_events.append(
                    {
                        "event_id": event.event_id,
                        "pickup_datetime": event.pickup_datetime.isoformat(),
                        "PULocationID": event.pu_location_id,
                        "window_start": window_start.isoformat(),
                        "window_end": window_end.isoformat(),
                        "watermark": self._watermark.isoformat(),
                        "reason": "late_event_past_watermark",
                    }
                )
                logger.warning(
                    "Routed late event to side output | event_id=%s | pickup_ts=%s | watermark=%s",
                    event.event_id,
                    event.pickup_datetime.isoformat(),
                    self._watermark.isoformat(),
                )
                return []

            # late_event_policy == "accept_update": update closed window (or create one) and re-emit
            self.stats.late_events_accepted += 1
            self.stats.valid_events_processed += 1
            acc = self._get_or_create_accumulator(
                window_key=window_key,
                window_start=window_start,
                window_end=window_end,
                store=self._closed_windows,
            )
            acc.add_event(event, is_late_update=True)
            acc.is_finalized = True
            doc = acc.to_output_dict()
            self._record_emission(doc)
            return [doc]

        self.stats.valid_events_processed += 1
        acc = self._get_or_create_accumulator(
            window_key=window_key,
            window_start=window_start,
            window_end=window_end,
            store=self._open_windows,
        )
        acc.add_event(event)
        return self._advance_watermark_and_emit(event.pickup_datetime)

    def get_open_windows_snapshot(self) -> list[dict[str, Any]]:
        """Return sorted snapshots of currently open (in-flight) windows."""
        return [
            self._open_windows[key].to_output_dict()
            for key in sorted(self._open_windows.keys(), key=lambda k: (k[0], k[1]))
        ]

    def flush_all(self) -> list[dict[str, Any]]:
        """Finalize and emit all remaining open windows (e.g., on graceful shutdown)."""
        ready_keys = sorted(self._open_windows.keys(), key=lambda k: (k[0], k[1]))
        emitted: list[dict[str, Any]] = []
        for key in ready_keys:
            acc = self._open_windows.pop(key)
            acc.is_finalized = True
            if self.late_event_policy == "accept_update":
                self._closed_windows[key] = acc
            doc = acc.to_output_dict()
            emitted.append(doc)
            self._record_emission(doc)
        return emitted

    def export_state(self) -> dict[str, Any]:
        """Serialize open-window accumulators, watermark, and recent event IDs for recovery."""
        return {
            "window_size_minutes": self.window_size_minutes,
            "max_event_time": self._max_event_time.isoformat() if self._max_event_time else None,
            "watermark": self._watermark.isoformat() if self._watermark else None,
            "seen_event_ids": list(self._seen_event_ids.keys()),
            "open_windows": [
                {
                    "window_start": acc.window_start.isoformat(),
                    "window_end": acc.window_end.isoformat(),
                    "pu_location_id": acc.pu_location_id,
                    "trip_count": acc.trip_count,
                    "total_passengers": acc.total_passengers,
                    "known_passenger_trips": acc.known_passenger_trips,
                    "null_passenger_trips": acc.null_passenger_trips,
                    "total_trip_distance": acc.total_trip_distance,
                    "total_fare_amount": acc.total_fare_amount,
                    "is_late_update": acc.is_late_update,
                }
                for acc in self._open_windows.values()
            ],
            "stats": self.stats.to_dict(),
        }

    def restore_state(self, state: dict[str, Any]) -> None:
        """Restore open windows, watermark, and dedup cache from a saved state snapshot."""
        if state.get("window_size_minutes") != self.window_size_minutes:
            logger.warning(
                "Saved window_size_minutes (%s) differs from current (%s); ignoring saved state.",
                state.get("window_size_minutes"),
                self.window_size_minutes,
            )
            return

        max_et = state.get("max_event_time")
        wm = state.get("watermark")
        self._max_event_time = datetime.fromisoformat(max_et) if max_et else None
        self._watermark = datetime.fromisoformat(wm) if wm else None

        self._seen_event_ids.clear()
        for eid in state.get("seen_event_ids", [])[-self.dedup_cache_size :]:
            self._seen_event_ids[str(eid)] = None

        self._open_windows.clear()
        for item in state.get("open_windows", []):
            w_start = datetime.fromisoformat(item["window_start"])
            w_end = datetime.fromisoformat(item["window_end"])
            pu_id = int(item["pu_location_id"])
            acc = self._get_or_create_accumulator(
                window_key=(w_start, pu_id),
                window_start=w_start,
                window_end=w_end,
                store=self._open_windows,
            )
            acc.trip_count = int(item["trip_count"])
            acc.total_passengers = int(item["total_passengers"])
            acc.known_passenger_trips = int(item["known_passenger_trips"])
            acc.null_passenger_trips = int(item["null_passenger_trips"])
            acc.total_trip_distance = float(item["total_trip_distance"])
            acc.total_fare_amount = float(item["total_fare_amount"])
            acc.is_late_update = bool(item.get("is_late_update", False))

        saved_stats = state.get("stats") or {}
        self.stats.valid_events_processed = int(saved_stats.get("valid_events_processed", 0))
        self.stats.duplicate_events_skipped = int(saved_stats.get("duplicate_events_skipped", 0))
        self.stats.late_events_dropped = int(saved_stats.get("late_events_dropped", 0))
        self.stats.late_events_side_output = int(saved_stats.get("late_events_side_output", 0))
        self.stats.late_events_accepted = int(saved_stats.get("late_events_accepted", 0))
        self.stats.windows_emitted = int(saved_stats.get("windows_emitted", 0))
        self.stats.high_demand_windows_emitted = int(
            saved_stats.get("high_demand_windows_emitted", 0)
        )
        self.stats.max_event_time = max_et
        self.stats.watermark = wm
        logger.info(
            "Restored aggregator state: open_windows=%d, seen_event_ids=%d, watermark=%s",
            len(self._open_windows),
            len(self._seen_event_ids),
            wm,
        )
