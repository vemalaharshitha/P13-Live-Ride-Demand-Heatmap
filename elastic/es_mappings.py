"""Elasticsearch index templates and explicit mappings for Phase 4."""

from __future__ import annotations

from typing import Any

DATE_FORMATS = "strict_date_optional_time||epoch_millis"


def get_demand_windows_index_body(
    number_of_shards: int = 1,
    number_of_replicas: int = 0,
) -> dict[str, Any]:
    """Return Elasticsearch settings and mappings for 5-minute zone demand windows."""
    return {
        "settings": {
            "number_of_shards": number_of_shards,
            "number_of_replicas": number_of_replicas,
            "refresh_interval": "5s",
        },
        "mappings": {
            "dynamic": "false",
            "properties": {
                "document_id": {"type": "keyword"},
                "@timestamp": {"type": "date", "format": DATE_FORMATS},
                "window_start": {"type": "date", "format": DATE_FORMATS},
                "window_end": {"type": "date", "format": DATE_FORMATS},
                "window_size_minutes": {"type": "integer"},
                "PULocationID": {"type": "integer"},
                "pickup_zone": {
                    "type": "keyword",
                    "fields": {"text": {"type": "text"}},
                },
                "pickup_borough": {"type": "keyword"},
                "pickup_service_zone": {"type": "keyword"},
                "trip_count": {"type": "integer"},
                "total_passengers": {"type": "integer"},
                "known_passenger_trips": {"type": "integer"},
                "null_passenger_trips": {"type": "integer"},
                "total_trip_distance": {"type": "double"},
                "avg_trip_distance": {"type": "double"},
                "total_fare_amount": {"type": "double"},
                "avg_fare_amount": {"type": "double"},
                "is_high_demand": {"type": "boolean"},
                "high_demand_threshold": {"type": "integer"},
                "demand_level": {"type": "keyword"},
                "zone_centroid": {"type": "geo_point"},
                "is_late_update": {"type": "boolean"},
                "updated_at": {"type": "date", "format": DATE_FORMATS},
            },
        },
    }


def get_taxi_zones_index_body(
    number_of_shards: int = 1,
    number_of_replicas: int = 0,
) -> dict[str, Any]:
    """Return Elasticsearch settings and mappings for NYC taxi zone polygons (geo_shape)."""
    return {
        "settings": {
            "number_of_shards": number_of_shards,
            "number_of_replicas": number_of_replicas,
        },
        "mappings": {
            "dynamic": "false",
            "properties": {
                "LocationID": {"type": "integer"},
                "Zone": {
                    "type": "keyword",
                    "fields": {"text": {"type": "text"}},
                },
                "Borough": {"type": "keyword"},
                "service_zone": {"type": "keyword"},
                "geometry": {"type": "geo_shape"},
                "zone_centroid": {"type": "geo_point"},
            },
        },
    }
