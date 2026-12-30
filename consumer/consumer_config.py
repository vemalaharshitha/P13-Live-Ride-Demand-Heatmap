"""Configuration dataclasses for Phase 3 Kafka consumer and windowed aggregation."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from config.settings import (
    PROCESSED_DATA_DIR,
    ZONE_BOUNDARIES_GEOJSON_PATH,
    ZONE_LOOKUP_PATH,
)

DEFAULT_WINDOW_OUTPUT_PATH: Path = PROCESSED_DATA_DIR / "windowed_zone_demand.jsonl"
DEFAULT_CONSUMER_STATE_PATH: Path = PROCESSED_DATA_DIR / "consumer_state.json"
VALID_LATE_EVENT_POLICIES: frozenset[str] = frozenset(
    {"drop", "side_output", "accept_update"}
)


@dataclass(slots=True)
class ConsumerConfig:
    """Settings governing Kafka consumption, validation, 5-minute windowing, and alerts."""

    bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic: str = os.getenv("KAFKA_TOPIC", "taxi-trips")
    group_id: str = os.getenv("KAFKA_CONSUMER_GROUP", "p13-demand-aggregator")
    client_id: str = os.getenv("KAFKA_CONSUMER_CLIENT_ID", "p13-taxi-demand-consumer")
    auto_offset_reset: str = os.getenv("KAFKA_AUTO_OFFSET_RESET", "earliest")
    enable_auto_commit: bool = False

    poll_timeout_ms: int = 1_000
    max_poll_records: int = 500
    session_timeout_ms: int = 30_000
    heartbeat_interval_ms: int = 10_000

    window_size_minutes: int = 5
    allowed_lateness_seconds: int = 60
    late_event_policy: str = "drop"
    high_demand_threshold: int = 10
    dedup_cache_size: int = 500_000

    zone_lookup_path: Path = ZONE_LOOKUP_PATH
    zone_geojson_path: Path | None = ZONE_BOUNDARIES_GEOJSON_PATH
    output_path: Path | None = DEFAULT_WINDOW_OUTPUT_PATH

    enable_elasticsearch: bool = os.getenv("ES_ENABLED", "false").lower() in {"1", "true", "yes"}
    elasticsearch_url: str = os.getenv("ELASTICSEARCH_URL", "http://localhost:9200")
    elasticsearch_index: str = os.getenv("ES_DEMAND_INDEX", "taxi-demand-windows")
    state_checkpoint_path: Path | None = None
    resume_state: bool = False
    flush_on_exit: bool = True

    max_messages: int | None = None
    idle_timeout_seconds: float | None = None
    progress_interval_messages: int = 500
    progress_interval_seconds: float = 5.0

    def __post_init__(self) -> None:
        self.zone_lookup_path = Path(self.zone_lookup_path)
        if self.zone_geojson_path is not None:
            self.zone_geojson_path = Path(self.zone_geojson_path)
        if self.output_path is not None:
            self.output_path = Path(self.output_path)
        if self.state_checkpoint_path is not None:
            self.state_checkpoint_path = Path(self.state_checkpoint_path)

        if self.auto_offset_reset not in {"earliest", "latest"}:
            raise ValueError(
                f"auto_offset_reset must be 'earliest' or 'latest', got {self.auto_offset_reset!r}"
            )
        if self.poll_timeout_ms <= 0:
            raise ValueError(f"poll_timeout_ms must be positive, got {self.poll_timeout_ms}")
        if self.max_poll_records <= 0:
            raise ValueError(f"max_poll_records must be positive, got {self.max_poll_records}")
        if self.window_size_minutes <= 0:
            raise ValueError(
                f"window_size_minutes must be positive, got {self.window_size_minutes}"
            )
        if self.allowed_lateness_seconds < 0:
            raise ValueError(
                f"allowed_lateness_seconds must be >= 0, got {self.allowed_lateness_seconds}"
            )
        if self.late_event_policy not in VALID_LATE_EVENT_POLICIES:
            raise ValueError(
                f"late_event_policy must be one of {sorted(VALID_LATE_EVENT_POLICIES)}, "
                f"got {self.late_event_policy!r}"
            )
        if self.high_demand_threshold <= 0:
            raise ValueError(
                f"high_demand_threshold must be positive, got {self.high_demand_threshold}"
            )
        if self.dedup_cache_size <= 0:
            raise ValueError(f"dedup_cache_size must be positive, got {self.dedup_cache_size}")
        if self.max_messages is not None and self.max_messages < 0:
            raise ValueError(f"max_messages must be >= 0, got {self.max_messages}")
        if self.idle_timeout_seconds is not None and self.idle_timeout_seconds <= 0:
            raise ValueError(
                f"idle_timeout_seconds must be positive, got {self.idle_timeout_seconds}"
            )

    def to_kafka_consumer_config(self) -> dict[str, Any]:
        """Build configuration dictionary for kafka.KafkaConsumer."""
        return {
            "bootstrap_servers": [s.strip() for s in self.bootstrap_servers.split(",") if s.strip()],
            "group_id": self.group_id,
            "client_id": self.client_id,
            "auto_offset_reset": self.auto_offset_reset,
            "enable_auto_commit": self.enable_auto_commit,
            "max_poll_records": self.max_poll_records,
            "session_timeout_ms": self.session_timeout_ms,
            "heartbeat_interval_ms": self.heartbeat_interval_ms,
        }
