"""Configuration dataclasses and helpers for Phase 2 Kafka trip replay."""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import pandas as pd

from config.settings import CLEANED_TRIPS_PATH, PROCESSED_DATA_DIR, ZONE_LOOKUP_PATH

DEFAULT_CHECKPOINT_PATH: Path = PROCESSED_DATA_DIR / "producer_checkpoint.json"


def parse_optional_timestamp(value: datetime | str | pd.Timestamp | None) -> pd.Timestamp | None:
    """Parse an optional timestamp filter into a timezone-naive Pandas Timestamp."""
    if value is None:
        return None
    ts = pd.Timestamp(value)
    if ts.tzinfo is not None:
        ts = ts.tz_convert("UTC").tz_localize(None)
    return ts


@dataclass(slots=True)
class ReplayConfig:
    """Settings governing Kafka connection, accelerated replay timing, and filtering."""

    bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic: str = os.getenv("KAFKA_TOPIC", "taxi-trips")
    client_id: str = os.getenv("KAFKA_CLIENT_ID", "p13-taxi-replay-producer")
    acks: str = os.getenv("KAFKA_ACKS", "all")
    compression_type: str | None = os.getenv("KAFKA_COMPRESSION_TYPE", "gzip")
    linger_ms: int = int(os.getenv("KAFKA_LINGER_MS", "10"))
    kafka_batch_size: int = int(os.getenv("KAFKA_BATCH_SIZE", "65536"))

    input_parquet_path: Path = CLEANED_TRIPS_PATH
    zone_lookup_path: Path = ZONE_LOOKUP_PATH
    read_batch_size: int = 50_000
    flush_interval: int = 1_000

    replay_speed: float = 60.0
    start_timestamp: datetime | str | pd.Timestamp | None = None
    end_timestamp: datetime | str | pd.Timestamp | None = None
    max_records: int | None = None

    checkpoint_path: Path | None = DEFAULT_CHECKPOINT_PATH
    resume_from_checkpoint: bool = False
    start_offset: int = 0

    progress_interval_records: int = 5_000
    progress_interval_seconds: float = 2.0
    max_produce_retries: int = 5
    flush_timeout_seconds: float = 15.0

    def __post_init__(self) -> None:
        self.input_parquet_path = Path(self.input_parquet_path)
        self.zone_lookup_path = Path(self.zone_lookup_path)
        if self.checkpoint_path is not None:
            self.checkpoint_path = Path(self.checkpoint_path)

        if self.replay_speed <= 0:
            raise ValueError(f"replay_speed must be positive, got {self.replay_speed}")
        if self.read_batch_size <= 0:
            raise ValueError(f"read_batch_size must be positive, got {self.read_batch_size}")
        if self.kafka_batch_size <= 0:
            raise ValueError(f"kafka_batch_size must be positive, got {self.kafka_batch_size}")
        if self.flush_interval <= 0:
            raise ValueError(f"flush_interval must be positive, got {self.flush_interval}")
        if self.max_records is not None and self.max_records < 0:
            raise ValueError(f"max_records must be >= 0, got {self.max_records}")
        if self.start_offset < 0:
            raise ValueError(f"start_offset must be >= 0, got {self.start_offset}")

        parsed_start = parse_optional_timestamp(self.start_timestamp)
        parsed_end = parse_optional_timestamp(self.end_timestamp)
        if parsed_start is not None and parsed_end is not None and parsed_start > parsed_end:
            raise ValueError(
                f"start_timestamp ({parsed_start}) must not be later than end_timestamp ({parsed_end})"
            )

    @property
    def parsed_start_timestamp(self) -> pd.Timestamp | None:
        return parse_optional_timestamp(self.start_timestamp)

    @property
    def parsed_end_timestamp(self) -> pd.Timestamp | None:
        return parse_optional_timestamp(self.end_timestamp)

    def to_kafka_producer_config(self) -> dict[str, Any]:
        """Build configuration dictionary for kafka.KafkaProducer."""
        acks_val: str | int = self.acks if self.acks == "all" else int(self.acks)
        return {
            "bootstrap_servers": [s.strip() for s in self.bootstrap_servers.split(",") if s.strip()],
            "client_id": self.client_id,
            "acks": acks_val,
            "compression_type": None if self.compression_type in (None, "", "none") else self.compression_type,
            "linger_ms": self.linger_ms,
            "batch_size": self.kafka_batch_size,
            "retries": self.max_produce_retries,
        }
