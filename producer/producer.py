"""Accelerated chronological Kafka Producer for NYC Yellow Taxi trip replay."""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import sys
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Iterator, Protocol

import pandas as pd
import pyarrow.parquet as pq
from kafka import KafkaProducer
from kafka.errors import KafkaError

from config.settings import REQUIRED_CLEAN_COLUMNS, configure_logging
from producer.event_serializer import serialize_trip_event
from producer.replay_config import ReplayConfig

logger = logging.getLogger(__name__)


class KafkaFutureProtocol(Protocol):
    """Minimal future interface returned by KafkaProducer.send."""

    def add_callback(self, f: Callable[[Any], Any], *args: Any, **kwargs: Any) -> Any: ...

    def add_errback(self, f: Callable[[Any], Any], *args: Any, **kwargs: Any) -> Any: ...


class KafkaProducerProtocol(Protocol):
    """Minimal Kafka producer interface for dependency injection and mocking."""

    def send(
        self,
        topic: str,
        value: bytes | None = None,
        key: bytes | None = None,
    ) -> KafkaFutureProtocol: ...

    def flush(self, timeout: float | None = None) -> None: ...

    def close(self, timeout: float | None = None) -> None: ...


def calculate_simulated_delay(
    previous_pickup_ts: pd.Timestamp | None,
    current_pickup_ts: pd.Timestamp,
    replay_speed: float,
) -> float:
    """Compute simulated inter-event sleep in seconds: actual_time_diff / replay_speed."""
    if replay_speed <= 0:
        raise ValueError(f"replay_speed must be positive, got {replay_speed}")
    if previous_pickup_ts is None:
        return 0.0
    actual_diff_seconds = (current_pickup_ts - previous_pickup_ts).total_seconds()
    if actual_diff_seconds <= 0:
        return 0.0
    return actual_diff_seconds / replay_speed


def load_zone_name_map(csv_path: Path) -> dict[int, str]:
    """Load LocationID -> 'Zone (Borough)' mapping for human-readable progress logs."""
    if not csv_path.is_file():
        return {}
    df = pd.read_csv(csv_path, keep_default_na=False, na_values=[""])
    return {
        int(row["LocationID"]): f"{row['Zone']} ({row['Borough']})"
        for _, row in df.iterrows()
    }


def _scan_parquet_stream_plan(
    parquet_path: Path,
    start_ts: pd.Timestamp | None,
    end_ts: pd.Timestamp | None,
    read_batch_size: int,
) -> tuple[int, bool]:
    """Count matching records and check whether tpep_pickup_datetime is already sorted."""
    pf = pq.ParquetFile(parquet_path)
    if pf.metadata.num_rows == 0:
        return 0, True

    total_matching = 0
    is_sorted = True
    prev_max_ts: pd.Timestamp | None = None

    for batch in pf.iter_batches(batch_size=read_batch_size, columns=["tpep_pickup_datetime"]):
        ts_series = pd.to_datetime(batch.column(0).to_pandas(), errors="coerce")
        if not ts_series.is_monotonic_increasing:
            is_sorted = False
        if not ts_series.empty:
            first_ts = ts_series.iloc[0]
            last_ts = ts_series.iloc[-1]
            if prev_max_ts is not None and pd.notna(first_ts) and first_ts < prev_max_ts:
                is_sorted = False
            if pd.notna(last_ts):
                prev_max_ts = last_ts

        mask = ts_series.notna()
        if start_ts is not None:
            mask &= ts_series >= start_ts
        if end_ts is not None:
            mask &= ts_series <= end_ts
        total_matching += int(mask.sum())

    return total_matching, is_sorted


def iter_chronological_batches(
    parquet_path: Path,
    start_ts: pd.Timestamp | None = None,
    end_ts: pd.Timestamp | None = None,
    read_batch_size: int = 50_000,
    is_already_sorted: bool = True,
) -> Iterator[pd.DataFrame]:
    """Yield filtered trip batches guaranteed to be sorted chronologically."""
    pf = pq.ParquetFile(parquet_path)
    if pf.metadata.num_rows == 0:
        return

    available_cols = set(pf.schema_arrow.names)
    cols_to_read = [c for c in REQUIRED_CLEAN_COLUMNS if c in available_cols]
    missing = set(REQUIRED_CLEAN_COLUMNS) - set(cols_to_read)
    if missing:
        raise ValueError(f"Input Parquet missing required columns: {sorted(missing)}")

    if is_already_sorted:
        for batch in pf.iter_batches(batch_size=read_batch_size, columns=cols_to_read):
            df = batch.to_pandas()
            df["tpep_pickup_datetime"] = pd.to_datetime(df["tpep_pickup_datetime"])
            df["tpep_dropoff_datetime"] = pd.to_datetime(df["tpep_dropoff_datetime"])
            if start_ts is not None:
                df = df.loc[df["tpep_pickup_datetime"] >= start_ts]
            if end_ts is not None:
                df = df.loc[df["tpep_pickup_datetime"] <= end_ts]
            if not df.empty:
                yield df
        return

    logger.warning("Input Parquet is not globally sorted; sorting filtered records by tpep_pickup_datetime.")
    filtered_chunks: list[pd.DataFrame] = []
    for batch in pf.iter_batches(batch_size=read_batch_size, columns=cols_to_read):
        df = batch.to_pandas()
        df["tpep_pickup_datetime"] = pd.to_datetime(df["tpep_pickup_datetime"])
        df["tpep_dropoff_datetime"] = pd.to_datetime(df["tpep_dropoff_datetime"])
        if start_ts is not None:
            df = df.loc[df["tpep_pickup_datetime"] >= start_ts]
        if end_ts is not None:
            df = df.loc[df["tpep_pickup_datetime"] <= end_ts]
        if not df.empty:
            filtered_chunks.append(df)

    if not filtered_chunks:
        return

    full_df = pd.concat(filtered_chunks, ignore_index=True).sort_values(
        by=["tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID", "DOLocationID"],
        kind="mergesort",
        ignore_index=True,
    )
    for start_idx in range(0, len(full_df), read_batch_size):
        yield full_df.iloc[start_idx : start_idx + read_batch_size]


@dataclass
class ReplayMetrics:
    """Mutable runtime metrics for the Kafka trip replay producer."""

    total_records_available: int = 0
    records_attempted: int = 0
    records_sent: int = 0
    failed_deliveries: int = 0
    current_pickup_timestamp: str | None = None
    current_pickup_zone: str | None = None
    replay_speed: float = 60.0
    messages_per_second: float = 0.0
    completion_status: str = "initialized"
    last_record_offset: int = 0
    delivery_errors: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_records_available": self.total_records_available,
            "records_attempted": self.records_attempted,
            "records_sent": self.records_sent,
            "failed_deliveries": self.failed_deliveries,
            "current_pickup_timestamp": self.current_pickup_timestamp,
            "current_pickup_zone": self.current_pickup_zone,
            "replay_speed": self.replay_speed,
            "messages_per_second": round(self.messages_per_second, 2),
            "completion_status": self.completion_status,
            "last_record_offset": self.last_record_offset,
            "sample_errors": self.delivery_errors[:10],
        }


class TaxiTripReplayProducer:
    """Replays cleaned NYC Yellow Taxi trips into Kafka in accelerated chronological order."""

    def __init__(
        self,
        config: ReplayConfig,
        kafka_producer: KafkaProducerProtocol | None = None,
        sleep_fn: Callable[[float], None] | None = None,
    ) -> None:
        self.config = config
        self._owns_client = kafka_producer is None
        self._kafka_producer: KafkaProducerProtocol = (
            kafka_producer
            if kafka_producer is not None
            else KafkaProducer(**config.to_kafka_producer_config())
        )
        self._sleep_fn = sleep_fn
        self._stop_event = threading.Event()
        self._zone_names = load_zone_name_map(config.zone_lookup_path)
        self.metrics = ReplayMetrics(replay_speed=config.replay_speed)

    def request_stop(self) -> None:
        """Signal the producer to stop gracefully and flush pending messages."""
        logger.info("Graceful shutdown requested...")
        self._stop_event.set()

    def _wait_delay(self, seconds: float) -> bool:
        """Sleep for the simulated replay delay; returns False if interrupted."""
        if seconds <= 0:
            return not self._stop_event.is_set()
        if self._sleep_fn is not None:
            self._sleep_fn(seconds)
            return not self._stop_event.is_set()
        interrupted = self._stop_event.wait(timeout=seconds)
        return not interrupted

    def _on_delivery_success(self, _metadata: Any) -> None:
        self.metrics.records_sent += 1

    def _on_delivery_error(self, exc: Any) -> None:
        self.metrics.failed_deliveries += 1
        err_str = str(exc)
        if len(self.metrics.delivery_errors) < 25:
            self.metrics.delivery_errors.append(err_str)
        logger.error("Kafka delivery failed: %s", err_str)

    def _filter_signature(self) -> dict[str, Any]:
        return {
            "input_parquet_path": str(self.config.input_parquet_path.resolve()),
            "start_timestamp": (
                self.config.parsed_start_timestamp.isoformat()
                if self.config.parsed_start_timestamp is not None
                else None
            ),
            "end_timestamp": (
                self.config.parsed_end_timestamp.isoformat()
                if self.config.parsed_end_timestamp is not None
                else None
            ),
            "topic": self.config.topic,
        }

    def _load_resume_offset(self) -> int:
        if self.config.start_offset > 0:
            return self.config.start_offset
        if not self.config.resume_from_checkpoint or self.config.checkpoint_path is None:
            return 0
        if not self.config.checkpoint_path.is_file():
            logger.info("No existing checkpoint found at %s; starting from offset 0.", self.config.checkpoint_path)
            return 0

        data = json.loads(self.config.checkpoint_path.read_text(encoding="utf-8"))
        if data.get("filter_signature") != self._filter_signature():
            logger.warning(
                "Checkpoint filter signature differs from current config; starting from offset 0."
            )
            return 0
        resume_offset = int(data.get("next_record_offset", 0))
        logger.info("Resuming replay from checkpoint offset %d (%s)", resume_offset, self.config.checkpoint_path)
        return resume_offset

    def _save_checkpoint(self, next_offset: int) -> None:
        if self.config.checkpoint_path is None:
            return
        self.config.checkpoint_path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "filter_signature": self._filter_signature(),
            "next_record_offset": next_offset,
            "last_pickup_timestamp": self.metrics.current_pickup_timestamp,
            "records_sent": self.metrics.records_sent,
            "failed_deliveries": self.metrics.failed_deliveries,
            "completion_status": self.metrics.completion_status,
        }
        tmp_path = self.config.checkpoint_path.with_suffix(".tmp")
        tmp_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        os.replace(tmp_path, self.config.checkpoint_path)

    def _send_with_backpressure(self, key_bytes: bytes, value_bytes: bytes) -> None:
        """Send a single Kafka message with callback registration and retry on transient errors."""
        for attempt in range(1, self.config.max_produce_retries + 1):
            try:
                future = self._kafka_producer.send(
                    self.config.topic,
                    key=key_bytes,
                    value=value_bytes,
                )
                future.add_callback(self._on_delivery_success)
                future.add_errback(self._on_delivery_error)
                return
            except BufferError:
                logger.warning(
                    "Kafka producer buffer full (attempt %d/%d); flushing...",
                    attempt,
                    self.config.max_produce_retries,
                )
                self._kafka_producer.flush(timeout=self.config.flush_timeout_seconds)
            except KafkaError as exc:
                self._on_delivery_error(f"KafkaError during send: {exc}")
                return

        self._on_delivery_error("Exceeded max_produce_retries while local producer buffer remained full.")

    def _log_progress(self, wall_start: float, force: bool = False) -> None:
        elapsed = max(1e-6, time.monotonic() - wall_start)
        self.metrics.messages_per_second = self.metrics.records_sent / elapsed
        if not force:
            logger.info(
                "Progress | total_available=%d | sent=%d | failed=%d | speed=%.1fx | rate=%.2f msg/s | pickup_ts=%s | pickup_zone=%s | status=%s",
                self.metrics.total_records_available,
                self.metrics.records_sent,
                self.metrics.failed_deliveries,
                self.metrics.replay_speed,
                self.metrics.messages_per_second,
                self.metrics.current_pickup_timestamp,
                self.metrics.current_pickup_zone,
                self.metrics.completion_status,
            )
        else:
            logger.info(
                "Final Summary | total_available=%d | attempted=%d | sent=%d | failed=%d | speed=%.1fx | rate=%.2f msg/s | last_ts=%s | last_zone=%s | status=%s",
                self.metrics.total_records_available,
                self.metrics.records_attempted,
                self.metrics.records_sent,
                self.metrics.failed_deliveries,
                self.metrics.replay_speed,
                self.metrics.messages_per_second,
                self.metrics.current_pickup_timestamp,
                self.metrics.current_pickup_zone,
                self.metrics.completion_status,
            )

    def _install_signal_handlers(self) -> tuple[Any, Any] | None:
        if threading.current_thread() is not threading.main_thread():
            return None
        prev_sigint = signal.getsignal(signal.SIGINT)
        prev_sigterm = signal.getsignal(signal.SIGTERM)

        def _handle_signal(signum: int, _frame: Any) -> None:
            logger.info("Received signal %s; initiating graceful shutdown...", signum)
            self.request_stop()

        signal.signal(signal.SIGINT, _handle_signal)
        signal.signal(signal.SIGTERM, _handle_signal)
        return prev_sigint, prev_sigterm

    def _restore_signal_handlers(self, previous: tuple[Any, Any] | None) -> None:
        if previous is None or threading.current_thread() is not threading.main_thread():
            return
        prev_sigint, prev_sigterm = previous
        signal.signal(signal.SIGINT, prev_sigint)
        signal.signal(signal.SIGTERM, prev_sigterm)

    def run(self) -> ReplayMetrics:
        """Execute chronological replay from Parquet into Kafka and return final metrics."""
        if not self.config.input_parquet_path.is_file():
            raise FileNotFoundError(
                f"Cleaned Parquet dataset not found: {self.config.input_parquet_path}"
            )

        start_ts = self.config.parsed_start_timestamp
        end_ts = self.config.parsed_end_timestamp

        total_available, is_sorted = _scan_parquet_stream_plan(
            parquet_path=self.config.input_parquet_path,
            start_ts=start_ts,
            end_ts=end_ts,
            read_batch_size=self.config.read_batch_size,
        )
        self.metrics.total_records_available = total_available

        resume_offset = self._load_resume_offset()
        if total_available == 0 or resume_offset >= total_available or self.config.max_records == 0:
            self.metrics.completion_status = "completed_empty"
            logger.info(
                "No records to replay (total_available=%d, resume_offset=%d, max_records=%s).",
                total_available,
                resume_offset,
                self.config.max_records,
            )
            return self.metrics

        self.metrics.completion_status = "running"
        wall_start = time.monotonic()
        last_progress_time = wall_start
        prev_pickup_ts: pd.Timestamp | None = None
        global_index = 0
        sent_in_run = 0
        previous_handlers = self._install_signal_handlers()

        try:
            for batch_df in iter_chronological_batches(
                parquet_path=self.config.input_parquet_path,
                start_ts=start_ts,
                end_ts=end_ts,
                read_batch_size=self.config.read_batch_size,
                is_already_sorted=is_sorted,
            ):
                if self._stop_event.is_set():
                    break

                batch_len = len(batch_df)
                if global_index + batch_len <= resume_offset:
                    global_index += batch_len
                    continue

                start_pos = max(0, resume_offset - global_index)
                if start_pos > 0:
                    batch_df = batch_df.iloc[start_pos:]
                    global_index += start_pos

                for row in batch_df.to_dict(orient="records"):
                    if self._stop_event.is_set():
                        break
                    if self.config.max_records is not None and sent_in_run >= self.config.max_records:
                        break

                    curr_ts = pd.Timestamp(row["tpep_pickup_datetime"])
                    delay = calculate_simulated_delay(
                        previous_pickup_ts=prev_pickup_ts,
                        current_pickup_ts=curr_ts,
                        replay_speed=self.config.replay_speed,
                    )
                    if delay > 0 and not self._wait_delay(delay):
                        break

                    key_bytes, value_bytes, event_dict = serialize_trip_event(
                        row=row,
                        record_index=global_index,
                    )

                    pu_id = event_dict["PULocationID"]
                    zone_desc = self._zone_names.get(pu_id, "Unknown")
                    self.metrics.current_pickup_timestamp = event_dict["tpep_pickup_datetime"]
                    self.metrics.current_pickup_zone = f"{zone_desc} [{pu_id}]"

                    self._send_with_backpressure(key_bytes=key_bytes, value_bytes=value_bytes)

                    self.metrics.records_attempted += 1
                    sent_in_run += 1
                    global_index += 1
                    self.metrics.last_record_offset = global_index
                    prev_pickup_ts = curr_ts

                    if sent_in_run % self.config.flush_interval == 0:
                        self._kafka_producer.flush(timeout=self.config.flush_timeout_seconds)
                        self._save_checkpoint(global_index)

                    now = time.monotonic()
                    if (
                        sent_in_run % self.config.progress_interval_records == 0
                        or (now - last_progress_time) >= self.config.progress_interval_seconds
                    ):
                        self._log_progress(wall_start)
                        last_progress_time = now

                if self._stop_event.is_set() or (
                    self.config.max_records is not None and sent_in_run >= self.config.max_records
                ):
                    break

            self._kafka_producer.flush(timeout=self.config.flush_timeout_seconds)

            if self._stop_event.is_set():
                self.metrics.completion_status = "interrupted"
            elif self.metrics.failed_deliveries > 0 and self.metrics.records_sent == 0:
                self.metrics.completion_status = "failed"
            else:
                self.metrics.completion_status = "completed"

            self._save_checkpoint(global_index)
            self._log_progress(wall_start, force=True)
            return self.metrics
        except Exception:
            self.metrics.completion_status = "failed"
            self._save_checkpoint(global_index)
            logger.exception("Fatal error during Kafka replay producer execution.")
            raise
        finally:
            self._restore_signal_handlers(previous_handlers)
            if self._owns_client:
                self._kafka_producer.close(timeout=self.config.flush_timeout_seconds)


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="P-13 Phase 2: Accelerated chronological Kafka producer for NYC Yellow Taxi trips."
    )
    parser.add_argument("--bootstrap-servers", default="localhost:9092", help="Kafka bootstrap servers.")
    parser.add_argument("--topic", default="taxi-trips", help="Target Kafka topic name.")
    parser.add_argument("--input", type=Path, default=None, help="Path to cleaned Parquet dataset.")
    parser.add_argument("--replay-speed", type=float, default=60.0, help="Replay acceleration factor (> 0).")
    parser.add_argument("--batch-size", type=int, default=50_000, help="Parquet streaming read batch size.")
    parser.add_argument("--kafka-batch-size", type=int, default=65536, help="Kafka producer batch size in bytes.")
    parser.add_argument("--flush-interval", type=int, default=1_000, help="Messages between Kafka flushes & checkpoints.")
    parser.add_argument("--start-time", default=None, help="Inclusive start pickup timestamp (ISO-8601).")
    parser.add_argument("--end-time", default=None, help="Inclusive end pickup timestamp (ISO-8601).")
    parser.add_argument("--max-records", type=int, default=None, help="Maximum number of records to send.")
    parser.add_argument("--start-offset", type=int, default=0, help="Explicit zero-based filtered record offset.")
    parser.add_argument("--resume", action="store_true", help="Resume from saved checkpoint if compatible.")
    parser.add_argument("--checkpoint-file", type=Path, default=None, help="Custom checkpoint JSON path.")
    return parser


def main(argv: list[str] | None = None) -> int:
    configure_logging()
    args = build_arg_parser().parse_args(argv)

    config_kwargs: dict[str, Any] = {
        "bootstrap_servers": args.bootstrap_servers,
        "topic": args.topic,
        "replay_speed": args.replay_speed,
        "read_batch_size": args.batch_size,
        "kafka_batch_size": args.kafka_batch_size,
        "flush_interval": args.flush_interval,
        "start_timestamp": args.start_time,
        "end_timestamp": args.end_time,
        "max_records": args.max_records,
        "start_offset": args.start_offset,
        "resume_from_checkpoint": args.resume,
    }
    if args.input is not None:
        config_kwargs["input_parquet_path"] = args.input
    if args.checkpoint_file is not None:
        config_kwargs["checkpoint_path"] = args.checkpoint_file

    config = ReplayConfig(**config_kwargs)
    producer = TaxiTripReplayProducer(config=config)
    metrics = producer.run()
    return 0 if metrics.completion_status in {"completed", "completed_empty", "interrupted"} else 1


if __name__ == "__main__":
    sys.exit(main())
