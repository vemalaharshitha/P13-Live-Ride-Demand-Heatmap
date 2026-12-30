"""Apache Kafka streaming consumer for 5-minute NYC taxi demand aggregation (Phase 3)."""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import sys
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

from kafka import KafkaConsumer
from kafka.errors import KafkaError

from config.settings import configure_logging
from consumer.consumer_config import ConsumerConfig
from consumer.event_validator import EventValidator
from consumer.window_aggregator import WindowedDemandAggregator
from elastic.es_config import ElasticConfig
from elastic.es_indexer import ElasticsearchIndexer

logger = logging.getLogger(__name__)


class KafkaConsumerProtocol(Protocol):
    """Minimal Kafka consumer interface for dependency injection and mocking."""

    def subscribe(self, topics: list[str] | tuple[str, ...]) -> None: ...

    def poll(
        self,
        timeout_ms: int = 0,
        max_records: int | None = None,
    ) -> dict[Any, list[Any]]: ...

    def commit(self) -> None: ...

    def close(self, autocommit: bool = True) -> None: ...


@dataclass
class ConsumerMetrics:
    """Operational summary for the Phase 3 Kafka streaming consumer."""

    messages_consumed: int = 0
    valid_events: int = 0
    rejected_events: int = 0
    duplicate_events: int = 0
    late_events_dropped: int = 0
    late_events_side_output: int = 0
    late_events_accepted: int = 0
    windows_emitted: int = 0
    high_demand_windows: int = 0
    es_documents_indexed: int = 0
    offset_commits: int = 0
    completion_status: str = "initialized"

    def to_dict(self) -> dict[str, Any]:
        return {
            "messages_consumed": self.messages_consumed,
            "valid_events": self.valid_events,
            "rejected_events": self.rejected_events,
            "duplicate_events": self.duplicate_events,
            "late_events_dropped": self.late_events_dropped,
            "late_events_side_output": self.late_events_side_output,
            "late_events_accepted": self.late_events_accepted,
            "windows_emitted": self.windows_emitted,
            "high_demand_windows": self.high_demand_windows,
            "es_documents_indexed": self.es_documents_indexed,
            "offset_commits": self.offset_commits,
            "completion_status": self.completion_status,
        }


class TaxiDemandKafkaConsumer:
    """Consumes taxi trip JSON events, validates them, and computes 5-min zone demand."""

    def __init__(
        self,
        config: ConsumerConfig,
        kafka_consumer: KafkaConsumerProtocol | None = None,
        validator: EventValidator | None = None,
        aggregator: WindowedDemandAggregator | None = None,
        es_indexer: ElasticsearchIndexer | None = None,
    ) -> None:
        self.config = config
        self._owns_client = kafka_consumer is None
        self._kafka_consumer: KafkaConsumerProtocol = (
            kafka_consumer
            if kafka_consumer is not None
            else KafkaConsumer(**config.to_kafka_consumer_config())
        )
        self.validator = (
            validator
            if validator is not None
            else EventValidator(zone_csv_path=config.zone_lookup_path)
        )
        self.aggregator = (
            aggregator
            if aggregator is not None
            else WindowedDemandAggregator(
                window_size_minutes=config.window_size_minutes,
                allowed_lateness_seconds=config.allowed_lateness_seconds,
                late_event_policy=config.late_event_policy,
                high_demand_threshold=config.high_demand_threshold,
                dedup_cache_size=config.dedup_cache_size,
                zone_csv_path=config.zone_lookup_path,
                zone_geojson_path=config.zone_geojson_path,
            )
        )
        self._owns_es_indexer = es_indexer is None and config.enable_elasticsearch
        if es_indexer is not None:
            self.es_indexer: ElasticsearchIndexer | None = es_indexer
        elif config.enable_elasticsearch:
            self.es_indexer = ElasticsearchIndexer(
                ElasticConfig(
                    es_url=config.elasticsearch_url,
                    demand_index_name=config.elasticsearch_index,
                )
            )
        else:
            self.es_indexer = None
        self._stop_event = threading.Event()
        self.emitted_windows: list[dict[str, Any]] = []
        self.metrics = ConsumerMetrics()

    def request_stop(self) -> None:
        """Signal the consumer loop to stop gracefully and flush open windows."""
        logger.info("Graceful shutdown requested for Kafka consumer...")
        self._stop_event.set()

    def _install_signal_handlers(self) -> tuple[Any, Any] | None:
        if threading.current_thread() is not threading.main_thread():
            return None
        prev_sigint = signal.getsignal(signal.SIGINT)
        prev_sigterm = signal.getsignal(signal.SIGTERM)

        def _handle_signal(signum: int, _frame: Any) -> None:
            logger.info("Received signal %s; shutting down consumer gracefully...", signum)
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

    def _write_emitted_windows(self, docs: list[dict[str, Any]], refresh_es: bool = False) -> None:
        if not docs:
            return
        self.emitted_windows.extend(docs)
        if self.config.output_path is not None:
            self.config.output_path.parent.mkdir(parents=True, exist_ok=True)
            with open(self.config.output_path, "a", encoding="utf-8") as fh:
                for doc in docs:
                    fh.write(json.dumps(doc, separators=(",", ":")) + "\n")
        if self.es_indexer is not None:
            indexed = self.es_indexer.index_windows(docs, refresh=refresh_es)
            self.metrics.es_documents_indexed += indexed

    def _restore_state_checkpoint(self) -> None:
        if not self.config.resume_state or self.config.state_checkpoint_path is None:
            return
        if not self.config.state_checkpoint_path.is_file():
            logger.info(
                "No existing consumer state checkpoint at %s; starting fresh.",
                self.config.state_checkpoint_path,
            )
            return
        state = json.loads(self.config.state_checkpoint_path.read_text(encoding="utf-8"))
        self.aggregator.restore_state(state)

    def _save_state_checkpoint(self) -> None:
        if self.config.state_checkpoint_path is None:
            return
        self.config.state_checkpoint_path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = self.config.state_checkpoint_path.with_suffix(".tmp")
        tmp_path.write_text(
            json.dumps(self.aggregator.export_state(), separators=(",", ":")),
            encoding="utf-8",
        )
        os.replace(tmp_path, self.config.state_checkpoint_path)

    def _sync_metrics(self) -> None:
        v_stats = self.validator.tracker
        a_stats = self.aggregator.stats
        self.metrics.messages_consumed = v_stats.total_received
        self.metrics.valid_events = v_stats.accepted
        self.metrics.rejected_events = v_stats.rejected
        self.metrics.duplicate_events = a_stats.duplicate_events_skipped
        self.metrics.late_events_dropped = a_stats.late_events_dropped
        self.metrics.late_events_side_output = a_stats.late_events_side_output
        self.metrics.late_events_accepted = a_stats.late_events_accepted
        self.metrics.windows_emitted = a_stats.windows_emitted
        self.metrics.high_demand_windows = a_stats.high_demand_windows_emitted

    def _recover_closed_selector_fds(self) -> bool:
        """Recover from a Windows kafka-python-ng race where a closed socket (-1) stays in selector."""
        client = getattr(self._kafka_consumer, "_client", None)
        selector = getattr(client, "_selector", None)
        if selector is None:
            return False
        removed = False
        for key in list(selector.get_map().values()):
            try:
                if hasattr(key.fileobj, "fileno") and key.fileobj.fileno() < 0:
                    selector.unregister(key.fd)
                    removed = True
            except (OSError, ValueError, KeyError):
                try:
                    selector.unregister(key.fd)
                    removed = True
                except Exception:
                    pass
        return removed

    def _poll_safely(self, poll_limit: int) -> dict[Any, list[Any]]:
        """Poll Kafka with recovery for transient Windows selector fd=-1 race conditions."""
        for attempt in range(5):
            try:
                return self._kafka_consumer.poll(
                    timeout_ms=self.config.poll_timeout_ms,
                    max_records=poll_limit,
                )
            except ValueError as exc:
                if "Invalid file descriptor" in str(exc):
                    removed = self._recover_closed_selector_fds()
                    logger.debug(
                        "Recovered from transient Kafka selector fd=-1 error (removed=%s, attempt %d/5).",
                        removed,
                        attempt + 1,
                    )
                    time.sleep(0.01)
                    continue
                raise
        return {}

    def _commit_offsets_safely(self) -> None:
        if self.config.enable_auto_commit:
            return
        try:
            self._kafka_consumer.commit()
            self.metrics.offset_commits += 1
        except KafkaError as exc:
            logger.error("Kafka offset commit failed: %s", exc)
            raise

    def _log_progress(self, force: bool = False) -> None:
        self._sync_metrics()
        prefix = "Final Consumer Summary" if force else "Consumer Progress"
        logger.info(
            "%s | consumed=%d | valid=%d | rejected=%d | duplicates=%d | late_dropped=%d | windows_emitted=%d | high_demand=%d | es_indexed=%d | commits=%d | status=%s",
            prefix,
            self.metrics.messages_consumed,
            self.metrics.valid_events,
            self.metrics.rejected_events,
            self.metrics.duplicate_events,
            self.metrics.late_events_dropped,
            self.metrics.windows_emitted,
            self.metrics.high_demand_windows,
            self.metrics.es_documents_indexed,
            self.metrics.offset_commits,
            self.metrics.completion_status,
        )

    def run(self) -> ConsumerMetrics:
        """Subscribe to Kafka topic, validate events, aggregate 5-minute windows, and commit safely."""
        self.metrics.completion_status = "running"
        self._restore_state_checkpoint()
        if self.es_indexer is not None:
            self.es_indexer.ensure_demand_index()
        self._kafka_consumer.subscribe([self.config.topic])
        logger.info(
            "Subscribed to topic=%s | group_id=%s | bootstrap=%s | window=%dmin | lateness=%ds | policy=%s | high_demand_threshold=%d",
            self.config.topic,
            self.config.group_id,
            self.config.bootstrap_servers,
            self.config.window_size_minutes,
            self.config.allowed_lateness_seconds,
            self.config.late_event_policy,
            self.config.high_demand_threshold,
        )

        previous_handlers = self._install_signal_handlers()
        last_progress_time = time.monotonic()
        last_message_time = time.monotonic()

        try:
            while not self._stop_event.is_set():
                if (
                    self.config.max_messages is not None
                    and self.validator.tracker.total_received >= self.config.max_messages
                ):
                    break

                remaining_limit = (
                    self.config.max_messages - self.validator.tracker.total_received
                    if self.config.max_messages is not None
                    else self.config.max_poll_records
                )
                poll_limit = min(self.config.max_poll_records, max(1, remaining_limit))

                polled = self._poll_safely(poll_limit)

                records_in_poll = [rec for recs in polled.values() for rec in recs]
                if not records_in_poll:
                    if (
                        self.config.idle_timeout_seconds is not None
                        and (time.monotonic() - last_message_time)
                        >= self.config.idle_timeout_seconds
                    ):
                        logger.info(
                            "Idle timeout (%.1fs) reached with no new messages; stopping cleanly.",
                            self.config.idle_timeout_seconds,
                        )
                        break
                    continue

                last_message_time = time.monotonic()
                batch_emitted: list[dict[str, Any]] = []

                for record in records_in_poll:
                    if self._stop_event.is_set():
                        break
                    if (
                        self.config.max_messages is not None
                        and self.validator.tracker.total_received >= self.config.max_messages
                    ):
                        break

                    result = self.validator.validate_raw(record.value)
                    if not result.is_valid or result.event is None:
                        logger.warning(
                            "Rejected invalid message | topic=%s | partition=%s | offset=%s | reason=%s",
                            getattr(record, "topic", self.config.topic),
                            getattr(record, "partition", "?"),
                            getattr(record, "offset", "?"),
                            result.rejection_reason,
                        )
                        continue

                    emitted = self.aggregator.process_event(result.event)
                    if emitted:
                        batch_emitted.extend(emitted)

                # Persist newly closed windows and open-window state BEFORE committing Kafka offsets.
                # If no state checkpoint file is configured and open windows remain in memory,
                # defer the Kafka offset commit until flush_all() persists those windows.
                if batch_emitted:
                    self._write_emitted_windows(batch_emitted)
                self._save_state_checkpoint()
                if self.config.state_checkpoint_path is not None or not self.aggregator._open_windows:
                    self._commit_offsets_safely()

                now = time.monotonic()
                if (
                    self.validator.tracker.total_received % self.config.progress_interval_messages
                    == 0
                    or (now - last_progress_time) >= self.config.progress_interval_seconds
                ):
                    self._log_progress(force=False)
                    last_progress_time = now

            # Flush any remaining open windows on shutdown or bounded completion unless
            # configured to preserve open windows in a state checkpoint across restarts.
            final_windows: list = []
            if self.config.flush_on_exit and not (
                self._stop_event.is_set() and self.config.state_checkpoint_path is not None
            ):
                final_windows = self.aggregator.flush_all()
                if final_windows:
                    self._write_emitted_windows(final_windows, refresh_es=True)
            self._save_state_checkpoint()
            if self.config.state_checkpoint_path is not None or final_windows:
                self._commit_offsets_safely()

            self.metrics.completion_status = (
                "interrupted" if self._stop_event.is_set() else "completed"
            )
            self._log_progress(force=True)
            return self.metrics
        except Exception:
            self.metrics.completion_status = "failed"
            self._sync_metrics()
            logger.exception("Fatal error in Phase 3 Kafka streaming consumer.")
            raise
        finally:
            self._restore_signal_handlers(previous_handlers)
            self._kafka_consumer.close(autocommit=False)
            if self._owns_es_indexer and self.es_indexer is not None:
                self.es_indexer.close()


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="P-13 Phase 3: Kafka streaming consumer & 5-minute demand aggregator."
    )
    parser.add_argument("--bootstrap-servers", default="localhost:9092", help="Kafka bootstrap servers.")
    parser.add_argument("--topic", default="taxi-trips", help="Kafka topic to consume.")
    parser.add_argument("--group-id", default="p13-demand-aggregator", help="Kafka consumer group ID.")
    parser.add_argument(
        "--auto-offset-reset",
        choices=("earliest", "latest"),
        default="earliest",
        help="Offset reset policy when no committed offset exists.",
    )
    parser.add_argument("--window-minutes", type=int, default=5, help="Tumbling window size in minutes.")
    parser.add_argument(
        "--allowed-lateness-seconds",
        type=int,
        default=60,
        help="Watermark grace period in seconds before closing windows.",
    )
    parser.add_argument(
        "--late-event-policy",
        choices=("drop", "side_output", "accept_update"),
        default="drop",
        help="Policy for events arriving after window watermark closes.",
    )
    parser.add_argument(
        "--high-demand-threshold",
        type=int,
        default=10,
        help="Minimum pickups per zone per window to flag high demand.",
    )
    parser.add_argument("--max-messages", type=int, default=None, help="Optional cap on consumed messages.")
    parser.add_argument(
        "--idle-timeout-seconds",
        type=float,
        default=None,
        help="Exit cleanly after N seconds without new messages.",
    )
    parser.add_argument(
        "--output-path",
        type=Path,
        default=None,
        help="JSONL path for emitted window documents (pass 'none' to disable file output).",
    )
    parser.add_argument(
        "--enable-elasticsearch",
        action="store_true",
        help="Index completed 5-minute window documents into Elasticsearch.",
    )
    parser.add_argument(
        "--es-url",
        default=None,
        help="Elasticsearch HTTP URL (default: ELASTICSEARCH_URL env or http://localhost:9200).",
    )
    parser.add_argument(
        "--es-index",
        default=None,
        help="Target Elasticsearch index name (default: ES_DEMAND_INDEX env or taxi-demand-windows).",
    )
    parser.add_argument(
        "--state-file",
        type=Path,
        default=None,
        help="Path to JSON file for persisting open-window aggregation state across restarts.",
    )
    parser.add_argument(
        "--resume-state",
        action="store_true",
        help="Restore open-window aggregation state from --state-file on startup.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    configure_logging()
    args = build_arg_parser().parse_args(argv)

    kwargs: dict[str, Any] = {
        "bootstrap_servers": args.bootstrap_servers,
        "topic": args.topic,
        "group_id": args.group_id,
        "auto_offset_reset": args.auto_offset_reset,
        "window_size_minutes": args.window_minutes,
        "allowed_lateness_seconds": args.allowed_lateness_seconds,
        "late_event_policy": args.late_event_policy,
        "high_demand_threshold": args.high_demand_threshold,
        "max_messages": args.max_messages,
        "idle_timeout_seconds": args.idle_timeout_seconds,
        "resume_state": args.resume_state,
    }
    if args.enable_elasticsearch:
        kwargs["enable_elasticsearch"] = True
    if args.es_url is not None:
        kwargs["elasticsearch_url"] = args.es_url
    if args.es_index is not None:
        kwargs["elasticsearch_index"] = args.es_index
    if args.state_file is not None:
        kwargs["state_checkpoint_path"] = args.state_file
    if args.output_path is not None:
        kwargs["output_path"] = None if str(args.output_path).lower() == "none" else args.output_path

    config = ConsumerConfig(**kwargs)
    consumer = TaxiDemandKafkaConsumer(config=config)
    metrics = consumer.run()
    return 0 if metrics.completion_status in {"completed", "interrupted"} else 1


if __name__ == "__main__":
    sys.exit(main())
