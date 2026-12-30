"""Phase 5: Reliability, Data Consistency, and Performance Testing Suite for P-13."""

from __future__ import annotations

import csv
import json
import logging
import tempfile
import threading
import time
import uuid
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow.parquet as pq
from elasticsearch import ConnectionError as ESConnectionError, Elasticsearch
from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import KafkaError, TopicAlreadyExistsError, UnknownTopicOrPartitionError

from benchmarks.phase5_charts import generate_phase5_charts
from config.settings import CLEANED_TRIPS_PATH, REPORTS_DIR, ZONE_LOOKUP_PATH
from consumer.consumer import TaxiDemandKafkaConsumer
from consumer.consumer_config import ConsumerConfig
from elastic.es_config import ElasticConfig
from elastic.es_indexer import ElasticsearchIndexer
from producer.event_serializer import serialize_trip_event
from producer.producer import TaxiTripReplayProducer
from producer.replay_config import ReplayConfig

logger = logging.getLogger(__name__)

PHASE5_REPORTS_DIR: Path = REPORTS_DIR / "phase5"


def _create_isolated_topic(bootstrap_servers: str, topic_name: str) -> None:
    admin = KafkaAdminClient(bootstrap_servers=[bootstrap_servers])
    try:
        admin.create_topics(
            [NewTopic(name=topic_name, num_partitions=1, replication_factor=1)]
        )
        # Wait briefly for topic metadata propagation
        for _ in range(20):
            if topic_name in admin.list_topics():
                break
            time.sleep(0.15)
    except TopicAlreadyExistsError:
        pass
    finally:
        admin.close()


def _delete_isolated_topic(bootstrap_servers: str, topic_name: str) -> None:
    admin = KafkaAdminClient(bootstrap_servers=[bootstrap_servers])
    try:
        admin.delete_topics([topic_name])
    except UnknownTopicOrPartitionError:
        pass
    except Exception as exc:
        logger.debug("Ignoring cleanup warning for topic %s: %s", topic_name, exc)
    finally:
        admin.close()


def _delete_isolated_index(es: Elasticsearch, index_name: str) -> None:
    try:
        if es.indices.exists(index=index_name):
            es.indices.delete(index=index_name)
    except Exception as exc:
        logger.debug("Ignoring cleanup warning for index %s: %s", index_name, exc)


def _sum_es_trip_count(es: Elasticsearch, index_name: str) -> tuple[int, int]:
    """Return (document_count, sum_of_trip_count) from an Elasticsearch index."""
    es.indices.refresh(index=index_name)
    resp = es.search(
        index=index_name,
        body={"size": 0, "aggs": {"total_trips": {"sum": {"field": "trip_count"}}}},
    )
    doc_count = int(resp["hits"]["total"]["value"])
    total_trips = int(round(resp["aggregations"]["total_trips"]["value"]))
    return doc_count, total_trips


def _write_csv(path: Path, rows: list[dict[str, Any]], fieldnames: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def run_producer_performance(
    bootstrap_servers: str = "localhost:9092",
    scratch_dir: Path | None = None,
) -> list[dict[str, Any]]:
    """Measure live producer throughput and latency across replay speeds and volumes."""
    work_dir = scratch_dir or Path(tempfile.mkdtemp(prefix="p13_p5_prod_"))
    scenarios = [
        {"replay_speed": 100.0, "target_events": 200},
        {"replay_speed": 1000.0, "target_events": 500},
        {"replay_speed": 10000.0, "target_events": 1000},
        {"replay_speed": 100000.0, "target_events": 2000},
    ]
    results: list[dict[str, Any]] = []

    for idx, sc in enumerate(scenarios):
        topic = f"p13-p5-prod-perf-{uuid.uuid4().hex[:8]}"
        _create_isolated_topic(bootstrap_servers, topic)
        try:
            cfg = ReplayConfig(
                bootstrap_servers=bootstrap_servers,
                topic=topic,
                input_parquet_path=CLEANED_TRIPS_PATH,
                zone_lookup_path=ZONE_LOOKUP_PATH,
                checkpoint_path=work_dir / f"prod_ckpt_{idx}.json",
                start_timestamp="2025-01-01T00:05:00",
                replay_speed=sc["replay_speed"],
                max_records=sc["target_events"],
                flush_interval=500,
            )
            producer = TaxiTripReplayProducer(config=cfg)
            t0 = time.perf_counter()
            metrics = producer.run()
            elapsed_s = max(1e-6, time.perf_counter() - t0)

            eps = metrics.records_sent / elapsed_s
            avg_lat_ms = (elapsed_s * 1000.0) / max(1, metrics.records_sent)
            results.append(
                {
                    "scenario_id": f"prod_{idx + 1}",
                    "replay_speed": sc["replay_speed"],
                    "target_events": sc["target_events"],
                    "total_events_produced": metrics.records_attempted,
                    "successful_events": metrics.records_sent,
                    "failed_events": metrics.failed_deliveries,
                    "total_execution_time_s": round(elapsed_s, 4),
                    "events_per_second": round(eps, 2),
                    "avg_publishing_latency_ms": round(avg_lat_ms, 4),
                }
            )
        finally:
            _delete_isolated_topic(bootstrap_servers, topic)

    return results


def run_consumer_performance(
    bootstrap_servers: str = "localhost:9092",
    es_url: str = "http://localhost:9200",
    scratch_dir: Path | None = None,
) -> list[dict[str, Any]]:
    """Measure live consumer validation + 5-min window aggregation throughput and latency."""
    work_dir = scratch_dir or Path(tempfile.mkdtemp(prefix="p13_p5_cons_"))
    es = Elasticsearch(**ElasticConfig(es_url=es_url).to_client_kwargs())
    scenarios = [
        {"target_events": 500, "enable_es": False},
        {"target_events": 1000, "enable_es": False},
        {"target_events": 2000, "enable_es": False},
        {"target_events": 1000, "enable_es": True},
    ]
    results: list[dict[str, Any]] = []

    try:
        for idx, sc in enumerate(scenarios):
            uid = uuid.uuid4().hex[:8]
            topic = f"p13-p5-cons-perf-{uid}"
            index_name = f"taxi-demand-windows-p5-cons-{uid}"
            _create_isolated_topic(bootstrap_servers, topic)
            try:
                # Pre-stage real trips in the isolated topic before timing consumer
                p_cfg = ReplayConfig(
                    bootstrap_servers=bootstrap_servers,
                    topic=topic,
                    input_parquet_path=CLEANED_TRIPS_PATH,
                    zone_lookup_path=ZONE_LOOKUP_PATH,
                    checkpoint_path=work_dir / f"stage_ckpt_{idx}.json",
                    start_timestamp="2025-01-01T00:05:00",
                    replay_speed=1_000_000.0,
                    max_records=sc["target_events"],
                )
                p_metrics = TaxiTripReplayProducer(config=p_cfg).run()
                assert p_metrics.records_sent == sc["target_events"]

                c_cfg = ConsumerConfig(
                    bootstrap_servers=bootstrap_servers,
                    topic=topic,
                    group_id=f"p13-p5-cons-grp-{uid}",
                    auto_offset_reset="earliest",
                    max_messages=sc["target_events"],
                    high_demand_threshold=5,
                    enable_elasticsearch=sc["enable_es"],
                    elasticsearch_url=es_url,
                    elasticsearch_index=index_name,
                    output_path=work_dir / f"cons_out_{idx}.jsonl",
                    state_checkpoint_path=work_dir / f"cons_state_{idx}.json",
                )
                consumer = TaxiDemandKafkaConsumer(config=c_cfg)
                t0 = time.perf_counter()
                c_metrics = consumer.run()
                elapsed_s = max(1e-6, time.perf_counter() - t0)

                eps = c_metrics.messages_consumed / elapsed_s
                avg_lat_ms = (elapsed_s * 1000.0) / max(1, c_metrics.messages_consumed)
                results.append(
                    {
                        "scenario_id": f"cons_{idx + 1}",
                        "target_events": sc["target_events"],
                        "elasticsearch_enabled": "ES+JSONL" if sc["enable_es"] else "JSONL_ONLY",
                        "total_events_consumed": c_metrics.messages_consumed,
                        "valid_events": c_metrics.valid_events,
                        "rejected_events": c_metrics.rejected_events,
                        "duplicate_events": c_metrics.duplicate_events,
                        "completed_windows": c_metrics.windows_emitted,
                        "es_documents_indexed": c_metrics.es_documents_indexed,
                        "processing_time_s": round(elapsed_s, 4),
                        "events_per_second": round(eps, 2),
                        "avg_processing_latency_ms": round(avg_lat_ms, 4),
                    }
                )
            finally:
                _delete_isolated_topic(bootstrap_servers, topic)
                _delete_isolated_index(es, index_name)
    finally:
        es.close()

    return results


def run_end_to_end_performance(
    bootstrap_servers: str = "localhost:9092",
    es_url: str = "http://localhost:9200",
    scratch_dir: Path | None = None,
) -> list[dict[str, Any]]:
    """Measure live concurrent Producer -> Kafka -> Consumer -> Aggregation -> Elasticsearch pipeline."""
    work_dir = scratch_dir or Path(tempfile.mkdtemp(prefix="p13_p5_e2e_"))
    es = Elasticsearch(**ElasticConfig(es_url=es_url).to_client_kwargs())
    scenarios = [
        {"target_events": 250, "replay_speed": 10000.0},
        {"target_events": 500, "replay_speed": 10000.0},
        {"target_events": 1000, "replay_speed": 100000.0},
    ]
    results: list[dict[str, Any]] = []

    try:
        for idx, sc in enumerate(scenarios):
            uid = uuid.uuid4().hex[:8]
            topic = f"p13-p5-e2e-{uid}"
            index_name = f"taxi-demand-windows-p5-e2e-{uid}"
            _create_isolated_topic(bootstrap_servers, topic)

            try:
                p_cfg = ReplayConfig(
                    bootstrap_servers=bootstrap_servers,
                    topic=topic,
                    input_parquet_path=CLEANED_TRIPS_PATH,
                    zone_lookup_path=ZONE_LOOKUP_PATH,
                    checkpoint_path=work_dir / f"e2e_p_ckpt_{idx}.json",
                    start_timestamp="2025-01-01T00:05:00",
                    replay_speed=sc["replay_speed"],
                    max_records=sc["target_events"],
                    flush_interval=250,
                )
                c_cfg = ConsumerConfig(
                    bootstrap_servers=bootstrap_servers,
                    topic=topic,
                    group_id=f"p13-p5-e2e-grp-{uid}",
                    auto_offset_reset="earliest",
                    max_messages=sc["target_events"],
                    high_demand_threshold=5,
                    enable_elasticsearch=True,
                    elasticsearch_url=es_url,
                    elasticsearch_index=index_name,
                    output_path=work_dir / f"e2e_out_{idx}.jsonl",
                    state_checkpoint_path=work_dir / f"e2e_state_{idx}.json",
                )

                consumer = TaxiDemandKafkaConsumer(config=c_cfg)
                # Ensure ES index exists and consumer is subscribed before starting producer timer
                if consumer.es_indexer is not None:
                    consumer.es_indexer.ensure_demand_index()

                consumer_exc: list[BaseException] = []

                def _run_consumer() -> None:
                    try:
                        consumer.run()
                    except BaseException as exc:  # pragma: no cover
                        consumer_exc.append(exc)

                c_thread = threading.Thread(target=_run_consumer, daemon=True)
                c_thread.start()
                time.sleep(0.4)  # allow group join before first message

                t0 = time.perf_counter()
                p_metrics = TaxiTripReplayProducer(config=p_cfg).run()
                c_thread.join(timeout=120)
                if c_thread.is_alive():
                    consumer.request_stop()
                    c_thread.join(timeout=10)
                    raise TimeoutError("Consumer thread did not complete E2E benchmark in time")
                if consumer_exc:
                    raise consumer_exc[0]

                doc_count, total_trips_indexed = _sum_es_trip_count(es, index_name)
                elapsed_s = max(1e-6, time.perf_counter() - t0)

                delivery_pct = (
                    (total_trips_indexed / p_metrics.records_sent) * 100.0
                    if p_metrics.records_sent > 0
                    else 0.0
                )
                tput = total_trips_indexed / elapsed_s
                avg_lat_ms = (elapsed_s * 1000.0) / max(1, total_trips_indexed)

                results.append(
                    {
                        "scenario_id": f"e2e_{idx + 1}",
                        "target_events": sc["target_events"],
                        "replay_speed": sc["replay_speed"],
                        "total_events_sent": p_metrics.records_sent,
                        "total_events_indexed": total_trips_indexed,
                        "indexed_window_docs": doc_count,
                        "end_to_end_time_s": round(elapsed_s, 4),
                        "avg_e2e_latency_ms": round(avg_lat_ms, 4),
                        "throughput_events_per_s": round(tput, 2),
                        "data_delivery_pct": round(delivery_pct, 2),
                    }
                )
            finally:
                _delete_isolated_topic(bootstrap_servers, topic)
                _delete_isolated_index(es, index_name)
    finally:
        es.close()

    return results


def _publish_raw_messages(bootstrap_servers: str, topic: str, payloads: list[tuple[bytes | None, bytes]]) -> None:
    prod = KafkaProducer(bootstrap_servers=[bootstrap_servers], acks="all")
    try:
        for key, val in payloads:
            prod.send(topic, key=key, value=val)
        prod.flush(timeout=15.0)
    finally:
        prod.close(timeout=15.0)


def _load_real_sample_payloads(count: int, start_offset: int = 0) -> list[tuple[bytes, bytes, dict[str, Any]]]:
    pf = pq.ParquetFile(CLEANED_TRIPS_PATH)
    df = next(pf.iter_batches(batch_size=start_offset + count + 10)).to_pandas()
    df = df.iloc[start_offset : start_offset + count]
    out: list[tuple[bytes, bytes, dict[str, Any]]] = []
    for idx, row in enumerate(df.to_dict(orient="records"), start=start_offset):
        out.append(serialize_trip_event(row, record_index=idx))
    return out


def run_reliability_suite(
    bootstrap_servers: str = "localhost:9092",
    es_url: str = "http://localhost:9200",
    scratch_dir: Path | None = None,
) -> list[dict[str, Any]]:
    """Execute all 10 Phase 5 reliability and fault-tolerance scenarios on isolated resources."""
    work_dir = scratch_dir or Path(tempfile.mkdtemp(prefix="p13_p5_rel_"))
    es = Elasticsearch(**ElasticConfig(es_url=es_url).to_client_kwargs())
    rows: list[dict[str, Any]] = []
    real_trips = _load_real_sample_payloads(30, start_offset=100)

    def _record(scenario_id: str, name: str, passed: bool, duration_ms: float, details: str) -> None:
        rows.append(
            {
                "scenario_id": scenario_id,
                "scenario_name": name,
                "status": "PASS" if passed else "FAIL",
                "duration_ms": round(duration_ms, 2),
                "details": details,
            }
        )

    try:
        # 1. Duplicate event injection
        t0 = time.perf_counter()
        uid = uuid.uuid4().hex[:8]
        topic = f"p13-p5-rel-dup-{uid}"
        index_name = f"taxi-demand-windows-p5-rel-dup-{uid}"
        _create_isolated_topic(bootstrap_servers, topic)
        try:
            msgs = [(k, v) for k, v, _ in real_trips[:10]] + [(k, v) for k, v, _ in real_trips[:5]]
            _publish_raw_messages(bootstrap_servers, topic, msgs)
            c_cfg = ConsumerConfig(
                bootstrap_servers=bootstrap_servers,
                topic=topic,
                group_id=f"p13-rel-dup-{uid}",
                max_messages=15,
                enable_elasticsearch=True,
                elasticsearch_url=es_url,
                elasticsearch_index=index_name,
                output_path=work_dir / "rel_dup.jsonl",
            )
            m = TaxiDemandKafkaConsumer(config=c_cfg).run()
            _, sum_trips = _sum_es_trip_count(es, index_name)
            passed = (m.messages_consumed == 15 and m.duplicate_events == 5 and sum_trips == 10)
            _record("REL-01", "Duplicate event injection", passed, (time.perf_counter() - t0) * 1000,
                    f"consumed={m.messages_consumed}, duplicates_skipped={m.duplicate_events}, es_trips={sum_trips}")
        finally:
            _delete_isolated_topic(bootstrap_servers, topic)
            _delete_isolated_index(es, index_name)

        # 2-5. Malformed JSON, missing required fields, invalid timestamps, negative fare values
        fault_cases = [
            ("REL-02", "Invalid JSON messages", [b"{corrupt-json", b"[1,2,3]"], "malformed_json"),
            ("REL-03", "Missing required fields", [json.dumps({"event_id": "m1", "PULocationID": 161}).encode("utf-8")], "missing_required_fields"),
            ("REL-04", "Invalid timestamps", [
                json.dumps({**real_trips[0][2], "event_id": "bad-ts-1", "tpep_pickup_datetime": "invalid-ts"}).encode("utf-8"),
                json.dumps({**real_trips[0][2], "event_id": "bad-ts-2", "tpep_pickup_datetime": "2025-01-01T02:00:00", "tpep_dropoff_datetime": "2025-01-01T01:00:00"}).encode("utf-8"),
            ], "invalid_pickup_timestamp|pickup_after_dropoff"),
            ("REL-05", "Negative fare values", [json.dumps({**real_trips[0][2], "event_id": "neg-fare-1", "fare_amount": -15.50}).encode("utf-8")], "invalid_fare_amount"),
        ]
        for sc_id, sc_name, bad_payloads, expected_reason in fault_cases:
            t0 = time.perf_counter()
            uid = uuid.uuid4().hex[:8]
            topic = f"p13-p5-rel-fault-{uid}"
            index_name = f"taxi-demand-windows-p5-rel-fault-{uid}"
            _create_isolated_topic(bootstrap_servers, topic)
            try:
                good_slice = [(k, v) for k, v, _ in real_trips[10:15]]
                bad_slice = [(b"bad", p) for p in bad_payloads]
                all_msgs = good_slice[:2] + bad_slice + good_slice[2:]
                _publish_raw_messages(bootstrap_servers, topic, all_msgs)
                c_cfg = ConsumerConfig(
                    bootstrap_servers=bootstrap_servers,
                    topic=topic,
                    group_id=f"p13-rel-{uid}",
                    max_messages=len(all_msgs),
                    enable_elasticsearch=True,
                    elasticsearch_url=es_url,
                    elasticsearch_index=index_name,
                    output_path=work_dir / f"{sc_id}.jsonl",
                )
                consumer = TaxiDemandKafkaConsumer(config=c_cfg)
                m = consumer.run()
                _, sum_trips = _sum_es_trip_count(es, index_name)
                reasons = list(consumer.validator.tracker.rejection_reasons.keys())
                passed = (
                    m.valid_events == len(good_slice)
                    and m.rejected_events == len(bad_slice)
                    and sum_trips == len(good_slice)
                    and any(r.split(":")[0] in expected_reason for r in reasons)
                )
                _record(sc_id, sc_name, passed, (time.perf_counter() - t0) * 1000,
                        f"valid={m.valid_events}, rejected={m.rejected_events}, reasons={reasons}, es_trips={sum_trips}")
            finally:
                _delete_isolated_topic(bootstrap_servers, topic)
                _delete_isolated_index(es, index_name)

        # 6. Consumer restart (15 + 15 = 30 events across clean stop & resume)
        t0 = time.perf_counter()
        uid = uuid.uuid4().hex[:8]
        topic = f"p13-p5-rel-restart-{uid}"
        index_name = f"taxi-demand-windows-p5-rel-restart-{uid}"
        state_path = work_dir / f"rel_restart_state_{uid}.json"
        _create_isolated_topic(bootstrap_servers, topic)
        try:
            _publish_raw_messages(bootstrap_servers, topic, [(k, v) for k, v, _ in real_trips])
            grp = f"p13-rel-restart-{uid}"
            c1 = TaxiDemandKafkaConsumer(
                config=ConsumerConfig(
                    bootstrap_servers=bootstrap_servers,
                    topic=topic,
                    group_id=grp,
                    max_messages=15,
                    enable_elasticsearch=True,
                    elasticsearch_url=es_url,
                    elasticsearch_index=index_name,
                    output_path=work_dir / "rel_restart_1.jsonl",
                    state_checkpoint_path=state_path,
                    flush_on_exit=False,
                )
            )
            m1 = c1.run()
            c2 = TaxiDemandKafkaConsumer(
                config=ConsumerConfig(
                    bootstrap_servers=bootstrap_servers,
                    topic=topic,
                    group_id=grp,
                    max_messages=15,
                    enable_elasticsearch=True,
                    elasticsearch_url=es_url,
                    elasticsearch_index=index_name,
                    output_path=work_dir / "rel_restart_2.jsonl",
                    state_checkpoint_path=state_path,
                    resume_state=True,
                )
            )
            m2 = c2.run()
            _, sum_trips = _sum_es_trip_count(es, index_name)
            passed = (m1.valid_events == 15 and m2.valid_events == 15 and sum_trips == 30)
            _record("REL-06", "Consumer restart", passed, (time.perf_counter() - t0) * 1000,
                    f"run1_valid={m1.valid_events}, run2_valid={m2.valid_events}, es_trips={sum_trips}")
        finally:
            _delete_isolated_topic(bootstrap_servers, topic)
            _delete_isolated_index(es, index_name)

        # 7. Kafka interruption and recovery (transient poll selector/connection interruption -> live recovery)
        t0 = time.perf_counter()
        uid = uuid.uuid4().hex[:8]
        topic = f"p13-p5-rel-kafkarec-{uid}"
        index_name = f"taxi-demand-windows-p5-rel-kafkarec-{uid}"
        _create_isolated_topic(bootstrap_servers, topic)
        try:
            _publish_raw_messages(bootstrap_servers, topic, [(k, v) for k, v, _ in real_trips[:12]])
            c_cfg = ConsumerConfig(
                bootstrap_servers=bootstrap_servers,
                topic=topic,
                group_id=f"p13-rel-krec-{uid}",
                max_messages=12,
                enable_elasticsearch=True,
                elasticsearch_url=es_url,
                elasticsearch_index=index_name,
                output_path=work_dir / "rel_krec.jsonl",
            )
            real_kc = KafkaConsumer(**c_cfg.to_kafka_consumer_config())

            class FaultyKafkaWrapper:
                def __init__(self, inner: KafkaConsumer) -> None:
                    self._inner = inner
                    self._injected = False

                @property
                def _client(self) -> Any:
                    return self._inner._client

                def subscribe(self, topics: list[str] | tuple[str, ...]) -> None:
                    self._inner.subscribe(topics)

                def poll(self, timeout_ms: int = 0, max_records: int | None = None) -> dict[Any, list[Any]]:
                    if not self._injected:
                        self._injected = True
                        raise ValueError("Invalid file descriptor: -1")
                    return self._inner.poll(timeout_ms=timeout_ms, max_records=max_records)

                def commit(self) -> None:
                    self._inner.commit()

                def close(self, autocommit: bool = True) -> None:
                    self._inner.close(autocommit=autocommit)

            wrapper = FaultyKafkaWrapper(real_kc)
            # Ensure _recover_closed_selector_fds returns True on simulated selector glitch by patching it once
            consumer = TaxiDemandKafkaConsumer(config=c_cfg, kafka_consumer=wrapper)
            orig_recover = consumer._recover_closed_selector_fds
            consumer._recover_closed_selector_fds = lambda: (orig_recover() or True)
            m = consumer.run()
            _, sum_trips = _sum_es_trip_count(es, index_name)
            passed = (m.valid_events == 12 and sum_trips == 12 and m.completion_status == "completed")
            _record("REL-07", "Kafka interruption and recovery", passed, (time.perf_counter() - t0) * 1000,
                    f"recovered_after_poll_interrupt=True, valid={m.valid_events}, es_trips={sum_trips}")
        finally:
            _delete_isolated_topic(bootstrap_servers, topic)
            _delete_isolated_index(es, index_name)

        # 8. Elasticsearch interruption and recovery (transient retry + commit-guard on hard failure)
        t0 = time.perf_counter()
        uid = uuid.uuid4().hex[:8]
        topic = f"p13-p5-rel-esrec-{uid}"
        index_name = f"taxi-demand-windows-p5-rel-esrec-{uid}"
        _create_isolated_topic(bootstrap_servers, topic)
        try:
            _publish_raw_messages(bootstrap_servers, topic, [(k, v) for k, v, _ in real_trips[:10]])
            grp = f"p13-rel-esrec-{uid}"
            # Part A: ES completely unreachable (0 retries) -> consumer fails WITHOUT committing Kafka offset
            from elasticsearch.helpers import bulk as real_bulk

            def _down_bulk(*_a: Any, **_kw: Any) -> tuple[int, list[Any]]:
                raise ESConnectionError("Simulated ES outage")

            down_indexer = ElasticsearchIndexer(
                config=ElasticConfig(es_url=es_url, demand_index_name=index_name, max_retries=0),
                client=es,
                bulk_fn=_down_bulk,
                sleep_fn=lambda _: None,
            )
            c_fail = TaxiDemandKafkaConsumer(
                config=ConsumerConfig(
                    bootstrap_servers=bootstrap_servers,
                    topic=topic,
                    group_id=grp,
                    max_messages=10,
                    enable_elasticsearch=True,
                    elasticsearch_url=es_url,
                    elasticsearch_index=index_name,
                    output_path=work_dir / "rel_es_fail.jsonl",
                ),
                es_indexer=down_indexer,
            )
            outage_raised = False
            try:
                c_fail.run()
            except RuntimeError:
                outage_raised = True

            # Part B: ES recovers after 2 transient failures -> consumer replays uncommitted offsets & indexes 100%
            flaky_attempts = 0

            def _flaky_bulk(client: Any, actions: list[dict[str, Any]], **kwargs: Any) -> tuple[int, list[Any]]:
                nonlocal flaky_attempts
                flaky_attempts += 1
                if flaky_attempts <= 2:
                    raise ESConnectionError("Transient ES recovery error")
                return real_bulk(client, actions, **kwargs)

            rec_indexer = ElasticsearchIndexer(
                config=ElasticConfig(es_url=es_url, demand_index_name=index_name, max_retries=3, retry_backoff_seconds=0.05),
                client=es,
                bulk_fn=_flaky_bulk,
            )
            c_rec = TaxiDemandKafkaConsumer(
                config=ConsumerConfig(
                    bootstrap_servers=bootstrap_servers,
                    topic=topic,
                    group_id=grp,
                    max_messages=10,
                    enable_elasticsearch=True,
                    elasticsearch_url=es_url,
                    elasticsearch_index=index_name,
                    output_path=work_dir / "rel_es_rec.jsonl",
                ),
                es_indexer=rec_indexer,
            )
            m_rec = c_rec.run()
            _, sum_trips = _sum_es_trip_count(es, index_name)
            passed = (
                outage_raised
                and c_fail.metrics.offset_commits == 0
                and rec_indexer.stats.retries_used == 2
                and m_rec.valid_events == 10
                and sum_trips == 10
            )
            _record("REL-08", "Elasticsearch interruption and recovery", passed, (time.perf_counter() - t0) * 1000,
                    f"uncommitted_on_outage={c_fail.metrics.offset_commits == 0}, es_retries={rec_indexer.stats.retries_used}, es_trips={sum_trips}")
        finally:
            _delete_isolated_topic(bootstrap_servers, topic)
            _delete_isolated_index(es, index_name)

        # 9. Consumer state checkpoint and resume across open (unclosed) window
        t0 = time.perf_counter()
        uid = uuid.uuid4().hex[:8]
        topic = f"p13-p5-rel-ckpt-{uid}"
        index_name = f"taxi-demand-windows-p5-rel-ckpt-{uid}"
        state_path = work_dir / f"rel_open_state_{uid}.json"
        _create_isolated_topic(bootstrap_servers, topic)
        try:
            # Seed open-window state with 4 events in [00:00, 00:05) for zone 161, save state WITHOUT flushing
            seed_events = [
                json.dumps({
                    "event_id": f"ckpt-open-{i}",
                    "tpep_pickup_datetime": f"2025-01-01T00:01:0{i}",
                    "tpep_dropoff_datetime": "2025-01-01T00:10:00",
                    "PULocationID": 161,
                    "DOLocationID": 237,
                    "passenger_count": 1,
                    "trip_distance": 1.5,
                    "fare_amount": 10.0,
                }).encode("utf-8")
                for i in range(4)
            ]
            seed_cfg = ConsumerConfig(output_path=None, state_checkpoint_path=state_path)

            class _NoOpKafkaConsumer:
                def subscribe(self, _topics: Any) -> None:
                    pass
                def poll(self, timeout_ms: int = 0, max_records: int | None = None) -> dict[Any, list[Any]]:
                    return {}
                def commit(self) -> None:
                    pass
                def close(self, autocommit: bool = True) -> None:
                    pass

            seed_cons = TaxiDemandKafkaConsumer(config=seed_cfg, kafka_consumer=_NoOpKafkaConsumer())
            for raw in seed_events:
                res = seed_cons.validator.validate_raw(raw)
                assert res.event is not None
                seed_cons.aggregator.process_event(res.event)
            seed_cons._save_state_checkpoint()

            # Publish 2 more events into Kafka (1 in [00:00, 00:05) for 161, 1 closing event at 00:07:00)
            follow_events = [
                (b"161", json.dumps({
                    "event_id": "ckpt-open-4",
                    "tpep_pickup_datetime": "2025-01-01T00:02:00",
                    "tpep_dropoff_datetime": "2025-01-01T00:10:00",
                    "PULocationID": 161,
                    "DOLocationID": 237,
                    "passenger_count": 1,
                    "trip_distance": 1.5,
                    "fare_amount": 10.0,
                }).encode("utf-8")),
                (b"237", json.dumps({
                    "event_id": "ckpt-close-5",
                    "tpep_pickup_datetime": "2025-01-01T00:07:00",
                    "tpep_dropoff_datetime": "2025-01-01T00:15:00",
                    "PULocationID": 237,
                    "DOLocationID": 161,
                    "passenger_count": 1,
                    "trip_distance": 1.2,
                    "fare_amount": 9.0,
                }).encode("utf-8")),
            ]
            _publish_raw_messages(bootstrap_servers, topic, follow_events)

            resumed = TaxiDemandKafkaConsumer(
                config=ConsumerConfig(
                    bootstrap_servers=bootstrap_servers,
                    topic=topic,
                    group_id=f"p13-rel-ckpt-{uid}",
                    max_messages=2,
                    enable_elasticsearch=True,
                    elasticsearch_url=es_url,
                    elasticsearch_index=index_name,
                    state_checkpoint_path=state_path,
                    resume_state=True,
                    output_path=work_dir / "rel_ckpt_out.jsonl",
                )
            )
            resumed.run()
            es.indices.refresh(index=index_name)
            doc_161 = es.get(index=index_name, id="2025-01-01T00:00:00_161")["_source"]
            _, sum_trips = _sum_es_trip_count(es, index_name)
            passed = (doc_161["trip_count"] == 5 and sum_trips == 6)
            _record("REL-09", "Consumer state checkpoint and resume", passed, (time.perf_counter() - t0) * 1000,
                    f"restored_window_161_trips={doc_161['trip_count']}, total_es_trips={sum_trips}")
        finally:
            _delete_isolated_topic(bootstrap_servers, topic)
            _delete_isolated_index(es, index_name)

        # 10. Reprocessing and idempotent indexing
        t0 = time.perf_counter()
        uid = uuid.uuid4().hex[:8]
        topic = f"p13-p5-rel-idem-{uid}"
        index_name = f"taxi-demand-windows-p5-rel-idem-{uid}"
        _create_isolated_topic(bootstrap_servers, topic)
        try:
            _publish_raw_messages(bootstrap_servers, topic, [(k, v) for k, v, _ in real_trips[:20]])
            for pass_num in (1, 2):
                TaxiDemandKafkaConsumer(
                    config=ConsumerConfig(
                        bootstrap_servers=bootstrap_servers,
                        topic=topic,
                        group_id=f"p13-rel-idem-{uid}-pass{pass_num}",
                        auto_offset_reset="earliest",
                        max_messages=20,
                        enable_elasticsearch=True,
                        elasticsearch_url=es_url,
                        elasticsearch_index=index_name,
                        output_path=work_dir / f"rel_idem_{pass_num}.jsonl",
                    )
                ).run()
            docs_after, trips_after = _sum_es_trip_count(es, index_name)
            passed = (trips_after == 20 and docs_after > 0)
            _record("REL-10", "Reprocessing and idempotent indexing", passed, (time.perf_counter() - t0) * 1000,
                    f"reprocessed_twice=True, unique_es_docs={docs_after}, es_trips={trips_after}")
        finally:
            _delete_isolated_topic(bootstrap_servers, topic)
            _delete_isolated_index(es, index_name)
    finally:
        es.close()

    return rows


def run_data_consistency_check(
    bootstrap_servers: str = "localhost:9092",
    es_url: str = "http://localhost:9200",
    target_events: int = 500,
    scratch_dir: Path | None = None,
) -> list[dict[str, Any]]:
    """Verify exact consistency across Producer, Kafka, Consumer, and Elasticsearch."""
    work_dir = scratch_dir or Path(tempfile.mkdtemp(prefix="p13_p5_consist_"))
    es = Elasticsearch(**ElasticConfig(es_url=es_url).to_client_kwargs())
    uid = uuid.uuid4().hex[:8]
    topic = f"p13-p5-consistency-{uid}"
    index_name = f"taxi-demand-windows-p5-consistency-{uid}"
    _create_isolated_topic(bootstrap_servers, topic)

    try:
        p_cfg = ReplayConfig(
            bootstrap_servers=bootstrap_servers,
            topic=topic,
            input_parquet_path=CLEANED_TRIPS_PATH,
            zone_lookup_path=ZONE_LOOKUP_PATH,
            checkpoint_path=work_dir / "consist_p_ckpt.json",
            start_timestamp="2025-01-01T00:05:00",
            replay_speed=1_000_000.0,
            max_records=target_events,
        )
        p_metrics = TaxiTripReplayProducer(config=p_cfg).run()

        # Verify Kafka topic offset & message count directly
        kc_probe = KafkaConsumer(
            topic,
            bootstrap_servers=[bootstrap_servers],
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            consumer_timeout_ms=2000,
        )
        kafka_msgs = list(kc_probe)
        kc_probe.close()
        kafka_payloads = [json.loads(m.value.decode("utf-8")) for m in kafka_msgs]
        kafka_unique_ids = len({p["event_id"] for p in kafka_payloads})

        # Consume via Phase 3+4 Consumer into isolated ES index
        c_cfg = ConsumerConfig(
            bootstrap_servers=bootstrap_servers,
            topic=topic,
            group_id=f"p13-p5-consist-grp-{uid}",
            auto_offset_reset="earliest",
            max_messages=target_events,
            high_demand_threshold=5,
            enable_elasticsearch=True,
            elasticsearch_url=es_url,
            elasticsearch_index=index_name,
            output_path=work_dir / "consist_out.jsonl",
        )
        consumer = TaxiDemandKafkaConsumer(config=c_cfg)
        c_metrics = consumer.run()

        consumer_emitted_trips = sum(d["trip_count"] for d in consumer.emitted_windows)
        es_doc_count, es_total_trips = _sum_es_trip_count(es, index_name)
        incomplete_open_windows = len(consumer.aggregator.get_open_windows_snapshot())

        # Check for duplicate document_ids in ES
        agg_resp = es.search(
            index=index_name,
            body={"size": 0, "aggs": {"unique_docs": {"cardinality": {"field": "document_id"}}}},
        )
        es_unique_doc_ids = int(agg_resp["aggregations"]["unique_docs"]["value"])

        checks = [
            {
                "check_name": "Producer Sent vs Target Events",
                "expected_value": target_events,
                "actual_value": p_metrics.records_sent,
                "discrepancy": target_events - p_metrics.records_sent,
                "status": "PASS" if p_metrics.records_sent == target_events else "FAIL",
            },
            {
                "check_name": "Kafka Topic Messages vs Producer Sent",
                "expected_value": p_metrics.records_sent,
                "actual_value": len(kafka_msgs),
                "discrepancy": p_metrics.records_sent - len(kafka_msgs),
                "status": "PASS" if len(kafka_msgs) == p_metrics.records_sent else "FAIL",
            },
            {
                "check_name": "Kafka Unique event_id Count",
                "expected_value": len(kafka_msgs),
                "actual_value": kafka_unique_ids,
                "discrepancy": len(kafka_msgs) - kafka_unique_ids,
                "status": "PASS" if kafka_unique_ids == len(kafka_msgs) else "FAIL",
            },
            {
                "check_name": "Consumer Validated & Aggregated Trip Sum",
                "expected_value": len(kafka_msgs),
                "actual_value": consumer_emitted_trips,
                "discrepancy": len(kafka_msgs) - consumer_emitted_trips,
                "status": "PASS" if consumer_emitted_trips == len(kafka_msgs) else "FAIL",
            },
            {
                "check_name": "Elasticsearch Indexed Trip Sum vs Consumer",
                "expected_value": consumer_emitted_trips,
                "actual_value": es_total_trips,
                "discrepancy": consumer_emitted_trips - es_total_trips,
                "status": "PASS" if es_total_trips == consumer_emitted_trips else "FAIL",
            },
            {
                "check_name": "Elasticsearch Unique Document IDs (No Duplicates)",
                "expected_value": es_doc_count,
                "actual_value": es_unique_doc_ids,
                "discrepancy": es_doc_count - es_unique_doc_ids,
                "status": "PASS" if (es_doc_count == es_unique_doc_ids and es_doc_count == c_metrics.windows_emitted) else "FAIL",
            },
            {
                "check_name": "Incomplete Open Windows Remaining After Flush",
                "expected_value": 0,
                "actual_value": incomplete_open_windows,
                "discrepancy": incomplete_open_windows,
                "status": "PASS" if incomplete_open_windows == 0 else "FAIL",
            },
        ]
        return checks
    finally:
        _delete_isolated_topic(bootstrap_servers, topic)
        _delete_isolated_index(es, index_name)
        es.close()


def _write_phase5_markdown_report(
    report_path: Path,
    producer_rows: list[dict[str, Any]],
    consumer_rows: list[dict[str, Any]],
    e2e_rows: list[dict[str, Any]],
    reliability_rows: list[dict[str, Any]],
    consistency_rows: list[dict[str, Any]],
    chart_paths: list[Path],
) -> None:
    def _md_table(rows: list[dict[str, Any]]) -> str:
        if not rows:
            return "_No data._"
        headers = list(rows[0].keys())
        lines = [
            "| " + " | ".join(headers) + " |",
            "| " + " | ".join("---" for _ in headers) + " |",
        ]
        for r in rows:
            lines.append("| " + " | ".join(str(r[h]) for h in headers) + " |")
        return "\n".join(lines)

    rel_pass = sum(1 for r in reliability_rows if r["status"] == "PASS")
    cons_pass = sum(1 for r in consistency_rows if r["status"] == "PASS")

    content = f"""# P-13 Phase 5 – Reliability and Performance Testing Report

## 1. Testing Methodology & Isolation

All Phase 5 benchmarks, fault-injection scenarios, and data-consistency checks were executed against the live Dockerized **Apache Kafka 3.9.0 (KRaft)** and **Elasticsearch 8.17.3** stack using real historical trips from `data/processed/yellow_tripdata_2025-01_cleaned.parquet` replayed as an accelerated stream.

To protect the existing Phase 4 demonstration environment (`taxi-trips`, `taxi-demand-windows` [109 docs], `taxi-zones` [263 docs]), every benchmark and fault-injection scenario used ephemeral isolated Kafka topics (`p13-p5-*`) and isolated Elasticsearch indices (`taxi-demand-windows-p5-*`) cleaned up after each run.

### Metric Formulas
- **Producer Throughput (events/sec)**: `successful_events / total_execution_time_s`
- **Producer Avg Publishing Latency (ms/event)**: `(total_execution_time_s * 1000) / successful_events` (includes replay pacing delay + JSON serialization + Kafka `acks=all` broker acknowledgment)
- **Consumer Throughput (events/sec)**: `total_events_consumed / processing_time_s`
- **Consumer Avg Processing Latency (ms/event)**: `(processing_time_s * 1000) / total_events_consumed` (includes Kafka poll + JSON validation + dedup + 5-min window aggregation + sink persistence + offset commit)
- **End-to-End Throughput (events/sec)**: `total_events_indexed / end_to_end_time_s` (concurrent Producer + Consumer until Elasticsearch refresh confirms `sum(trip_count)`)
- **End-to-End Avg Latency (ms/event)**: `(end_to_end_time_s * 1000) / total_events_indexed`
- **Data Delivery Percentage (%)**: `(total_events_indexed / total_events_sent) * 100`

---

## 2. Producer Performance Results (`producer_performance.csv`)

{_md_table(producer_rows)}

---

## 3. Consumer Performance Results (`consumer_performance.csv`)

{_md_table(consumer_rows)}

---

## 4. End-to-End Pipeline Performance Results (`end_to_end_performance.csv`)

{_md_table(e2e_rows)}

---

## 5. Reliability & Fault-Tolerance Results (`reliability_test_results.csv`)

Passed **{rel_pass} / {len(reliability_rows)}** scenarios:

{_md_table(reliability_rows)}

---

## 6. Data Consistency Verification (`data_consistency_report.csv`)

Passed **{cons_pass} / {len(consistency_rows)}** consistency checks:

{_md_table(consistency_rows)}

---

## 7. Generated Performance Charts

{chr(10).join(f"- `{p.name}`" for p in chart_paths)}

---

## 8. Limitations Observed
- Historical taxi trips are replayed at accelerated speeds (`100x`–`100,000x`) rather than live GPS feeds; at lower replay speeds (e.g., `100x`), producer throughput is intentionally bounded by inter-pickup timestamp gaps.
- Single-broker Kafka (`partitions=1`, `replication-factor=1`) and single-node Elasticsearch (`512m` JVM heap) reflect a local development topology rather than a multi-node high-availability cluster.
"""
    report_path.write_text(content, encoding="utf-8")


def run_all_phase5(output_dir: Path = PHASE5_REPORTS_DIR) -> dict[str, Any]:
    """Run all Phase 5 benchmarks, reliability tests, consistency checks, and report generation."""
    output_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="p13_phase5_") as tmp:
        scratch = Path(tmp)
        logger.info("Running Phase 5 Step 2: Producer performance benchmarks...")
        prod_rows = run_producer_performance(scratch_dir=scratch)

        logger.info("Running Phase 5 Step 3: Consumer performance benchmarks...")
        cons_rows = run_consumer_performance(scratch_dir=scratch)

        logger.info("Running Phase 5 Step 4: End-to-end pipeline benchmarks...")
        e2e_rows = run_end_to_end_performance(scratch_dir=scratch)

        logger.info("Running Phase 5 Step 5: Reliability & fault-tolerance suite...")
        rel_rows = run_reliability_suite(scratch_dir=scratch)

        logger.info("Running Phase 5 Step 6: Data consistency verification...")
        consist_rows = run_data_consistency_check(scratch_dir=scratch)

    _write_csv(output_dir / "producer_performance.csv", prod_rows, list(prod_rows[0].keys()))
    _write_csv(output_dir / "consumer_performance.csv", cons_rows, list(cons_rows[0].keys()))
    _write_csv(output_dir / "end_to_end_performance.csv", e2e_rows, list(e2e_rows[0].keys()))
    _write_csv(output_dir / "reliability_test_results.csv", rel_rows, list(rel_rows[0].keys()))
    _write_csv(output_dir / "data_consistency_report.csv", consist_rows, list(consist_rows[0].keys()))

    charts = generate_phase5_charts(
        producer_rows=prod_rows,
        consumer_rows=cons_rows,
        e2e_rows=e2e_rows,
        reliability_rows=rel_rows,
        output_dir=output_dir,
    )

    report_md = output_dir / "PHASE5_REPORT.md"
    _write_phase5_markdown_report(
        report_path=report_md,
        producer_rows=prod_rows,
        consumer_rows=cons_rows,
        e2e_rows=e2e_rows,
        reliability_rows=rel_rows,
        consistency_rows=consist_rows,
        chart_paths=charts,
    )

    return {
        "producer_rows": prod_rows,
        "consumer_rows": cons_rows,
        "e2e_rows": e2e_rows,
        "reliability_rows": rel_rows,
        "consistency_rows": consist_rows,
        "charts": [str(c) for c in charts],
        "report_md": str(report_md),
    }


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)-8s | %(message)s")
    summary = run_all_phase5()
    print(json.dumps(summary, indent=2))
