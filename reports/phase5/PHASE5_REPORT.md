# P-13 Phase 5 – Reliability and Performance Testing Report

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

| scenario_id | replay_speed | target_events | total_events_produced | successful_events | failed_events | total_execution_time_s | events_per_second | avg_publishing_latency_ms |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| prod_1 | 100.0 | 200 | 200 | 200 | 0 | 2.9649 | 67.46 | 14.8243 |
| prod_2 | 1000.0 | 500 | 500 | 500 | 0 | 3.1104 | 160.75 | 6.2208 |
| prod_3 | 10000.0 | 1000 | 1000 | 1000 | 0 | 5.383 | 185.77 | 5.383 |
| prod_4 | 100000.0 | 2000 | 2000 | 2000 | 0 | 9.3879 | 213.04 | 4.6939 |

---

## 3. Consumer Performance Results (`consumer_performance.csv`)

| scenario_id | target_events | elasticsearch_enabled | total_events_consumed | valid_events | rejected_events | duplicate_events | completed_windows | es_documents_indexed | processing_time_s | events_per_second | avg_processing_latency_ms |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| cons_1 | 500 | JSONL_ONLY | 500 | 500 | 0 | 0 | 100 | 0 | 0.5059 | 988.25 | 1.0119 |
| cons_2 | 1000 | JSONL_ONLY | 1000 | 1000 | 0 | 0 | 168 | 0 | 0.3274 | 3053.91 | 0.3274 |
| cons_3 | 2000 | JSONL_ONLY | 2000 | 2000 | 0 | 0 | 254 | 0 | 0.2364 | 8461.35 | 0.1182 |
| cons_4 | 1000 | ES+JSONL | 1000 | 1000 | 0 | 0 | 168 | 168 | 6.0853 | 164.33 | 6.0853 |

---

## 4. End-to-End Pipeline Performance Results (`end_to_end_performance.csv`)

| scenario_id | target_events | replay_speed | total_events_sent | total_events_indexed | indexed_window_docs | end_to_end_time_s | avg_e2e_latency_ms | throughput_events_per_s | data_delivery_pct |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| e2e_1 | 250 | 10000.0 | 250 | 250 | 53 | 4.5112 | 18.0449 | 55.42 | 100.0 |
| e2e_2 | 500 | 10000.0 | 500 | 500 | 100 | 4.4772 | 8.9543 | 111.68 | 100.0 |
| e2e_3 | 1000 | 100000.0 | 1000 | 1000 | 168 | 9.5722 | 9.5722 | 104.47 | 100.0 |

---

## 5. Reliability & Fault-Tolerance Results (`reliability_test_results.csv`)

Passed **10 / 10** scenarios:

| scenario_id | scenario_name | status | duration_ms | details |
| --- | --- | --- | --- | --- |
| REL-01 | Duplicate event injection | PASS | 6014.28 | consumed=15, duplicates_skipped=5, es_trips=10 |
| REL-02 | Invalid JSON messages | PASS | 6037.94 | valid=5, rejected=2, reasons=['malformed_json', 'invalid_json_type'], es_trips=5 |
| REL-03 | Missing required fields | PASS | 6080.95 | valid=5, rejected=1, reasons=['missing_required_fields:tpep_pickup_datetime,tpep_dropoff_datetime,DOLocationID,passenger_count,trip_distance,fare_amount'], es_trips=5 |
| REL-04 | Invalid timestamps | PASS | 5958.45 | valid=5, rejected=2, reasons=['invalid_pickup_timestamp', 'pickup_after_dropoff'], es_trips=5 |
| REL-05 | Negative fare values | PASS | 6092.69 | valid=5, rejected=1, reasons=['invalid_fare_amount'], es_trips=5 |
| REL-06 | Consumer restart | PASS | 5877.55 | run1_valid=15, run2_valid=15, es_trips=30 |
| REL-07 | Kafka interruption and recovery | PASS | 5929.6 | recovered_after_poll_interrupt=True, valid=12, es_trips=12 |
| REL-08 | Elasticsearch interruption and recovery | PASS | 5967.63 | uncommitted_on_outage=True, es_retries=2, es_trips=10 |
| REL-09 | Consumer state checkpoint and resume | PASS | 6225.15 | restored_window_161_trips=5, total_es_trips=6 |
| REL-10 | Reprocessing and idempotent indexing | PASS | 11030.49 | reprocessed_twice=True, unique_es_docs=14, es_trips=20 |

---

## 6. Data Consistency Verification (`data_consistency_report.csv`)

Passed **7 / 7** consistency checks:

| check_name | expected_value | actual_value | discrepancy | status |
| --- | --- | --- | --- | --- |
| Producer Sent vs Target Events | 500 | 500 | 0 | PASS |
| Kafka Topic Messages vs Producer Sent | 500 | 500 | 0 | PASS |
| Kafka Unique event_id Count | 500 | 500 | 0 | PASS |
| Consumer Validated & Aggregated Trip Sum | 500 | 500 | 0 | PASS |
| Elasticsearch Indexed Trip Sum vs Consumer | 500 | 500 | 0 | PASS |
| Elasticsearch Unique Document IDs (No Duplicates) | 100 | 100 | 0 | PASS |
| Incomplete Open Windows Remaining After Flush | 0 | 0 | 0 | PASS |

---

## 7. Generated Performance Charts

- `01_producer_throughput.png`
- `02_consumer_throughput.png`
- `03_processing_latency.png`
- `04_end_to_end_latency.png`
- `05_reliability_test_results.png`

---

## 8. Limitations Observed
- Historical taxi trips are replayed at accelerated speeds (`100x`–`100,000x`) rather than live GPS feeds; at lower replay speeds (e.g., `100x`), producer throughput is intentionally bounded by inter-pickup timestamp gaps.
- Single-broker Kafka (`partitions=1`, `replication-factor=1`) and single-node Elasticsearch (`512m` JVM heap) reflect a local development topology rather than a multi-node high-availability cluster.
