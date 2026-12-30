# P-13 Final Project Report

**Title:** Live Ride-Demand Heatmap – A Real-Time Data Engineering Pipeline for Taxi Pickup Demand Analysis  
**Course:** MDI3005 – Advanced Data Engineering  
**Dataset:** NYC TLC Yellow Taxi Trip Record Dataset (January 2025)

---

## 1. Abstract

This project presents the design, implementation, benchmarking, and evaluation of **P-13: Live Ride-Demand Heatmap**, an end-to-end streaming data engineering pipeline for taxi pickup demand analysis. Using historical January 2025 NYC TLC Yellow Taxi trip records (`3,475,226` raw records; `3,330,984` valid records after removing `144,242` invalid rows), the system replays events chronologically into Apache Kafka 3.9.0 (KRaft mode), validates incoming JSON payloads, deduplicates events by `event_id`, aggregates pickups into five-minute tumbling windows per taxi zone, and stores results idempotently in Elasticsearch 8.17.3 with geospatial mappings (`geo_point` and `geo_shape`). Two Kibana 8.17.3 dashboards expose live geographical heatmaps and analytical summaries. Isolated Phase 5 testing confirms `100.0%` end-to-end delivery (`55.42–111.68 events/s`), `10/10` reliability test passes, and `7/7` data-consistency checks. Phase 6 analytics clearly distinguish the full January 2025 dataset baseline (`8,941` windows, mean `372.55` trips/5-min), the `600`-trip demonstration stream (`2` windows, `66` active zones, `48` high-demand zone-windows), and isolated benchmark runs. No Machine Learning or live GPS feeds are used.

## 2. Introduction

Ride-hailing operators, taxi regulators, and urban planners rely on timely visibility into pickup demand across city zones. While historical trip datasets such as the NYC Taxi & Limousine Commission (TLC) Yellow Taxi Trip Records provide rich operational data, analyzing them solely as static monthly files delays insight into short-term spikes. Building a streaming pipeline over historical records allows teams to engineer, stress-test, and validate real-time ingestion, window aggregation, fault-tolerance, and geospatial visualization workflows reliably on local hardware.

## 3. Problem Statement

Processing high-volume trip records strictly through offline batch jobs introduces three core data engineering challenges:
1. Lack of event-time stream semantics, replay pacing, and chronological processing.
2. Vulnerability to bad payloads (malformed JSON, missing fields, invalid timestamps, negative fares), duplicate messages, and transient infrastructure outages.
3. Absence of idempotent five-minute geospatial window storage linked to interactive geographical heatmaps and verifiable performance metrics.

## 4. Objectives

1. Inspect, validate, clean, sort, and geographically enrich the January 2025 NYC Yellow Taxi dataset while preserving raw files unchanged.
2. Build a configurable Python Kafka producer for accelerated chronological event replay.
3. Implement a fault-tolerant Kafka consumer with validation, deduplication, five-minute tumbling-window aggregation, late-event policies, and restartable state checkpoints.
4. Persist zone geometries (`geo_shape`) and demand windows (`geo_point`) in Elasticsearch using deterministic IDs and commit-after-persistence semantics.
5. Provision Kibana dashboards for live heatmap monitoring and companion analytics.
6. Benchmark throughput/latency and verify fault tolerance across ten reliability scenarios on isolated topics/indices.
7. Produce grounded temporal, geographical, borough-wise, and high-demand analytics with reproducible documentation and tests.

## 5. Literature Review

Real-time event processing relies on decoupled publish–subscribe messaging logs, event-time windowing, idempotent sink updates, and geospatial indexing:
- **Distributed Log Streaming (Apache Kafka):** Kafka decouples data producers from stream consumers using durable, partitioned append-only logs and consumer-group offset tracking. In KRaft mode (introduced to remove the ZooKeeper dependency), controller metadata is managed internally via Raft consensus, simplifying single-node and production deployments.
- **Event-Time Windowing & Late Data:** Tumbling windows group events into fixed-size, non-overlapping time intervals (here 5 minutes) aligned to event timestamps (`tpep_pickup_datetime`) rather than wall-clock arrival time. Watermarks with bounded allowed lateness handle out-of-order arrivals systematically.
- **Idempotency & At-Least-Once Delivery:** Combining manual Kafka offset commits (executed only after sink writes succeed) with deterministic Elasticsearch document IDs (`{window_start}_{PULocationID}`) ensures safe retries and reprocessing without duplicating indexed window records.
- **Geospatial Search & Visualization (Elastic Stack):** Storing zone polygons as `geo_shape` and zone centroids as `geo_point` in Elasticsearch allows Kibana Maps to render choropleth boundaries, heatmaps, and scaled hotspot layers directly over aggregated time-window indices.

*(Note: Official product documentation references are listed in Section 25. No unverified academic papers or DOI links are cited.)*

## 6. Dataset Description

Three official NYC TLC input files were audited without modifying raw sources:
1. **`yellow_tripdata_2025-01.parquet`** (`56.42 MB`): `3,475,226` rows, `20` columns, `4` PyArrow row groups.
2. **`taxi_zone_lookup.csv`**: `265` taxi zones across `Queens` (`69`), `Manhattan` (`69`), `Brooklyn` (`61`), `Bronx` (`43`), `Staten Island` (`20`), `EWR` (`1`), `Unknown` (`1`), and `N/A` (`1`). Zero missing or duplicate `LocationID` values.
3. **`taxi_zones.zip`**: ESRI Shapefile bundle (`.cpg`, `.dbf`, `.prj`, `.shp`, `.shx`) containing `263` valid boundaries (`240` `Polygon`, `23` `MultiPolygon`) in `EPSG:2263`, reprojected to `EPSG:4326` (WGS 84). Zone IDs `264` (`Unknown`) and `265` (`Outside of NYC`) have no polygon geometry and are retained with null centroids.

## 7. Existing System and Limitations

Conventional batch-oriented analysis scripts read the entire Parquet file once into memory, produce static summary charts, and exit. Such workflows cannot simulate live arrival rates, cannot isolate malformed streaming records incrementally, cannot recover mid-stream after broker or database interruptions, and do not expose live geospatial dashboards.

## 8. Proposed System

The proposed P-13 system implements a modular, Docker-backed streaming architecture composed of seven phases:
1. Memory-efficient Parquet preprocessing and GeoJSON enrichment (`preprocessing/`).
2. Accelerated chronological Kafka replay producer (`producer/`).
3. Validating, deduplicating five-minute window consumer with checkpointing (`consumer/`).
4. Idempotent Elasticsearch indexing and Kibana dashboard provisioning (`elastic/`).
5. Isolated performance, reliability, and consistency benchmarking (`benchmarks/`).
6. Grounded temporal, geographical, borough, high-demand, and pipeline evaluation (`analytics/`).
7. Reproducible documentation, architecture diagrams, demo guide, and verification (`reports/phase7/`).

## 9. System Architecture

See `reports/phase7/system_architecture.png` and `reports/phase7/data_flow_diagram.png`.  
Docker Compose orchestrates `p13-kafka` (`apache/kafka:3.9.0`), `p13-kafka-init`, `p13-elasticsearch` (`elasticsearch:8.17.3`), and `p13-kibana` (`kibana:8.17.3`) with persistent named volumes `kafka_data` and `es_data`. Host-side Python modules communicate with `localhost:9092` (Kafka), `http://localhost:9200` (Elasticsearch), and `http://localhost:5601` (Kibana).

## 10. Technologies Used

- **Python 3.12** (`.venv`), **Pandas**, **PyArrow**, **NumPy**, **Matplotlib**
- **GeoPandas**, **Shapely**, **GeoJSON** (`EPSG:4326`)
- **Apache Kafka 3.9.0** (KRaft mode) & **`kafka-python-ng`**
- **Elasticsearch 8.17.3** & **Kibana 8.17.3** (`elasticsearch` Python client, `requests`)
- **Docker & Docker Compose**
- **Pytest** (`46` automated tests)

## 11. Implementation Details

- `config/settings.py`: Centralized raw/processed path resolution and logging configuration.
- `preprocessing/`: Modular dataset inspection, validation, cleaning, and shapefile-to-GeoJSON mapping.
- `producer/`: Batch Parquet streaming, JSON serialization, replay pacing, callbacks, and checkpoints.
- `consumer/`: Kafka polling with Windows selector FD recovery, validation, LRU dedup, tumbling windows, state checkpointing, and deferred offset commits.
- `elastic/`: Index mappings, bulk upsert indexer with retry backoff, and Kibana saved-object provisioning.
- `benchmarks/`: Isolated Kafka/ES benchmarks, 10 fault-injection tests, 7 consistency checks, and 5 charts.
- `analytics/`: Real ES & Phase 5 evaluation tables, JSON summary, Markdown report, and 10 charts.

## 12. Data Preprocessing

Phase 1 processed the full January 2025 Parquet dataset (`3,475,226` rows) in `250,000`-row batches:
- **Valid retained:** `3,330,984` (`95.8494%`)
- **Invalid removed:** `144,242` (`4.1506%`)
  - Negative or missing `fare_amount`: `144,118`
  - `pickup_datetime > dropoff_datetime`: `124`
  - Missing timestamps / unmapped locations / negative distance / negative passenger count: `0`
- **Duplicates:** `0`
- **Missing `passenger_count`:** `540,149` records retained cleanly as nullable values per TLC feed behavior.
- **Outputs:** `yellow_tripdata_2025-01_cleaned.parquet` (`45.74 MB`, `7` core columns, chronologically sorted), `yellow_tripdata_2025-01_zone_enriched.parquet` (`50.34 MB`, `10` columns), `taxi_zones_enriched.geojson` (`4.47 MB`, `263` polygons), and `5` Phase 1 charts.

## 13. Kafka Producer

`producer/producer.py` reads `yellow_tripdata_2025-01_cleaned.parquet` in batches, filters optional `--start-time` / `--end-time` / `--max-records`, serializes trips into JSON with a UUID `event_id` and key `PULocationID`, and paces delivery using `simulated_delay = actual_time_difference / replay_speed`. Delivery callbacks track successes and failures, `acks=all` confirms broker persistence, checkpoints support resumable runs, and signal handlers trigger graceful shutdown.

## 14. Kafka Consumer

`consumer/consumer.py` subscribes to `taxi-trips` with `enable_auto_commit=False`. Each message passes through `event_validator.py`, which safely handles malformed JSON, non-object payloads, missing required fields, invalid timestamps (`pickup > dropoff`), invalid location IDs, and negative numeric fields. Rejected events are counted by reason without terminating the consumer. A `_poll_safely()` wrapper recovers from Windows `kafka-python-ng` closed selector file descriptors.

## 15. Window Aggregation

`consumer/window_aggregator.py` maps each validated `tpep_pickup_datetime` into a half-open 5-minute tumbling window `[window_start, window_end)`. An LRU cache prevents double-counting duplicate `event_id` values. Per `(window_start, PULocationID)` accumulators track `trip_count`, `total_passengers`, `known_passenger_trips`, `null_passenger_trips`, `total_trip_distance`, `total_fare_amount`, averages, `is_high_demand`, and `demand_level`. Watermarks (`allowed_lateness_seconds=60`) support `drop`, `side_output`, and `accept_update` late-event policies. Open windows can be serialized to `consumer_state.json` and resumed across restarts (`--state-file`, `--resume-state`, and `flush_on_exit`).

## 16. Elasticsearch Integration

`elastic/es_mappings.py` defines strict (`dynamic: false`) mappings for `taxi-demand-windows` (`date` for `@timestamp`, `window_start`, `window_end`; `geo_point` for `zone_centroid`; `keyword`, `integer`, `double`, `boolean`) and `taxi-zones` (`geo_shape` for `geometry`, `geo_point` for `zone_centroid`). `elastic/es_indexer.py` executes bulk upserts using deterministic `_id = {window_start}_{PULocationID}` with exponential-backoff retries on transient errors and omits null centroids (`264`, `265`). Kafka offsets are committed **only after** Elasticsearch indexing succeeds.

## 17. Kibana Visualization

`elastic/kibana_setup.py` provisions data views `p13-taxi-demand-windows` and `p13-taxi-zones` plus two dashboards:
1. **`NYC Live Ride-Demand Heatmap` (`7` panels):** KPIs (`Total Trips & Active Zones`), `High-Demand Zones`, `NYC Pickup Demand Geographic Heatmap` (polygon boundaries + heatmap + scaled hotspots), `Top 10 Pickup Zones`, `Five-Minute Pickup Demand Trend`, `Borough Demand Comparison`, and `High-Demand Zone Windows` table.
2. **`NYC Taxi Demand Analytics` (`4` panels):** `Peak-Demand Windows`, `Borough-Wise Demand Distribution`, `High-Demand Zone Frequency`, and `Demand Contribution by Zone`.

Both dashboards are verified via the Kibana Saved Objects API (`7` and `4` panel references respectively). Automated browser screenshot capture was not possible in this session because Chrome remote debugging was disabled; manual capture instructions are documented in `reports/phase7/screenshots/README.md`.

## 18. Reliability Testing

Phase 5 executed `10` reliability scenarios on isolated ephemeral Kafka topics (`p13-p5-*`) and Elasticsearch indices (`taxi-demand-windows-p5-*`), preserving all demonstration data (`109` + `263` docs):

| ID | Scenario | Status | Measured Detail |
| --- | --- | --- | --- |
| `REL-01` | Duplicate event injection | PASS | `consumed=15, duplicates_skipped=5, es_trips=10` |
| `REL-02` | Invalid JSON messages | PASS | `valid=5, rejected=2, es_trips=5` |
| `REL-03` | Missing required fields | PASS | `valid=5, rejected=1, es_trips=5` |
| `REL-04` | Invalid timestamps | PASS | `valid=5, rejected=2, es_trips=5` |
| `REL-05` | Negative fare values | PASS | `valid=5, rejected=1, es_trips=5` |
| `REL-06` | Consumer restart | PASS | `run1_valid=15, run2_valid=15, es_trips=30` |
| `REL-07` | Kafka interruption & recovery | PASS | `recovered_after_poll_interrupt=True, valid=12, es_trips=12` |
| `REL-08` | Elasticsearch interruption & recovery | PASS | `uncommitted_on_outage=True, es_retries=2, es_trips=10` |
| `REL-09` | Consumer state checkpoint & resume | PASS | `restored_window_161_trips=5, total_es_trips=6` |
| `REL-10` | Reprocessing & idempotent indexing | PASS | `reprocessed_twice=True, unique_es_docs=14, es_trips=20` |

**Data Consistency (`7 / 7 PASS`, `discrepancy = 0`):** `500` target = `500` producer sent = `500` Kafka messages = `500` unique `event_id`s = `500` consumer aggregated trips = `500` ES indexed trips across `100` unique docs, with `0` incomplete open windows after flush.

## 19. Performance Evaluation

Isolated Phase 5 benchmark metrics (`reports/phase5/`):
- **Producer (`acks=all` + replay pacing):** `67.46` (`100x`, `200` ev, `14.8243 ms`) → `160.75` (`1000x`, `500` ev, `6.2208 ms`) → `185.77` (`10000x`, `1000` ev, `5.3830 ms`) → `213.04 events/s` (`100000x`, `2000` ev, `4.6939 ms`), `0` failed.
- **Consumer (`JSONL_ONLY`):** `988.25` (`500` ev, `1.0119 ms`) → `3053.91` (`1000` ev, `0.3274 ms`) → `8461.35 events/s` (`2000` ev, `0.1182 ms`).
- **Consumer (`ES+JSONL`):** `164.33 events/s` (`1000` ev, `6.0853 ms/event`, `168` ES docs).
- **End-to-End (Producer → Kafka → Consumer → ES):** `55.42` (`250` ev, `18.0449 ms`), `111.68` (`500` ev, `8.9543 ms`), `104.47 events/s` (`1000` ev, `9.5722 ms`); **`100.0%`** delivery across all scenarios.

## 20. Analytics and Findings

Measurements are separated strictly by scope (`reports/phase6/`):
- **600-Trip Demonstration Stream (`taxi-demand-windows`, `109` docs):**
  - **Temporal:** `2` windows (`2025-01-01T00:05:00`–`00:10:00`: `370` trips, `61` active zones, `30` high-demand; `00:10:00`–`00:15:00`: `230` trips, `48` active zones, `18` high-demand, truncated by replay cap). Mean `300.0` trips/window (std dev `98.99`).
  - **Zones:** `66` active / `265` catalog (`24.91%`). Top 10 zones carry `262 / 600` (`43.67%`): `Greenwich Village South (#114)` (`36`), `JFK Airport (#132)` (`31`), `Lincoln Square East (#142)` (`29`), `Midtown Center (#161)` (`26`), `LaGuardia Airport (#138)` (`24`), etc. LocationID `265` (`Outside of NYC`) has no centroid (`has_centroid=False`).
  - **Boroughs:** `Manhattan` `530` (`88.33%`), `Queens` `62` (`10.33%`), `Brooklyn` `7` (`1.17%`), `N/A` `1` (`0.17%`); `Bronx`, `Staten Island`, `Unknown`, `EWR` = `0`.
  - **High-Demand (threshold `>= 5`):** `48 / 109` zone-windows (`44.04%`, `486` trips / `81.0%`), `31` unique zones (`17` high-demand in both windows; max `24` trips in `Greenwich Village South`).
- **Full January 2025 Cleaned Dataset Baseline (`3,330,984` trips):** `8,941` five-minute windows, mean `372.55` trips/5-min, peak `1,103` trips (`2025-01-16T18:20:00`), peak hour `18:00` (`254,014` trips), trough hour `04:00` (`18,526` trips).

## 21. Results and Discussion

The experimental evidence confirms three engineering conclusions:
1. **Correctness & Reliability:** Manual commit-after-persistence combined with deterministic Elasticsearch document IDs and checkpointed open windows achieves zero data loss (`100.0%` delivery, `7/7` consistency checks PASS, `10/10` reliability scenarios PASS).
2. **Bottleneck Identification:** Pure consumer aggregation is orders of magnitude faster (`up to 8,461.35 events/s`) than synchronous Elasticsearch bulk indexing with refresh (`164.33 events/s`), identifying storage-sink commits as the primary throughput constraint during unpaced ingestion.
3. **Analytical Clarity:** Replayed early-morning demand is heavily concentrated in Manhattan core neighborhoods and Queens airports, while comparing the 10-minute demo peak (`370` trips) against the full-month peak (`1,103` trips) prevents over-generalizing from a narrow replay sample.

## 22. Limitations

- Historical records are replayed rather than ingested from live GPS telemetry.
- Live demonstration Elasticsearch indices hold only `600` replayed trips (`10` minutes), causing outer boroughs (`Bronx`, `Staten Island`, `EWR`) to show zero pickups and truncating the second 5-minute window.
- Single-broker Kafka (`partitions=1`, `replication-factor=1`) and single-node Elasticsearch (`512m` heap) without TLS/authentication reflect a local development environment.
- Kibana browser screenshots remain pending manual capture due to unavailable Chrome remote debugging in this session.

## 23. Future Enhancements

- Multi-broker, multi-partition Kafka deployment and multi-node Elasticsearch cluster with ILM index rollover.
- TLS, authentication, and RBAC hardening across Kafka, Elasticsearch, and Kibana.
- Dead-letter queue (DLQ) topic for rejected events and Prometheus/Grafana telemetry dashboards.
- Extended multi-day replay into a separate Elasticsearch index to analyze weekday/weekend and outer-borough trends.

## 24. Conclusion

P-13 delivers a complete, reproducible, and rigorously tested streaming data engineering pipeline for NYC Yellow Taxi pickup demand analysis. All phases—from raw Parquet preprocessing through Kafka KRaft streaming, fault-tolerant five-minute aggregation, Elasticsearch geospatial indexing, Kibana dashboards, Phase 5 reliability/performance testing, and Phase 6 statistical analytics—are verified by `46 / 46` passing automated tests.

## 25. References

1. NYC Taxi & Limousine Commission (TLC) – Yellow Taxi Trip Records, January 2025 & Taxi Zone Lookup / Shapefile Data (`https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page`).
2. Apache Kafka 3.9.0 Documentation – KRaft Mode & Producer/Consumer APIs (`https://kafka.apache.org/39/documentation/`).
3. Elasticsearch 8.17 Documentation – Mappings (`geo_point`, `geo_shape`, `date`) & Bulk API (`https://www.elastic.co/guide/en/elasticsearch/reference/8.17/index.html`).
4. Kibana 8.17 Documentation – Dashboards, Maps & Saved Objects API (`https://www.elastic.co/guide/en/kibana/8.17/index.html`).
5. Pandas, PyArrow, GeoPandas, Shapely, Matplotlib, and Pytest Official Documentation.
