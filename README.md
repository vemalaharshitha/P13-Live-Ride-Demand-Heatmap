# P-13: Live Ride-Demand Heatmap – A Real-Time Data Engineering Pipeline for Taxi Pickup Demand Analysis

**Course:** MDI3005 – Advanced Data Engineering  
**Dataset:** NYC TLC Yellow Taxi Trip Record Dataset (January 2025)  
**Architecture:** Historical Parquet Replay → Python Producer → Apache Kafka (KRaft) → Python Consumer & 5-Min Tumbling Windows → Elasticsearch 8.17.3 → Kibana 8.17.3

> **Important Scope Note:** This project replays historical NYC TLC Yellow Taxi trip records as an accelerated, simulated real-time event stream. It does **not** use live vehicle GPS telemetry and does **not** use Machine Learning, Deep Learning, or predictive models.

---

## 1. Project Title

**Live Ride-Demand Heatmap – A Real-Time Data Engineering Pipeline for Taxi Pickup Demand Analysis (P-13)**

## 2. Project Overview

P-13 is an end-to-end streaming data engineering pipeline built over seven structured phases. Starting from the raw NYC TLC January 2025 Yellow Taxi dataset (`3,475,226` trips), the system validates and enriches trip records with official taxi zone boundaries, replays cleaned events chronologically through Apache Kafka in KRaft mode, computes five-minute tumbling-window demand aggregates per pickup zone with deduplication and fault-tolerant checkpointing, stores results in Elasticsearch with geospatial mappings (`geo_point` and `geo_shape`), visualizes demand on two Kibana dashboards, benchmarks throughput and reliability under fault injection, and evaluates temporal, geographical, borough-wise, and high-demand patterns.

## 3. Abstract

Urban mobility systems generate high-volume trip records whose pickup demand shifts quickly across neighborhoods and time windows. Analyzing such records strictly in static batch mode hides short-term demand spikes and makes operational monitoring difficult. This project designs, implements, benchmarks, and evaluates an end-to-end streaming data engineering pipeline using Python, Pandas, PyArrow, Apache Kafka 3.9.0 (KRaft mode via Docker Compose), Elasticsearch 8.17.3, and Kibana 8.17.3. Historical January 2025 NYC Yellow Taxi data (`3,475,226` raw records; `3,330,984` valid records after removing `144,242` invalid trips) is replayed chronologically into Kafka, validated, deduplicated by `event_id`, aggregated into five-minute tumbling windows per pickup zone, and indexed idempotently into Elasticsearch. Isolated Phase 5 benchmarks demonstrate `100.0%` end-to-end data delivery (`55.42–111.68 events/s`), `10/10` reliability test passes, and `7/7` data-consistency checks with zero discrepancy. Phase 6 analytics over the live `600`-trip demonstration stream identify `66` active zones, `48` high-demand zone-windows (threshold `>= 5` trips per 5-minute window), and peak Manhattan share (`88.33%`), clearly contextualized against full-month January 2025 baselines.

## 4. Problem Statement

Taxi pickup demand fluctuates sharply over space and time. Traditional batch scripts process files long after trips finish and typically lack:
1. Event-time streaming ingestion and replay control.
2. Resilient handling of malformed JSON, missing fields, duplicate events, and broker or search-engine outages.
3. Short-window geospatial aggregation with idempotent persistence.
4. Interactive geographical heatmaps and analytical dashboards backed by verified, consistent metrics.

## 5. Project Objectives

1. Inspect, validate, clean, sort, and geographically enrich the January 2025 NYC Yellow Taxi dataset without modifying raw inputs.
2. Build a configurable, chronological Kafka producer that simulates real-time trip arrivals using accelerated replay pacing.
3. Implement a fault-tolerant Kafka consumer with schema validation, duplicate detection, five-minute event-time window aggregation, late-event policies, and state checkpointing.
4. Index zone boundaries (`geo_shape`) and demand windows (`geo_point`) into Elasticsearch using deterministic document IDs and manual commit-after-index guarantees.
5. Provision interactive Kibana dashboards for live heatmap monitoring and analytical evaluation.
6. Benchmark producer, consumer, and end-to-end throughput/latency and verify reliability across ten fault-injection scenarios.
7. Conduct statistical temporal, geographical, borough-wise, and high-demand analytics grounded strictly in real indexed data and benchmark outputs.

## 6. Proposed Solution

The solution decouples ingestion, processing, storage, and visualization into modular Python packages backed by a Dockerized Kafka–Elasticsearch–Kibana stack:
- **Offline Preprocessing (`preprocessing/`)**: Streams Parquet row groups via PyArrow to validate rules, remove `144,242` invalid rows, enrich zones from `taxi_zone_lookup.csv` and `taxi_zones.zip`, and produce sorted Parquet and WGS 84 GeoJSON artifacts.
- **Streaming Ingestion (`producer/`)**: Replays cleaned trips with `delay = Δt / replay_speed`, unique UUID `event_id` keys, JSON serialization, delivery callbacks, and restartable checkpoints.
- **Stream Processing (`consumer/`)**: Consumes from `taxi-trips`, validates fields, drops duplicates using an LRU `event_id` cache, aggregates into 5-minute tumbling windows, detects high-demand zones, checkpoints open windows, and commits Kafka offsets **only after** Elasticsearch persistence succeeds.
- **Search & Visualization (`elastic/`)**: Manages Elasticsearch mappings, bulk upsert with exponential backoff retries, and Kibana saved objects for two dashboards.
- **Evaluation (`benchmarks/`, `analytics/`, `tests/`)**: Provides isolated performance/reliability benchmarks, analytical reports and charts, and a `46`-test Pytest suite.

## 7. Technology Stack

| Layer | Technology | Version / Notes |
| --- | --- | --- |
| Language & Runtime | Python | 3.12 (`.venv` virtual environment) |
| Data Processing | Pandas, PyArrow, NumPy | Parquet streaming, tabular aggregation |
| Geospatial | GeoPandas, Shapely, GeoJSON | `EPSG:2263` → `EPSG:4326` boundary conversion |
| Message Broker | Apache Kafka (KRaft mode) | `apache/kafka:3.9.0` (no Zookeeper) |
| Kafka Client | `kafka-python-ng` | `>=2.2.2` |
| Search & Storage | Elasticsearch | `8.17.3` (single-node dev mode) |
| Visualization | Kibana | `8.17.3` (2 dashboards, 11 panels total) |
| Charts & Diagrams | Matplotlib | `>=3.8.0` |
| Containerization | Docker & Docker Compose | Persistent volumes `kafka_data`, `es_data` |
| Testing | Pytest | `>=8.0.0` (46 unit, artifact & integration tests) |

## 8. Dataset Description

### Full Raw Input Files (Unmodified)
- **`yellow_tripdata_2025-01.parquet`**: `3,475,226` rows, `20` columns, `4` row groups (`56.42 MB`).
- **`taxi_zone_lookup.csv`**: `265` zones (`Queens: 69`, `Manhattan: 69`, `Brooklyn: 61`, `Bronx: 43`, `Staten Island: 20`, `EWR: 1`, `Unknown: 1`, `N/A: 1`). `0` duplicate/missing `LocationID` values.
- **`taxi_zones.zip`**: ESRI Shapefile bundle (`.cpg`, `.dbf`, `.prj`, `.shp`, `.shx`) containing `263` valid geometries (`240` `Polygon`, `23` `MultiPolygon`) in `EPSG:2263`, reprojected to `EPSG:4326`. Zone IDs `264` (`Unknown`) and `265` (`Outside of NYC`) have no polygon geometry and are retained with null centroids.

### Phase 1 Validation & Cleaning Summary (Full January Dataset Scope)
- **Valid records retained:** `3,330,984` (`95.8494%`)
- **Invalid records removed:** `144,242` (`4.1506%`)
  - Negative or missing `fare_amount`: `144,118`
  - `tpep_pickup_datetime > tpep_dropoff_datetime`: `124`
  - Missing timestamps, invalid/unmapped location IDs, negative distance, or negative passenger count: `0`
- **Duplicate records:** `0`
- **Nullable `passenger_count`:** `540,149` missing values are tracked and preserved as null (valid under NYC TLC feeds).
- **Cleaned timestamp span:** `2024-12-31T20:47:55` to `2025-02-01T00:00:44` (`8,941` five-minute windows).
- **Core cleaned columns (7):** `tpep_pickup_datetime`, `tpep_dropoff_datetime`, `PULocationID`, `DOLocationID`, `passenger_count`, `trip_distance`, `fare_amount`.

## 9. System Architecture

![System Architecture](reports/phase7/system_architecture.png)

```text
yellow_tripdata_2025-01.parquet + taxi_zone_lookup.csv + taxi_zones.zip
   │  Phase 1: preprocessing/ (validate, clean, sort, WGS 84 GeoJSON)
   ▼
yellow_tripdata_2025-01_cleaned.parquet (3,330,984 sorted trips)
   │  Phase 2: producer/producer.py (accelerated chronological JSON replay)
   ▼
Apache Kafka 3.9.0 KRaft (Docker: p13-kafka, localhost:9092, topic: taxi-trips)
   │  Phase 3: consumer/consumer.py (validation, dedup, 5-min tumbling windows)
   ▼
Elasticsearch 8.17.3 (Docker: p13-elasticsearch, http://localhost:9200)
   ├── taxi-demand-windows (5-min zone aggregates, geo_point zone_centroid)
   └── taxi-zones (263 zone geo_shape polygons + centroids)
   │
   ▼
Kibana 8.17.3 (Docker: p13-kibana, http://localhost:5601)
   ├── NYC Live Ride-Demand Heatmap (7 panels)
   └── NYC Taxi Demand Analytics (4 panels)
```

Cross-cutting evaluation layers read from isolated test resources (`benchmarks/phase5_suite.py`) and live Elasticsearch indices (`analytics/phase6_analytics.py`) without altering production demonstration data.

## 10. Data-Flow Explanation

![Event-Processing and Data-Flow Workflow](reports/phase7/data_flow_diagram.png)

1. **Cleaned Trip Record**: Producer streams sorted rows from `data/processed/yellow_tripdata_2025-01_cleaned.parquet`.
2. **Event Serialization**: `producer/event_serializer.py` converts each row into JSON with a unique UUID `event_id`, ISO-8601 pickup/drop-off timestamps, nullable `passenger_count`, distance, fare, and Kafka message key `PULocationID`.
3. **Kafka Ingestion**: Producer paces delivery using `simulated_delay = actual_time_difference / replay_speed`, publishes with `acks=all`, handles delivery callbacks, and writes checkpoint JSON files.
4. **Event Validation**: `consumer/event_validator.py` safely parses JSON, verifies required fields, enforces `pickup <= dropoff`, checks valid zone IDs, rejects negative fares/distances/passengers, and logs rejected counts by reason without crashing.
5. **Deduplication & Watermark**: `consumer/window_aggregator.py` skips already-seen `event_id` values via an LRU cache and evaluates event-time watermarks (`allowed_lateness_seconds=60`) with configurable late-event policy (`drop`, `side_output`, or `accept_update`).
6. **5-Minute Tumbling Window Aggregation**: Groups trips by `(window_start, PULocationID)` to compute `trip_count`, `total_passengers`, `known_passenger_trips`, `null_passenger_trips`, distance/fare sums and averages, `is_high_demand`, and `demand_level`.
7. **Idempotent Elasticsearch Indexing**: `elastic/es_indexer.py` performs bulk upserts using deterministic `_id = {window_start}_{PULocationID}`, retries transient connection errors with exponential backoff, and omits null `zone_centroid` fields (`264`, `265`).
8. **Commit, State & Visualization**: `consumer_state.json` preserves open windows, Kafka offsets are committed manually **only after** Elasticsearch indexing succeeds, and Kibana queries the indexed documents in real time.

## 11. Project Directory Structure

```text
P13_Ride_Demand_Heatmap/
├── analytics/                  # Phase 6 analytics engine & 10-chart generator
│   ├── __init__.py
│   ├── phase6_analytics.py
│   └── phase6_charts.py
├── benchmarks/                 # Phase 5 isolated performance & reliability suite
│   ├── __init__.py
│   ├── phase5_charts.py
│   └── phase5_suite.py
├── config/                     # Shared path & logging settings
│   ├── __init__.py
│   └── settings.py
├── consumer/                   # Phase 3 Kafka consumer, validator & aggregator
│   ├── __init__.py
│   ├── consumer.py
│   ├── consumer_config.py
│   ├── event_validator.py
│   └── window_aggregator.py
├── data/
│   ├── raw/                    # Raw dataset inputs (discovered dynamically)
│   └── processed/              # Cleaned Parquet, GeoJSON, JSONL & checkpoints
├── elastic/                    # Phase 4 ES mappings, indexer & Kibana setup
│   ├── __init__.py
│   ├── es_config.py
│   ├── es_indexer.py
│   ├── es_mappings.py
│   └── kibana_setup.py
├── notebooks/
│   └── inspect_dataset.py
├── preprocessing/              # Phase 1 inspector, validator, cleaner & mapper
│   ├── __init__.py
│   ├── data_cleaner.py
│   ├── data_inspector.py
│   ├── data_validator.py
│   └── zone_mapper.py
├── producer/                   # Phase 2 chronological Kafka replay producer
│   ├── __init__.py
│   ├── event_serializer.py
│   ├── producer.py
│   └── replay_config.py
├── reports/
│   ├── *.png, *.json           # Phase 1 inspection, validation & mapping reports
│   ├── phase5/                 # 5 CSVs, 5 PNGs, PHASE5_REPORT.md
│   ├── phase6/                 # 5 CSVs, JSON summary, 10 PNGs, PHASE6_REPORT.md
│   └── phase7/                 # Architecture diagrams, final report, demo guide,
│       └── screenshots/        # checklist, presentation & screenshot guide
├── tests/                      # 46 automated Pytest tests (Phases 1–6)
│   ├── test_consumer.py
│   ├── test_elasticsearch.py
│   ├── test_kafka_integration.py
│   ├── test_phase1.py
│   ├── test_phase5.py
│   ├── test_phase6.py
│   └── test_producer.py
├── docker-compose.yml
├── requirements.txt
└── README.md
```

## 12. Phase-Wise Implementation

| Phase | Focus Area | Status | Key Outputs |
| --- | --- | --- | --- |
| Phase 1 | Dataset Inspection & Preparation | Completed | Cleaned/enriched Parquet, GeoJSON, validation reports, 5 charts |
| Phase 2 | Apache Kafka Producer Development | Completed | Docker KRaft Kafka, `taxi-trips` topic, replay producer, unit & integration tests |
| Phase 3 | Consumer & 5-Min Window Aggregation | Completed | Validator, LRU dedup, tumbling windows, high-demand detector, checkpointing |
| Phase 4 | Elasticsearch & Kibana Dashboard | Completed | `taxi-demand-windows` & `taxi-zones` indices, bulk indexer, 7-panel heatmap dashboard |
| Phase 5 | Reliability & Performance Testing | Completed | 5 CSVs, 5 PNGs, `10/10` reliability PASS, `7/7` consistency PASS, `PHASE5_REPORT.md` |
| Phase 6 | Analytics & Evaluation | Completed | 5 CSVs, JSON summary, 10 PNGs, 4-panel analytics dashboard, `PHASE6_REPORT.md` |
| Phase 7 | Documentation & Final Demonstration | Completed (screenshots pending manual capture) | Architecture diagrams, `FINAL_PROJECT_REPORT.md`, `DEMO_GUIDE.md`, checklist, presentation outline |

## 13. Kafka Producer Implementation

- Located in `producer/producer.py`, `producer/event_serializer.py`, and `producer/replay_config.py`.
- Streams cleaned Parquet records in configurable batches (`--batch-size`, default `50000`).
- Supports `--replay-speed`, `--start-time`, `--end-time`, `--max-records`, `--start-offset`, `--resume`, and `--checkpoint-file`.
- Serializes nullable `passenger_count` safely as JSON `null`, attaches a UUID `event_id`, logs live throughput and delivery errors, and shuts down cleanly on Ctrl+C (`SIGINT`/`SIGTERM`).

## 14. Consumer and Aggregation Implementation

- Located in `consumer/consumer.py`, `consumer/event_validator.py`, `consumer/window_aggregator.py`, and `consumer/consumer_config.py`.
- Connects with manual offset commits (`enable_auto_commit=False`).
- Validates JSON syntax, schema completeness, timestamp ordering, location IDs, and non-negative numeric values.
- Deduplicates `event_id` values, enforces event-time watermarks, computes 5-minute zone demand windows, flags high demand (`--high-demand-threshold`, default `10`; demo stream configured at `5`), and supports `--state-file` / `--resume-state` persistence across restarts.
- Includes Windows `kafka-python-ng` closed-selector FD recovery inside `_poll_safely()` and defers Kafka offset commits until window outputs are safely persisted.

## 15. Elasticsearch Indexing

- Docker service `p13-elasticsearch` (`elasticsearch:8.17.3`, single-node, `-Xms512m -Xmx512m`, persistent volume `es_data`).
- **`taxi-demand-windows`** (`109` demo docs): `document_id` (`keyword`), `@timestamp` / `window_start` / `window_end` (`date`), `PULocationID` (`integer`), `pickup_zone` (`keyword` + `.text`), `pickup_borough` (`keyword`), `trip_count` / passenger fields (`integer`), distance/fare totals and averages (`double`), `is_high_demand` (`boolean`), `demand_level` (`keyword`), `zone_centroid` (`geo_point`, omitted when null).
- **`taxi-zones`** (`263` docs): `LocationID` (`integer`), `Zone` / `Borough` / `service_zone` (`keyword`), `geometry` (`geo_shape`), `zone_centroid` (`geo_point`).

## 16. Kibana Dashboards

- **Original Dashboard — `NYC Live Ride-Demand Heatmap` (`7` panels):**  
  `http://localhost:5601/app/dashboards#/view/p13-nyc-live-ride-demand-heatmap`  
  Panels: Total Trips & Active Zones KPI, High-Demand Zones metric, NYC Pickup Demand Geographic Heatmap, Top 10 Pickup Zones, Five-Minute Pickup Demand Trend, Borough Demand Comparison, and High-Demand Zone Windows table.
- **Companion Analytics Dashboard — `NYC Taxi Demand Analytics` (`4` panels):**  
  `http://localhost:5601/app/dashboards#/view/p13-nyc-taxi-demand-analytics`  
  Panels: Peak-Demand Windows, Borough-Wise Demand Distribution, High-Demand Zone Frequency, and Demand Contribution by Zone.
- Both dashboards share data views `p13-taxi-demand-windows` and `p13-taxi-zones`.

## 17. Reliability and Performance Testing (Phase 5 – Isolated Benchmark Scope)

All Phase 5 benchmarks ran on isolated ephemeral Kafka topics (`p13-p5-*`) and indices (`taxi-demand-windows-p5-*`) so demonstration data was never modified.

| Stage | Scenario | Config | Throughput (events/s) | Avg Latency (ms/event) | Delivery / Result |
| --- | --- | --- | --- | --- | --- |
| Producer | `prod_1` | `100x`, `n=200` | `67.46` | `14.8243` | `100.0%` (`0` failed) |
| Producer | `prod_2` | `1000x`, `n=500` | `160.75` | `6.2208` | `100.0%` (`0` failed) |
| Producer | `prod_3` | `10000x`, `n=1000` | `185.77` | `5.3830` | `100.0%` (`0` failed) |
| Producer | `prod_4` | `100000x`, `n=2000` | `213.04` | `4.6939` | `100.0%` (`0` failed) |
| Consumer | `cons_1` | `JSONL_ONLY`, `n=500` | `988.25` | `1.0119` | `100.0%` |
| Consumer | `cons_2` | `JSONL_ONLY`, `n=1000` | `3053.91` | `0.3274` | `100.0%` |
| Consumer | `cons_3` | `JSONL_ONLY`, `n=2000` | `8461.35` | `0.1182` | `100.0%` |
| Consumer | `cons_4` | `ES+JSONL`, `n=1000` | `164.33` | `6.0853` | `100.0%` (`168` docs) |
| End-to-End | `e2e_1` | `10000x`, `n=250` | `55.42` | `18.0449` | `100.0%` (`53` docs) |
| End-to-End | `e2e_2` | `10000x`, `n=500` | `111.68` | `8.9543` | `100.0%` (`100` docs) |
| End-to-End | `e2e_3` | `100000x`, `n=1000` | `104.47` | `9.5722` | `100.0%` (`168` docs) |

- **Reliability Scenarios (`reports/phase5/reliability_test_results.csv`):** **`10 / 10 (100.0%) PASS`** — duplicates (`REL-01`), invalid JSON (`REL-02`), missing fields (`REL-03`), invalid timestamps (`REL-04`), negative fares (`REL-05`), consumer restart (`REL-06`), Kafka poll interruption recovery (`REL-07`), Elasticsearch outage retry & deferred commit (`REL-08`), state checkpoint resume (`REL-09`), and reprocessing idempotency (`REL-10`).
- **Data Consistency (`reports/phase5/data_consistency_report.csv`):** **`7 / 7 (100.0%) PASS`** (`500` sent = `500` Kafka msgs = `500` unique IDs = `500` consumer trips = `500` ES trips across `100` unique docs, `0` incomplete open windows).

## 18. Analytics and Evaluation (Phase 6)

Findings keep experimental scopes strictly separated:

- **600-Trip Demonstration Stream Scope (`taxi-demand-windows`, `109` docs):**
  - **Windows:** `2` five-minute windows (`2025-01-01T00:05:00`–`00:10:00`: **`370`** trips, `61` active zones, `30` high-demand; `00:10:00`–`00:15:00`: **`230`** trips, `48` active zones, `18` high-demand, truncated at replay cap). Mean = `300.0` trips/window (std dev `98.99`).
  - **Zones:** `66` active of `265` catalog zones (`24.91%`). Top 10 account for `262 / 600` (`43.67%`), led by `Greenwich Village South (#114)` (`36`, `6.0%`), `JFK Airport (#132)` (`31`, `5.17%`), `Lincoln Square East (#142)` (`29`, `4.83%`), `Midtown Center (#161)` (`26`, `4.33%`), and `LaGuardia Airport (#138)` (`24`, `4.0%`).
  - **Boroughs:** `Manhattan` `530` (`88.33%`), `Queens` `62` (`10.33%`), `Brooklyn` `7` (`1.17%`), `N/A` `1` (`0.17%`, ID `265`). `Bronx`, `Staten Island`, `Unknown`, and `EWR` had `0` pickups in this 10-minute slice.
  - **High-Demand (threshold `>= 5`):** `48 / 109` zone-windows (`44.04%`, `486` trips / `81.0%`) across `31` unique zones (`17` zones high-demand in both windows; max single zone-window = `24` pickups in `Greenwich Village South` at `00:05`).
- **Full January 2025 Cleaned Dataset Baseline Scope (`3,330,984` trips):**
  - `8,941` five-minute windows; mean `372.55` trips/window; peak 5-minute window `1,103` trips (`2025-01-16T18:20:00`); peak hour `18:00` (`254,014` trips) vs trough hour `04:00` (`18,526` trips).

Generated artifacts in `reports/phase6/`: `5` CSVs, `phase6_summary.json`, `PHASE6_REPORT.md`, and `10` PNG charts.

## 19. Installation Instructions (Windows PowerShell)

```powershell
# 1. Navigate to the project directory
Set-Location "C:\Users\Harshitha\OneDrive\Documents\Live Ride\P13_Ride_Demand_Heatmap"

# 2. Create and activate the virtual environment (if not already present)
python -m venv .venv
.\.venv\Scripts\Activate.ps1

# 3. Install Python dependencies
python -m pip install -r requirements.txt
```

Docker Desktop must be installed and running for Kafka, Elasticsearch, and Kibana.

## 20. Execution Instructions

See [reports/phase7/DEMO_GUIDE.md](reports/phase7/DEMO_GUIDE.md) for the complete 16-step live walkthrough.

```powershell
# Start Kafka, Elasticsearch, and Kibana (preserves persistent volumes)
docker compose up -d

# Provision Kibana data views and both dashboards
.\.venv\Scripts\python.exe -m elastic.kibana_setup

# Run consumer with Elasticsearch indexing & state checkpointing
.\.venv\Scripts\python.exe -m consumer.consumer --group-id p13-phase4-es-consumer --auto-offset-reset earliest --high-demand-threshold 5 --enable-elasticsearch --state-file data\processed\consumer_state.json --resume-state

# Replay a small demonstration sample via the producer
.\.venv\Scripts\python.exe -m producer.producer --start-time "2025-01-01T00:05:00" --max-records 600 --replay-speed 10000 --checkpoint-file data\processed\demo_producer_checkpoint.json

# Run Phase 5 benchmarks & reliability suite (isolated topics/indices)
.\.venv\Scripts\python.exe -m benchmarks.phase5_suite

# Run Phase 6 analytics & 10 charts
.\.venv\Scripts\python.exe -m analytics.phase6_analytics

# Stop services safely (NEVER use `docker compose down -v` if you want to keep data)
docker compose stop
```

## 21. Testing Instructions

```powershell
# Unit & artifact regression suite (no live services required)
.\.venv\Scripts\python.exe -m pytest tests/ -v

# Full regression + live Kafka, Elasticsearch, Kibana, Phase 5 & Phase 6 integration tests
$env:RUN_KAFKA_INTEGRATION="1"
$env:RUN_ELASTIC_INTEGRATION="1"
$env:RUN_PHASE5_INTEGRATION="1"
$env:RUN_PHASE6_INTEGRATION="1"
.\.venv\Scripts\python.exe -m pytest tests/ -v
```

Latest verified test results:
- **Unit & artifact suite:** `41 passed, 5 skipped in 6.64s`
- **Full live integration & regression suite:** `46 passed in 22.57s`

## 22. Results and Observations

- All `3,330,984` valid trips retain chronological ordering and valid zone mappings.
- Idempotent Elasticsearch upserts and commit-after-persistence prevent duplicate documents and silent data loss during restarts or transient outages (`10/10` reliability PASS, `7/7` consistency PASS, `100.0%` E2E delivery).
- Synchronous Elasticsearch bulk indexing + refresh dominates consumer latency (`6.0853 ms/event` vs `0.1182–1.0119 ms/event` in-memory/JSONL), demonstrating a clear storage-sink bottleneck relative to Kafka consumption speed.
- Early-morning demand (`2025-01-01T00:05:00`) concentrates heavily in Manhattan (`88.33%`) and Queens airports (`JFK`, `LaGuardia`), while `31` zones drive `81.0%` of total demo pickups.

## 23. Limitations

- **Simulated streaming:** Replays historical Parquet records rather than consuming live taxi GPS streams.
- **Narrow demonstration window:** The live `taxi-demand-windows` index holds `600` replayed trips (`10` minutes), so `Bronx`, `Staten Island`, `Unknown`, and `EWR` show zero pickups and the second 5-minute window is truncated mid-window.
- **Development-scale topology:** Single-broker Kafka (`partitions=1`, `replication-factor=1`) and single-node Elasticsearch (`512m` JVM heap) without TLS/authentication.
- **Manual screenshots:** Automated browser screenshot capture could not run because Chrome remote debugging was unavailable; see [reports/phase7/screenshots/README.md](reports/phase7/screenshots/README.md).

## 24. Future Enhancements

- Scale Kafka to multiple brokers/partitions keyed by `PULocationID` and Elasticsearch to a multi-node cluster with ILM retention policies.
- Enable TLS, authentication, and RBAC for Kafka, Elasticsearch, and Kibana.
- Replay multi-day or full-month slices into a dedicated index to visualize outer-borough and weekday/weekend demand patterns in Kibana.
- Add dead-letter queue (DLQ) Kafka topics for rejected events and Prometheus/Grafana metrics exporting.

## 25. Conclusion

P-13 successfully demonstrates a reproducible, fault-tolerant, and thoroughly tested streaming data engineering pipeline for NYC Yellow Taxi pickup demand analysis. Across seven phases, the system delivers validated preprocessing, accelerated Kafka replay, deduplicated five-minute tumbling-window aggregation, idempotent Elasticsearch geospatial indexing, dual Kibana dashboards, verified reliability and performance benchmarks, and grounded statistical analytics.

---

### Additional Phase 7 Deliverables
- [Final Project Report](reports/phase7/FINAL_PROJECT_REPORT.md)
- [Execution & Demonstration Guide](reports/phase7/DEMO_GUIDE.md)
- [Submission Checklist](reports/phase7/SUBMISSION_CHECKLIST.md)
- [Presentation Outline (12 Slides)](reports/phase7/PRESENTATION_OUTLINE.md)
- [Manual Screenshot Capture Guide](reports/phase7/screenshots/README.md)
