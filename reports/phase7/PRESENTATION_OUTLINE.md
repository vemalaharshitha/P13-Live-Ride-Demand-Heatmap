# P-13 Presentation Outline (12 Slides)

**Project:** Live Ride-Demand Heatmap – A Real-Time Data Engineering Pipeline for Taxi Pickup Demand Analysis  
**Course:** MDI3005 – Advanced Data Engineering

---

### Slide 1 – Title and Team Details
- Project Title: **P-13: Live Ride-Demand Heatmap**
- Subtitle: *A Real-Time Data Engineering Pipeline for Taxi Pickup Demand Analysis*
- Course: `MDI3005 – Advanced Data Engineering`
- **Team Members / Roll Numbers:** *(To be filled by team before submission — not invented in repository)*
- **Faculty / Guide Name:** *(To be filled by team before submission)*

### Slide 2 – Abstract
- End-to-end streaming data engineering pipeline over January 2025 NYC Yellow Taxi data (`3.48M` raw, `3.33M` cleaned trips).
- Replays historical records chronologically through Apache Kafka, validates and aggregates into 5-minute tumbling windows, stores idempotently in Elasticsearch, and visualizes in Kibana.
- Delivers `100.0%` E2E delivery, `10/10` reliability tests passing, `7/7` consistency checks passing, and grounded statistical analytics (no live GPS, no ML).

### Slide 3 – Problem Statement
- Pickup demand changes rapidly across NYC taxi zones and time windows.
- Static batch scripts fail to handle streaming ingestion, malformed payloads, duplicate events, and infrastructure outages.
- Need a fault-tolerant, idempotent streaming pipeline feeding live geographical heatmaps.

### Slide 4 – Objectives and Proposed Solution
- **Objectives:** Clean & geo-enrich NYC TLC data; replay via Kafka; validate, deduplicate & aggregate into 5-minute windows; index idempotently in Elasticsearch; visualize in Kibana; benchmark reliability & performance; evaluate demand patterns.
- **Proposed Solution:** Decoupled Python + Docker Compose stack (`Kafka 3.9.0 KRaft` → `Consumer` → `Elasticsearch 8.17.3` → `Kibana 8.17.3`).

### Slide 5 – Dataset and Preprocessing (Phase 1)
- **Raw Dataset:** `yellow_tripdata_2025-01.parquet` (`3,475,226` rows, `20` cols), `taxi_zone_lookup.csv` (`265` zones), `taxi_zones.zip` (`263` polygons in `EPSG:2263` → `EPSG:4326`).
- **Cleaning Results:** `3,330,984` valid (`95.85%`), `144,242` removed (`144,118` negative/missing fare, `124` pickup > dropoff), `0` duplicates.
- **Null Handling:** `540,149` missing `passenger_count` preserved; IDs `264`/`265` have no polygons.
- *Visual:* `reports/01_pickups_by_hour.png`, `reports/05_missing_value_summary.png`.

### Slide 6 – Literature Review & Technical Foundation
- **Publish–Subscribe Logs:** Apache Kafka KRaft mode eliminates ZooKeeper and provides durable, replayable event streams.
- **Event-Time Windowing:** Non-overlapping 5-minute tumbling windows with bounded watermarks handle out-of-order arrivals.
- **Idempotency & At-Least-Once:** Manual offset commit after Elasticsearch bulk upsert with deterministic `_id = {window_start}_{PULocationID}`.
- **Geospatial Analytics:** Elasticsearch `geo_shape` + `geo_point` mappings power interactive Kibana Maps.

### Slide 7 – System Methodology (Phases 2–4)
- **Producer:** Chronological Parquet batch reader, JSON + UUID `event_id`, replay pacing `Δt / replay_speed`, `acks=all`, checkpoints.
- **Consumer:** Safe JSON validation, LRU `event_id` deduplication, 5-minute window aggregation, high-demand flagging, `consumer_state.json` recovery.
- **Storage & UI:** Elasticsearch bulk upsert with retry backoff; Kibana `7`-panel heatmap dashboard + `4`-panel analytics dashboard.

### Slide 8 – System Architecture & Data Flow
- *Visuals:* `reports/phase7/system_architecture.png` and `reports/phase7/data_flow_diagram.png`.
- Highlight Docker Compose services (`p13-kafka`, `p13-elasticsearch`, `p13-kibana`), persistent volumes (`kafka_data`, `es_data`), and isolated evaluation layers.

### Slide 9 – Kibana Dashboards and Analytics (Phases 4 & 6)
- **600-Trip Demo Stream (`taxi-demand-windows`: `109` docs):**
  - `66` active zones / `265` (`24.91%`), `48` high-demand zone-windows (`threshold >= 5`, `81.0%` of trips).
  - Top zone: `Greenwich Village South (#114)` (`36` trips); Top borough: `Manhattan` (`530`, `88.33%`).
  - Peak demo window: `2025-01-01T00:05:00`–`00:10:00` (`370` trips) vs full-month mean (`372.55`) & peak (`1,103`).
- *Visuals:* `reports/phase6/01_five_minute_taxi_demand_trend.png`, `02_top_10_busiest_pickup_zones.png`, `09_demand_contribution_by_borough.png` (+ manual Kibana screenshots once captured).

### Slide 10 – Performance and Reliability Results (Phase 5)
- **Throughput:** Producer `67.46–213.04 events/s`; Consumer `988.25–8,461.35 events/s` (`JSONL_ONLY`) vs `164.33 events/s` (`ES+JSONL`); End-to-End `55.42–111.68 events/s` (`8.95–18.04 ms/event`, `100.0%` delivery).
- **Reliability:** `10 / 10 (100.0%)` scenarios PASS (bad JSON, duplicates, restart, Kafka/ES outages, checkpoints, reprocessing).
- **Consistency:** `7 / 7 (100.0%)` PASS (`500/500` trips, `0` discrepancy).
- *Visuals:* `reports/phase5/01_producer_throughput.png`, `04_end_to_end_latency.png`, `05_reliability_test_results.png`.

### Slide 11 – Limitations and Future Enhancements
- **Limitations:** Historical replay (no live GPS); 10-minute / 600-trip demo window leaves outer boroughs empty; single-node local Docker topology; manual screenshot capture pending.
- **Future Work:** Multi-broker Kafka partitions, multi-node Elasticsearch with ILM, TLS/RBAC security, DLQ topic for rejected events, multi-day replay.

### Slide 12 – Conclusion & Q&A
- Successfully built, benchmarked, and documented a reliable, reproducible streaming data engineering pipeline for taxi pickup demand analysis.
- All `46 / 46` automated unit, artifact, and live integration tests pass.
- Thank you — Questions?
