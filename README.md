<div align="center">

# P-13: Live Ride-Demand Heatmap

A real-time data engineering pipeline for NYC taxi pickup demand analysis.

[**Harshitha V R**](https://github.com/vemalaharshitha) (`23MID0378`) · [**Bhuvanesh B**](https://github.com/BHUVANESH-23MID0384) (`23MID0384`) · MDI3005 – Advanced Data Engineering

</div>

> **Scope:** Replays historical January 2025 NYC Yellow Taxi records as a simulated real-time event stream. No live GPS telemetry or Machine Learning is used.

---

## Architecture

![P-13 End-to-End Streaming Pipeline](reports/phase7/pipeline_overview.png)

| Component | Role |
| :--- | :--- |
| **Data preprocessing** | Cleans records, maps taxi zones, converts boundaries to WGS 84 (`EPSG:4326`) |
| **Python producer** | Replays trips chronologically as JSON events with UUID `event_id` and checkpoints |
| **Apache Kafka 3.9.0 (KRaft)** | Transports events on topic `taxi-trips` (no Zookeeper) |
| **Python consumer** | Validates, deduplicates, computes 5-minute tumbling windows (`60s` watermark), commits after ES |
| **Elasticsearch 8.17.3** | Stores `taxi-zones` (`263` `geo_shape` polygons) and `taxi-demand-windows` (`geo_point`) |
| **Kibana 8.17.3** | Displays live heatmaps and demand analytics dashboards |

---

## Kibana Dashboards

> Kibana displays timestamps in the browser's local time zone (`00:05 UTC` appears as `05:35 IST`).

### NYC Live Ride-Demand Heatmap (7 Panels)
![NYC Live Ride-Demand Heatmap Dashboard](reports/phase7/screenshots/01_live_heatmap_dashboard_full.jpg)

### NYC Taxi Demand Analytics (4 Panels)
![NYC Taxi Demand Analytics Dashboard](reports/phase7/screenshots/08_analytics_dashboard_full.png)

---

## Dataset & Cleaning

Source: [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) — Yellow Taxi, January 2025.

| Metric | Value |
| :--- | ---: |
| Original records | `3,475,226` |
| Invalid records removed | `144,242` (`144,118` fares, `124` timestamps) |
| Cleaned records retained | **`3,330,984` (`95.85%`)** |
| Full-row duplicates (`20` raw cols) | `0` |

Missing `passenger_count` values (`540,149`) are kept as nullable.

---

## Results

### Demand Analytics (Full January 2025 Dataset)

| Metric | Result |
| :--- | :--- |
| Five-minute windows | `8,941` |
| Average pickups / window | `372.55` |
| Peak five-minute window | `1,103` pickups (`2025-01-16 18:20`) |
| Busiest / quietest hour | `18:00` (`254,014`) / `04:00` (`18,526`) |
| Busiest pickup zone | `Midtown Center` (`164,190`) |
| Manhattan share | `89.14%` |

### Performance & Reliability (Isolated Phase 5 Benchmarks)

| Stage | Throughput | Avg Latency | Status |
| :--- | :---: | :---: | :---: |
| Kafka producer | `67.46 – 213.04 ev/s` | `4.69 – 14.82 ms` | `100.0%` |
| Consumer (`JSONL_ONLY`) | `988.25 – 8,461.35 ev/s` | `0.12 – 1.01 ms` | `100.0%` |
| Consumer (`ES+JSONL`) | `164.33 ev/s` | `6.09 ms` | `100.0%` |
| End-to-end pipeline | `55.42 – 111.68 ev/s` | `8.95 – 18.04 ms` | `100.0%` |

- **Reliability scenarios:** `10 / 10 PASS`
- **Data consistency:** `7 / 7 PASS` (`500` trips sent → `500` aggregated → `500` indexed)
- **Automated tests:** `46 / 46` pytest passing

---

## Quick Start

```powershell
# 1. Install dependencies
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt

# 2. Start Kafka, Elasticsearch and Kibana
docker compose up -d

# 3. Clean data & build zone boundaries (raw files in data/raw/)
.\.venv\Scripts\python.exe -m preprocessing.data_cleaner
.\.venv\Scripts\python.exe -m preprocessing.zone_mapper

# 4. Provision Kibana dashboards
.\.venv\Scripts\python.exe -m elastic.kibana_setup

# 5. Start consumer (Terminal A)
.\.venv\Scripts\python.exe -m consumer.consumer --group-id p13-demo-live-consumer --auto-offset-reset latest --high-demand-threshold 5 --enable-elasticsearch --state-file data\processed\consumer_state.json --resume-state

# 6. Replay sample trips via producer (Terminal B)
.\.venv\Scripts\python.exe -m producer.producer --start-time "2025-01-01T00:05:00" --max-records 600 --replay-speed 10000 --checkpoint-file data\processed\demo_producer_checkpoint.json
```

Open Kibana at <http://localhost:5601>. Stop containers safely with `docker compose stop` (do **not** use `docker compose down -v`).

### Run Tests

```powershell
$env:RUN_KAFKA_INTEGRATION="1"; $env:RUN_ELASTIC_INTEGRATION="1"; $env:RUN_PHASE5_INTEGRATION="1"; $env:RUN_PHASE6_INTEGRATION="1"
.\.venv\Scripts\python.exe -m pytest tests/ -v
```

---

## Contributors

| Name | Register No. | GitHub |
| :--- | :--- | :--- |
| **Harshitha V R** | `23MID0378` | [@vemalaharshitha](https://github.com/vemalaharshitha) |
| **Bhuvanesh B** | `23MID0384` | [@BHUVANESH-23MID0384](https://github.com/BHUVANESH-23MID0384) |
