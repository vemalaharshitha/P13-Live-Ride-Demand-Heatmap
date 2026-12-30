<div align="center">

# 🚕 P-13: Live Ride-Demand Heatmap

### A Real-Time Data Engineering Pipeline for NYC Taxi Pickup Demand Analysis

[![Course](https://img.shields.io/badge/Course-MDI3005%20Advanced%20Data%20Engineering-0f172a?style=for-the-badge)](https://github.com/vemalaharshitha/P13-Live-Ride-Demand-Heatmap)
[![Python](https://img.shields.io/badge/Python-3.12-2563eb?style=for-the-badge&logo=python&logoColor=white)](https://www.python.org/)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-3.9.0%20KRaft-231f20?style=for-the-badge&logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![Elasticsearch](https://img.shields.io/badge/Elasticsearch-8.17.3-005571?style=for-the-badge&logo=elasticsearch&logoColor=white)](https://www.elastic.co/elasticsearch)
[![Kibana](https://img.shields.io/badge/Kibana-8.17.3-e8478b?style=for-the-badge&logo=kibana&logoColor=white)](https://www.elastic.co/kibana)
[![Tests](https://img.shields.io/badge/Pytest-46%20Passed-0d9488?style=for-the-badge&logo=pytest&logoColor=white)](tests/)

**Course:** MDI3005 – Advanced Data Engineering  
**Team:** [**Harshitha V R**](https://github.com/vemalaharshitha) (`23MID0378`) · [**Bhuvanesh B**](https://github.com/BHUVANESH-23MID0384) (`23MID0384`)

> **Scope:** Replays historical January 2025 NYC Yellow Taxi trips as a simulated real-time event stream. The pipeline does **not** use live GPS telemetry or Machine Learning.

[Architecture](#-architecture) •
[Live Dashboards](#-kibana-dashboards) •
[Dataset](#-dataset--cleaning) •
[Results](#-results--performance) •
[Quick Start](#-getting-started) •
[Notebooks](#-google-colab-notebooks)

</div>

---

## 📌 Key Highlights

| Dataset & Cleaning | Streaming & Reliability | Analytics (Jan 2025) | Verification |
| :---: | :---: | :---: | :---: |
| **`3,475,226`** raw trips | **`100.0%`** E2E delivery | **`8,941`** 5-min windows | **`46 / 46`** pytest passing |
| **`3,330,984`** valid (`95.85%`) | **`10 / 10`** reliability PASS | **`1,103`** peak 5-min trips | **`2`** Kibana dashboards |
| **`144,242`** invalid removed | **`7 / 7`** consistency PASS | **`89.14%`** Manhattan share | **`3`** Colab notebooks |
| **`263`** WGS 84 polygons | **`213.04 ev/s`** producer peak | **`Midtown Center`** top zone | **`0`** data-loss incidents |

---

## 🏗 Architecture

<p align="center">
  <img src="reports/phase7/pipeline_overview.png" alt="P-13 End-to-End Streaming Pipeline" width="100%"/>
</p>

| Component | Role |
| :--- | :--- |
| **Data preprocessing** | Cleans records, adds zone names, converts boundaries to WGS 84 (`EPSG:4326`) |
| **Python producer** | Replays trips in chronological order as JSON events with UUID `event_id` & checkpoints |
| **Apache Kafka 3.9.0 (KRaft)** | Stores and transports events on topic `taxi-trips` (no Zookeeper) |
| **Python consumer** | Validates, deduplicates, aggregates 5-min tumbling windows (`60s` watermark), commits after ES |
| **Elasticsearch 8.17.3** | Stores `taxi-zones` (`263` `geo_shape` polygons) & `taxi-demand-windows` (`geo_point`, deterministic `_id`) |
| **Kibana 8.17.3** | Displays the live geographical heatmap & companion analytics dashboards |

<details>
<summary><b>🔍 View Detailed System Architecture & Event-Processing Flow Diagrams</b></summary>

<p align="center">
  <img src="reports/phase7/system_architecture.png" alt="P-13 Detailed System Architecture" width="96%"/>
</p>

<p align="center">
  <img src="reports/phase7/data_flow_diagram.png" alt="P-13 Event-Processing Data Flow" width="96%"/>
</p>

</details>

---

## 🗺 Kibana Dashboards

> **Timezone Note:** Kibana displays timestamps in the browser's local time zone by default. In IST, `00:05 UTC` appears as `05:35`.

### 1. NYC Live Ride-Demand Heatmap (7 Panels)
`http://localhost:5601/app/dashboards#/view/p13-nyc-live-ride-demand-heatmap`

<p align="center">
  <img src="reports/phase7/screenshots/01_live_heatmap_dashboard_full.jpg" alt="NYC Live Ride-Demand Heatmap Dashboard in Kibana" width="100%"/>
</p>

### 2. NYC Taxi Demand Analytics (4 Panels)
`http://localhost:5601/app/dashboards#/view/p13-nyc-taxi-demand-analytics`

<p align="center">
  <img src="reports/phase7/screenshots/08_analytics_dashboard_full.png" alt="NYC Taxi Demand Analytics Dashboard in Kibana" width="100%"/>
</p>

| Dashboard | Panels | Coverage |
| :--- | :---: | :--- |
| **NYC Live Ride-Demand Heatmap** | **`7`** | Total Trips & Active Zones KPI, High-Demand Zones metric, NYC Geographic Heatmap, Top 10 Pickup Zones, 5-Min Trend, Borough Comparison, High-Demand Table |
| **NYC Taxi Demand Analytics** | **`4`** | Peak-Demand Windows, Borough-Wise Demand Distribution donut, High-Demand Zone Frequency, Demand Contribution by Zone table |

---

## 📂 Dataset & Cleaning

Source: [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) — **Yellow Taxi, January 2025** (`yellow_tripdata_2025-01.parquet`, `taxi_zone_lookup.csv` [`265` entries], `taxi_zones.zip` [`263` polygons]).

| Metric | Value |
| :--- | ---: |
| Original records | `3,475,226` |
| Original columns | `20` |
| Negative or missing fares removed | `144,118` |
| Pickup-after-drop-off records removed | `124` |
| Total records removed | `144,242` |
| **Cleaned records retained** | **`3,330,984` (`95.85%`)** |
| Full-row duplicates (`20` raw cols) | `0` |

Missing `passenger_count` values (`540,149`) are preserved as nullable because the pickup still represents valid demand.

---

## 📊 Results & Performance

### Demand Analytics — Full January 2025 Dataset (`3,330,984` trips)

| Metric | Result |
| :--- | :--- |
| Five-minute windows | `8,941` |
| Average pickups per window | `372.55` |
| Peak five-minute window | `1,103` pickups (`2025-01-16 18:20`) |
| Busiest hour | `18:00` (`254,014` pickups) |
| Quietest hour | `04:00` (`18,526` pickups) |
| Busiest pickup zone | `Midtown Center` (`164,190` pickups) |
| Manhattan share of pickups | `89.14%` |

### Throughput & Reliability — Isolated Phase 5 Benchmarks

| Component | Scenario | Throughput | Avg Latency | Result |
| :--- | :--- | :---: | :---: | :---: |
| **Kafka producer** | `100x` (`n=200`) → `100,000x` (`n=2,000`) | `67.46 – 213.04 ev/s` | `4.69 – 14.82 ms` | `100.0%` (`0` failed) |
| **Consumer (`JSONL_ONLY`)** | `n=500` → `n=2,000` | `988.25 – 8,461.35 ev/s` | `0.12 – 1.01 ms` | `100.0%` |
| **Consumer (`ES+JSONL`)** | `n=1,000` (`168` ES docs) | `164.33 ev/s` | `6.09 ms` | `100.0%` |
| **End-to-end pipeline** | `250` / `500` / `1,000` events | `55.42 – 111.68 ev/s` | `8.95 – 18.04 ms` | **`100.0%` delivery** |

Writing synchronously to Elasticsearch is the main throughput bottleneck. Manual Kafka offset commits run **only after** Elasticsearch bulk indexing succeeds, preventing silent data loss on outages.

- **Reliability evaluation:** **`10 / 10 (100.0%) PASS`** (duplicates, bad JSON, missing fields, invalid timestamps, negative fares, consumer restart, Kafka/ES interruptions, checkpoints, reprocessing idempotency)
- **Data consistency:** **`7 / 7 (100.0%) PASS`** (`500` trips sent → `500` in Kafka → `500` aggregated → `500` indexed across `100` unique docs)
- **Automated test suite:** **`46 / 46` pytest cases passing**

### Visual Charts Gallery

| Producer Throughput | Reliability Tests (10/10 PASS) |
| :---: | :---: |
| <img src="reports/phase5/01_producer_throughput.png" alt="Producer Throughput" width="100%"/> | <img src="reports/phase5/05_reliability_test_results.png" alt="Reliability Test Results" width="100%"/> |

| 5-Minute Demand Trend vs Baseline | Top 10 Busiest Pickup Zones |
| :---: | :---: |
| <img src="reports/phase6/01_five_minute_taxi_demand_trend.png" alt="5-Minute Demand Trend" width="100%"/> | <img src="reports/phase6/02_top_10_busiest_pickup_zones.png" alt="Top 10 Pickup Zones" width="100%"/> |

| High-Demand Zone Frequency (≥ 5) | Borough Demand Contribution |
| :---: | :---: |
| <img src="reports/phase6/06_high_demand_zone_frequency.png" alt="High-Demand Zone Frequency" width="100%"/> | <img src="reports/phase6/09_demand_contribution_by_borough.png" alt="Borough Demand Contribution" width="100%"/> |

---

## 🎯 Data Scopes

| Scope | Records | Used for |
| :--- | ---: | :--- |
| Full January dataset | `3,330,984` | Demand analytics & baseline comparisons |
| Consistency run | `500` | End-to-end count verification (`100` docs) |
| Elasticsearch demonstration | `600` | Kibana dashboards (`109` docs, `66` active zones, `48` high-demand windows) |
| Colab simulation (2025-01-01 slice) | `28,363` / `500` replay | Interactive plots, accuracy scorecard & batch-vs-streaming check |

---

## 🚀 Getting Started

### Prerequisites
- Docker Desktop with Docker Compose
- Python 3.12+

### Run the Pipeline (Windows PowerShell)

```powershell
# 1. Clone & enter repository
git clone https://github.com/vemalaharshitha/P13-Live-Ride-Demand-Heatmap.git
cd P13-Live-Ride-Demand-Heatmap

# 2. Create virtual environment & install dependencies
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt

# 3. Start Kafka (KRaft), Elasticsearch 8.17.3 & Kibana 8.17.3
docker compose up -d

# 4. Run Phase 1 preprocessing (requires raw NYC TLC files in data/raw/)
.\.venv\Scripts\python.exe -m preprocessing.data_cleaner
.\.venv\Scripts\python.exe -m preprocessing.zone_mapper

# 5. Provision both Kibana dashboards & data views
.\.venv\Scripts\python.exe -m elastic.kibana_setup

# 6. Start consumer with Elasticsearch indexing & checkpointing (Terminal A)
.\.venv\Scripts\python.exe -m consumer.consumer --group-id p13-demo-live-consumer --auto-offset-reset latest --high-demand-threshold 5 --enable-elasticsearch --state-file data\processed\consumer_state.json --resume-state

# 7. Replay a 600-trip demonstration sample via producer (Terminal B)
.\.venv\Scripts\python.exe -m producer.producer --start-time "2025-01-01T00:05:00" --max-records 600 --replay-speed 10000 --checkpoint-file data\processed\demo_producer_checkpoint.json
```

> **Safe Shutdown:** Use `docker compose stop` — **never** run `docker compose down -v` if you want to preserve `kafka_data` and `es_data` volumes.

### Run Tests

```powershell
# Unit & artifact tests (no Docker services required)
.\.venv\Scripts\python.exe -m pytest tests/ -v

# Full regression + live Kafka, Elasticsearch, Kibana, Phase 5 & Phase 6 E2E suite
$env:RUN_KAFKA_INTEGRATION="1"; $env:RUN_ELASTIC_INTEGRATION="1"; $env:RUN_PHASE5_INTEGRATION="1"; $env:RUN_PHASE6_INTEGRATION="1"
.\.venv\Scripts\python.exe -m pytest tests/ -v
```

---

## 📓 Google Colab Notebooks

Supplementary notebooks simulate the stream in memory (no local Kafka required):

| Notebook | Description | Embedded Visuals |
| :--- | :--- | :---: |
| [`LIVE_RIDE_DEMAND_NYC.ipynb`](LIVE_RIDE_DEMAND_NYC.ipynb) | Complete Google Colab notebook with saved interactive outputs | Interactive |
| [`P13_Interactive_Data_Engineering_Analysis.ipynb`](reports/phase7/colab/P13_Interactive_Data_Engineering_Analysis.ipynb) | Exact **30-cell** analysis with accuracy & `PASS/FAIL` validation | **`26` standalone PNGs** |
| [`P13_Live_Ride_Demand_Heatmap_Complete.ipynb`](reports/phase7/colab/P13_Live_Ride_Demand_Heatmap_Complete.ipynb) | Granular **103-cell** step-by-step walkthrough | **`17` embedded PNGs** |

See [`reports/phase7/colab/COLAB_README.md`](reports/phase7/colab/COLAB_README.md) for Google Drive & Colab setup.

---

<details>
<summary><b>📂 Repository Structure</b></summary>

```text
P13-Live-Ride-Demand-Heatmap/
├── analytics/                  # Phase 6 analytics engine & 10-chart generator
├── benchmarks/                 # Phase 5 isolated performance & reliability suite
├── config/                     # Shared path & logging settings
├── consumer/                   # Phase 3 Kafka consumer, validator, dedup & 5-min windows
├── data/processed/             # GeoJSON boundaries, JSONL outputs & checkpoints
├── elastic/                    # Phase 4 ES mappings, bulk indexer & Kibana setup
├── notebooks/                  # Dataset inspection helper script
├── preprocessing/              # Phase 1 inspector, validator, cleaner & zone mapper
├── producer/                   # Phase 2 chronological Kafka replay producer
├── reports/
│   ├── *.png, *.json           # Phase 1 inspection, validation & mapping reports
│   ├── phase5/                 # 5 CSVs, 5 PNGs, PHASE5_REPORT.md
│   ├── phase6/                 # 5 CSVs, JSON summary, 10 PNGs, PHASE6_REPORT.md
│   └── phase7/                 # Diagrams, screenshots, report, demo guide, slides & Colab
├── tests/                      # 46 automated Pytest tests (Phases 1–6)
├── LIVE_RIDE_DEMAND_NYC.ipynb  # Full Google Colab notebook
├── docker-compose.yml          # Kafka 3.9.0 KRaft, Elasticsearch 8.17.3, Kibana 8.17.3
├── requirements.txt
└── README.md
```

</details>

<details>
<summary><b>⚠️ Limitations & Future Enhancements</b></summary>

**Limitations**
- The data is historical and covers NYC Yellow Taxi trips only (no live GPS telemetry).
- Throughput depends on the local single-node Docker setup (`1.915 GiB` VM RAM; Kibana tuned to `640 MB` heap) and is not a limit of Kafka or Elasticsearch.
- The `600`-trip demonstration index spans 10 minutes, leaving outer boroughs (`Bronx`, `Staten Island`, `Unknown`, `EWR`) empty in that sample.

**Future Enhancements**
- Multi-broker, multi-partition Kafka deployment keyed by `PULocationID`
- Distributed multi-node Elasticsearch deployment with ILM policies
- Security, TLS, authentication, and role-based access control (RBAC)
- Dead-letter queue (DLQ) topic for rejected messages
- Prometheus and Grafana monitoring
- Live GPS data integration

</details>

---

## 📚 Documentation

- [`reports/phase7/FINAL_PROJECT_REPORT.md`](reports/phase7/FINAL_PROJECT_REPORT.md) — 25-section formal project report
- [`reports/phase7/DEMO_GUIDE.md`](reports/phase7/DEMO_GUIDE.md) — 16-step live demonstration guide
- [`reports/phase7/PRESENTATION_OUTLINE.md`](reports/phase7/PRESENTATION_OUTLINE.md) — 12-slide presentation outline
- [`reports/phase7/SUBMISSION_CHECKLIST.md`](reports/phase7/SUBMISSION_CHECKLIST.md) — Final submission checklist
- [`reports/phase5/PHASE5_REPORT.md`](reports/phase5/PHASE5_REPORT.md) — Reliability & performance report
- [`reports/phase6/PHASE6_REPORT.md`](reports/phase6/PHASE6_REPORT.md) — Analytics & evaluation report

## 👥 Contributors

| Name | Register No. | GitHub |
| :--- | :--- | :--- |
| **Harshitha V R** | `23MID0378` | [@vemalaharshitha](https://github.com/vemalaharshitha) |
| **Bhuvanesh B** | `23MID0384` | [@BHUVANESH-23MID0384](https://github.com/BHUVANESH-23MID0384) |

---

<div align="center">

Built by [**Harshitha V R**](https://github.com/vemalaharshitha) (`23MID0378`) & [**Bhuvanesh B**](https://github.com/BHUVANESH-23MID0384) (`23MID0384`) · MDI3005 – Advanced Data Engineering  
Data source: [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)

</div>
