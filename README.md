<div align="center">

# 🚕 P-13: Live Ride-Demand Heatmap

### A Real-Time Data Engineering Pipeline for NYC Taxi Pickup Demand Analysis

[![Course](https://img.shields.io/badge/Course-MDI3005%20Advanced%20Data%20Engineering-0f172a?style=for-the-badge)](https://github.com/vemalaharshitha/P13-Live-Ride-Demand-Heatmap)
[![Python](https://img.shields.io/badge/Python-3.12-2563eb?style=for-the-badge&logo=python&logoColor=white)](https://www.python.org/)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-3.9.0%20KRaft-231f20?style=for-the-badge&logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![Elasticsearch](https://img.shields.io/badge/Elasticsearch-8.17.3-005571?style=for-the-badge&logo=elasticsearch&logoColor=white)](https://www.elastic.co/elasticsearch)
[![Kibana](https://img.shields.io/badge/Kibana-8.17.3-e8478b?style=for-the-badge&logo=kibana&logoColor=white)](https://www.elastic.co/kibana)
[![Tests](https://img.shields.io/badge/Pytest-46%20Passed-0d9488?style=for-the-badge&logo=pytest&logoColor=white)](tests/)

**End-to-end streaming data pipeline** transforming **3.48M** January 2025 NYC Yellow Taxi trips into fault-tolerant **5-minute tumbling-window demand heatmaps**, interactive **Kibana dashboards**, **reliability benchmarks**, and **Google Colab notebooks**.

> **Scope Note:** Replays historical January 2025 NYC TLC trip records as an accelerated simulated stream — **no live GPS telemetry** and **no Machine Learning / predictive models**.

[Architecture](#-system-architecture) •
[Key Results](#-key-results-at-a-glance) •
[Visual Gallery](#-visual-results-gallery) •
[Colab Notebooks](#-google-colab-notebooks) •
[Quick Start](#-quick-start-windows-powershell) •
[Docs](#-documentation--reports)

</div>

---

## 📌 Key Results at a Glance

| Dataset & Cleaning | Streaming & Reliability | Analytics (600-Trip Demo) | Verification |
| :---: | :---: | :---: | :---: |
| **`3,475,226`** raw trips | **`100.0%`** E2E delivery | **`66 / 265`** active zones | **`46 / 46`** pytest passing |
| **`3,330,984`** valid (`95.85%`) | **`10 / 10`** reliability PASS | **`48`** high-demand windows (`≥5`) | **`2`** Kibana dashboards |
| **`144,242`** invalid removed | **`7 / 7`** consistency PASS | **`88.33%`** Manhattan share | **`3`** Colab notebooks |
| **`263`** WGS 84 zone polygons | **`213 ev/s`** producer peak | **`Greenwich Village S. (#114)`** peak | **`0`** data-loss incidents |

---

## 🧠 Project Overview

Urban taxi pickup demand shifts sharply across zones and five-minute intervals. Batch-only scripts obscure short-term spikes, lack event-time windowing, and break on bad payloads or infrastructure outages.

**P-13** solves this with a decoupled, fault-tolerant data engineering pipeline built across **7 structured phases**:

1. **Phase 1 – Data Engineering & Enrichment:** Memory-efficient PyArrow batch validation, chronological sorting, and `EPSG:2263` → `EPSG:4326` NYC taxi zone polygon enrichment.
2. **Phase 2 – Kafka Producer:** Accelerated chronological replay (`delay = Δt / replay_speed`) into **Apache Kafka 3.9.0 (KRaft mode)** with UUID `event_id`, `acks=all`, delivery callbacks, and restartable checkpoints.
3. **Phase 3 – Streaming Consumer & Windowing:** Safe JSON validation, LRU `event_id` deduplication, **5-minute event-time tumbling windows**, `60s` watermarks, late-event policies, and state checkpointing.
4. **Phase 4 – Elasticsearch & Kibana:** Idempotent bulk upserts (`_id = {window_start}_{PULocationID}`) with retry backoff, commit-after-persistence guarantees, and **two distinct Kibana 8.17.3 dashboards** (`11` panels total).
5. **Phase 5 – Reliability & Performance Testing:** Isolated ephemeral topics/indices benchmarking producer, consumer, and end-to-end throughput plus **10 fault-injection scenarios**.
6. **Phase 6 – Analytics & Evaluation:** Temporal, geographical, borough-wise, and high-demand evaluation clearly separating the 600-trip demo stream from the full-month baseline.
7. **Phase 7 – Documentation & Notebooks:** Architecture diagrams, final academic report, live demo guide, presentation outline, and **ready-to-view Colab notebooks** with embedded plots.

---

## 🏗 System Architecture

<p align="center">
  <img src="reports/phase7/pipeline_overview.png" alt="P-13 End-to-End Streaming Pipeline" width="100%"/>
</p>

<details>
<summary><b>🔍 View Detailed Architecture & Event-Processing Flow Diagrams</b></summary>

<p align="center">
  <img src="reports/phase7/system_architecture.png" alt="P-13 System Architecture" width="96%"/>
</p>

### Event-Processing & Data-Flow Workflow

<p align="center">
  <img src="reports/phase7/data_flow_diagram.png" alt="P-13 Event-Processing Data Flow" width="96%"/>
</p>

</details>

---

## 📊 Visual Results Gallery

### Phase 5 — Performance & Fault-Tolerance Benchmarks

| Producer Throughput Across Replay Speeds | Reliability & Fault-Tolerance (10/10 PASS) |
| :---: | :---: |
| <img src="reports/phase5/01_producer_throughput.png" alt="Producer Throughput" width="100%"/> | <img src="reports/phase5/05_reliability_test_results.png" alt="Reliability Tests" width="100%"/> |

### Phase 6 — Demand Analytics & Evaluation

| Five-Minute Demand Trend vs Monthly Baseline | Top 10 Busiest Pickup Zones |
| :---: | :---: |
| <img src="reports/phase6/01_five_minute_taxi_demand_trend.png" alt="5-Minute Demand Trend" width="100%"/> | <img src="reports/phase6/02_top_10_busiest_pickup_zones.png" alt="Top 10 Zones" width="100%"/> |

| High-Demand Zone Frequency (Threshold ≥ 5) | Demand Contribution by Borough |
| :---: | :---: |
| <img src="reports/phase6/06_high_demand_zone_frequency.png" alt="High Demand Zones" width="100%"/> | <img src="reports/phase6/09_demand_contribution_by_borough.png" alt="Borough Demand Share" width="100%"/> |

---

## 📈 Performance & Reliability Summary

All Phase 5 benchmarks ran on **isolated ephemeral Kafka topics (`p13-p5-*`)** and **Elasticsearch indices (`taxi-demand-windows-p5-*`)** so demonstration data remained untouched.

| Stage | Scenario | Throughput | Avg Latency | Result |
| :--- | :--- | :---: | :---: | :---: |
| **Producer** | `100x` (`n=200`) → `100,000x` (`n=2,000`) | `67.46 – 213.04 ev/s` | `4.69 – 14.82 ms` | `100.0%` (`0` failed) |
| **Consumer (`JSONL_ONLY`)** | `n=500` → `n=2,000` | `988.25 – 8,461.35 ev/s` | `0.12 – 1.01 ms` | `100.0%` |
| **Consumer (`ES+JSONL`)** | `n=1,000` (`168` ES docs) | `164.33 ev/s` | `6.09 ms` | `100.0%` |
| **End-to-End** | `250` / `500` / `1,000` events | `55.42 – 111.68 ev/s` | `8.95 – 18.04 ms` | **`100.0%` delivery** |
| **Reliability Suite** | `REL-01` – `REL-10` (bad JSON, dups, restarts, outages) | — | — | **`10 / 10 PASS`** |
| **Data Consistency** | `500`-event Producer → Kafka → Consumer → ES | — | — | **`7 / 7 PASS`** |

> **Bottleneck Insight:** Pure in-memory/JSONL consumption reaches **`8,461.35 ev/s`**, whereas synchronous Elasticsearch bulk indexing + refresh runs at **`164.33 ev/s`** (`6.09 ms/ev`). Manual Kafka offset commits run **only after** Elasticsearch persistence succeeds, preventing silent data loss on outages.

---

## 🗺 Kibana Dashboards

| Dashboard | Panels | Local URL (when Docker stack is running) |
| :--- | :---: | :--- |
| **NYC Live Ride-Demand Heatmap** | **`7`** | `http://localhost:5601/app/dashboards#/view/p13-nyc-live-ride-demand-heatmap` |
| **NYC Taxi Demand Analytics** | **`4`** | `http://localhost:5601/app/dashboards#/view/p13-nyc-taxi-demand-analytics` |

- **Heatmap Dashboard (7 panels):** Total Trips & Active Zones KPI, High-Demand Zones metric, NYC Geographic Heatmap (`geo_point` + `geo_shape` boundaries + hotspots), Top 10 Pickup Zones, 5-Minute Demand Trend, Borough Comparison, High-Demand Table.
- **Analytics Dashboard (4 panels):** Peak-Demand Windows, Borough-Wise Demand Distribution donut, High-Demand Zone Frequency, Demand Contribution by Zone.

---

## 📓 Google Colab Notebooks

| Notebook | Description | Embedded Plots |
| :--- | :--- | :---: |
| [`LIVE_RIDE_DEMAND_NYC.ipynb`](LIVE_RIDE_DEMAND_NYC.ipynb) | Full Google Colab notebook with saved interactive outputs | Interactive |
| [`P13_Interactive_Data_Engineering_Analysis.ipynb`](reports/phase7/colab/P13_Interactive_Data_Engineering_Analysis.ipynb) | Exact **30-cell** lifecycle analysis + accuracy & PASS/FAIL validation | **`26` standalone PNGs** |
| [`P13_Live_Ride_Demand_Heatmap_Complete.ipynb`](reports/phase7/colab/P13_Live_Ride_Demand_Heatmap_Complete.ipynb) | Granular **103-cell** step-by-step walkthrough (starts at Environment Setup) | **`17` embedded PNGs** |

See [`reports/phase7/colab/COLAB_README.md`](reports/phase7/colab/COLAB_README.md) for Google Drive & Colab setup instructions.

---

## 🚀 Quick Start (Windows PowerShell)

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

# 4. Provision both Kibana dashboards & data views
.\.venv\Scripts\python.exe -m elastic.kibana_setup

# 5. Start consumer with Elasticsearch indexing & state checkpointing (Terminal A)
.\.venv\Scripts\python.exe -m consumer.consumer --group-id p13-demo-live-consumer --auto-offset-reset latest --high-demand-threshold 5 --enable-elasticsearch --state-file data\processed\consumer_state.json --resume-state

# 6. Replay a 600-trip sample via producer (Terminal B)
.\.venv\Scripts\python.exe -m producer.producer --start-time "2025-01-01T00:05:00" --max-records 600 --replay-speed 10000 --checkpoint-file data\processed\demo_producer_checkpoint.json
```

> **Note:** Raw NYC TLC datasets (`yellow_tripdata_2025-01.parquet` & `taxi_zones.zip`) are excluded from Git via `.gitignore` and can be downloaded from the [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) page.  
> **Safe Shutdown:** Use `docker compose stop` — **never** run `docker compose down -v` if you want to keep `kafka_data` and `es_data`.

---

## 🧪 Testing & Verification

```powershell
# Unit & artifact regression suite (no live services required)
.\.venv\Scripts\python.exe -m pytest tests/ -v

# Full regression + live Kafka, Elasticsearch, Kibana, Phase 5 & Phase 6 E2E suite
$env:RUN_KAFKA_INTEGRATION="1"; $env:RUN_ELASTIC_INTEGRATION="1"; $env:RUN_PHASE5_INTEGRATION="1"; $env:RUN_PHASE6_INTEGRATION="1"
.\.venv\Scripts\python.exe -m pytest tests/ -v
```

**Latest Verified Run:** **`46 passed in 28.17s`** (`0` failed, `0` skipped).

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
│   └── phase7/                 # Diagrams, final report, demo guide, checklist, slides & Colab
├── tests/                      # 46 automated Pytest tests (Phases 1–6)
├── LIVE_RIDE_DEMAND_NYC.ipynb  # Full Google Colab notebook
├── docker-compose.yml          # Kafka 3.9.0 KRaft, Elasticsearch 8.17.3, Kibana 8.17.3
├── requirements.txt
└── README.md
```

</details>

<details>
<summary><b>⚠️ Known Limitations & Future Enhancements</b></summary>

**Limitations**
- Replays historical January 2025 Parquet trips rather than live GPS telemetry.
- Demo Elasticsearch index covers a 10-minute / 600-trip window (`Bronx`, `Staten Island`, `Unknown`, `EWR` show zero pickups in that narrow slice).
- Single-broker Kafka (`partitions=1`) and single-node Elasticsearch (`512m` heap) without TLS/authentication reflect a local development topology.
- Docker Desktop RAM is constrained (`1.915 GiB`); Kibana Node heap is tuned to `640 MB` to prevent OOM restarts.

**Future Enhancements**
- Multi-broker Kafka partitioning keyed by `PULocationID` and multi-node Elasticsearch with ILM policies.
- TLS, authentication, and RBAC across Kafka, Elasticsearch, and Kibana.
- Dead-letter queue (DLQ) topic for rejected events and Prometheus/Grafana observability.
- Multi-day replay into a dedicated index for outer-borough and weekday/weekend patterns.

</details>

---

## 📚 Documentation & Reports

| Document | Link |
| :--- | :--- |
| Final Academic Report (25 sections) | [`reports/phase7/FINAL_PROJECT_REPORT.md`](reports/phase7/FINAL_PROJECT_REPORT.md) |
| Live Demonstration Guide (16 steps) | [`reports/phase7/DEMO_GUIDE.md`](reports/phase7/DEMO_GUIDE.md) |
| 12-Slide Presentation Outline | [`reports/phase7/PRESENTATION_OUTLINE.md`](reports/phase7/PRESENTATION_OUTLINE.md) |
| Submission Checklist | [`reports/phase7/SUBMISSION_CHECKLIST.md`](reports/phase7/SUBMISSION_CHECKLIST.md) |
| Phase 5 Reliability & Performance Report | [`reports/phase5/PHASE5_REPORT.md`](reports/phase5/PHASE5_REPORT.md) |
| Phase 6 Analytics & Evaluation Report | [`reports/phase6/PHASE6_REPORT.md`](reports/phase6/PHASE6_REPORT.md) |
| Google Colab Setup Guide | [`reports/phase7/colab/COLAB_README.md`](reports/phase7/colab/COLAB_README.md) |
| Manual Kibana Screenshot Checklist | [`reports/phase7/screenshots/README.md`](reports/phase7/screenshots/README.md) |

---

<div align="center">

Built for **MDI3005 – Advanced Data Engineering** · Data source: [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)

</div>
