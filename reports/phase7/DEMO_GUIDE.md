# P-13 Execution and Demonstration Guide (Windows PowerShell)

Follow these exact steps to run, verify, and demonstrate **P-13: Live Ride-Demand Heatmap** safely without losing existing data or Docker volumes.

---

### Step 1 – Open the project directory
```powershell
Set-Location "C:\Users\Harshitha\OneDrive\Documents\Live Ride\P13_Ride_Demand_Heatmap"
```

### Step 2 – Activate the Python virtual environment
```powershell
.\.venv\Scripts\Activate.ps1
python --version
```

### Step 3 – Start Docker services
Ensure Docker Desktop is running, then start Kafka, Elasticsearch, and Kibana:
```powershell
docker compose up -d
docker compose ps
```

### Step 4 – Verify Kafka health
```powershell
docker inspect --format="{{.State.Health.Status}}" p13-kafka
```
Expected output: `healthy`.

### Step 5 – Verify Elasticsearch health
```powershell
Invoke-RestMethod -Uri "http://localhost:9200/_cluster/health" | ConvertTo-Json
```
Expected: `status` is `green` or `yellow` (single-node dev mode).

### Step 6 – Verify Kibana availability
```powershell
Invoke-RestMethod -Uri "http://localhost:5601/api/status" | Select-Object -ExpandProperty status | Select-Object -ExpandProperty overall
```
Expected: `level : available`.

### Step 7 – Confirm the Kafka topic exists
```powershell
docker exec p13-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic taxi-trips
```
Expected: `Topic: taxi-trips`, `PartitionCount: 1`, `ReplicationFactor: 1`.

### Step 8 – (Optional) Verify or re-provision Kibana dashboards & zone polygons
The existing demonstration environment already has `263` zones and `109` demand windows indexed. To ensure both dashboards are provisioned without altering data:
```powershell
.\.venv\Scripts\python.exe -m elastic.kibana_setup
```

### Step 9 – Start the Python consumer with Elasticsearch enabled
Open a dedicated PowerShell terminal (Terminal A) in the project directory with `.venv` activated:
```powershell
.\.venv\Scripts\python.exe -m consumer.consumer --group-id p13-demo-live-consumer --auto-offset-reset latest --high-demand-threshold 5 --enable-elasticsearch --state-file data\processed\consumer_state.json --resume-state
```
*(Use `--auto-offset-reset earliest` and a fresh `--group-id` only if you want to re-read historical messages already inside `taxi-trips`.)*

### Step 10 – Start the Python producer and replay a small demonstration sample
Open a second PowerShell terminal (Terminal B) in the project directory with `.venv` activated:
```powershell
.\.venv\Scripts\python.exe -m producer.producer --start-time "2025-01-01T00:05:00" --max-records 600 --replay-speed 10000 --checkpoint-file data\processed\demo_producer_checkpoint.json
```
*(Note: Omit `--checkpoint-file` or pass a new filename if replaying the same window again.)*

### Step 11 – Verify indexed Elasticsearch documents
```powershell
Invoke-RestMethod -Uri "http://localhost:9200/taxi-demand-windows/_count"
Invoke-RestMethod -Uri "http://localhost:9200/taxi-zones/_count"
```
Expected counts for the baseline demo environment: `taxi-demand-windows: 109`, `taxi-zones: 263`.

### Step 12 – Open the original Kibana dashboard
Open in your browser:
`http://localhost:5601/app/dashboards#/view/p13-nyc-live-ride-demand-heatmap`

### Step 13 – Open the companion analytics dashboard
Open in your browser:
`http://localhost:5601/app/dashboards#/view/p13-nyc-taxi-demand-analytics`

### Step 14 – Explain the visualizations
- **Original Heatmap Dashboard (`7` panels):** Point out total trips (`600`), active zones (`66`), high-demand windows (`48` at threshold `>= 5`), the NYC Pickup Demand Geographic Heatmap (`zone_centroid` + zone boundaries), Top 10 Pickup Zones (`Greenwich Village South`, `JFK Airport`, etc.), 5-minute trend, borough comparison (`Manhattan` `88.33%`), and high-demand table.
- **Analytics Dashboard (`4` panels):** Show `Peak-Demand Windows`, `Borough-Wise Demand Distribution` donut chart, `High-Demand Zone Frequency`, and `Demand Contribution by Zone`.
- Explicitly note that data is historical January 2025 TLC records replayed as a stream (not live GPS, no ML).

### Step 15 – Show performance, reliability, and analytics reports
Open these pre-generated outputs:
- Phase 5 Report & Charts: `reports/phase5/PHASE5_REPORT.md` (`10/10` reliability PASS, `7/7` consistency PASS, `100.0%` E2E delivery)
- Phase 6 Report & Charts: `reports/phase6/PHASE6_REPORT.md` (`10` PNG charts, `5` CSVs, `phase6_summary.json`)
- Phase 7 Diagrams: `reports/phase7/system_architecture.png` and `reports/phase7/data_flow_diagram.png`

To re-run the full live automated verification suite:
```powershell
$env:RUN_KAFKA_INTEGRATION="1"; $env:RUN_ELASTIC_INTEGRATION="1"; $env:RUN_PHASE5_INTEGRATION="1"; $env:RUN_PHASE6_INTEGRATION="1"
.\.venv\Scripts\python.exe -m pytest tests/ -v
```

### Step 16 – Stop services safely (preserve persistent volumes)
Press `Ctrl+C` in the running consumer terminal to flush open windows and save state, then stop Docker containers **without** deleting volumes:
```powershell
docker compose stop
```
> **WARNING:** **NEVER** run `docker compose down -v` unless you intentionally want to permanently erase `kafka_data` and `es_data` volumes, topics, and Elasticsearch indices!
