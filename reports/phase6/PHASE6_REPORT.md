# P-13 Phase 6 – Analytics and Evaluation Report

## 1. Scope & Data Sources

All Phase 6 analytics were computed from real Elasticsearch indices (`taxi-demand-windows`: **109** zone-window documents totaling **600** replayed trips; `taxi-zones`: **263** polygon geometries), NYC Taxi Zone Lookup (`265` zones), Phase 1 cleaned Parquet baseline (`3330984` trips across `8941` 5-minute windows), and Phase 5 benchmark CSVs (`reports/phase5/`). No Machine Learning, predictive modelling, or fabricated values were introduced.

---

## 2. Temporal Demand Analysis (`temporal_demand_analysis.csv`)

- **Replayed ES Stream Windows**: **2** five-minute windows totaling **600** pickups
- **Average Pickups per Window (ES Stream)**: **300.0** trips/window (std dev: **98.99**, range: **140**)
- **Maximum Observed ES Window**: `2025-01-01T00:05:00` → `2025-01-01T00:10:00` with **370** pickups across **61** active zones (**30** high-demand zone-windows)
- **Minimum Observed ES Window**: `2025-01-01T00:10:00` → `2025-01-01T00:15:00` with **230** pickups across **48** active zones (truncated by the 600-trip demo replay limit)
- **Comparison Against Longer-Term Full-Month Trends (Jan 2025 Cleaned Dataset)**:
  - Full cleaned dataset span: `2024-12-31T20:47:55` to `2025-02-01T00:00:44` (**8941** five-minute windows)
  - Full-month 5-minute average: **372.55** trips/window (closely matching the `370` pickups observed in the `2025-01-01T00:05:00` window)
  - Full-month 5-minute peak: **1103** trips at `2025-01-16T18:20:00` (~3.0x the ES sample window peak)
  - Full-month hourly peak vs trough: **18:00** (**254014** trips) vs **04:00** (**18526** trips)

| window_start | window_end | total_pickups | active_zones | avg_pickups_per_active_zone | max_zone_pickups | max_zone_id | max_zone_name | high_demand_window_count | total_passengers | known_passenger_trips | null_passenger_trips | total_trip_distance | avg_trip_distance | total_fare_amount | avg_fare_amount | pct_of_stream_demand |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 2025-01-01T00:05:00 | 2025-01-01T00:10:00 | 370 | 61 | 6.07 | 24 | 114 | Greenwich Village South | 30 | 542 | 354 | 16 | 1385.92 | 3.7457 | 8077.43 | 21.8309 | 61.67 |
| 2025-01-01T00:10:00 | 2025-01-01T00:15:00 | 230 | 48 | 4.79 | 13 | 142 | Lincoln Square East | 18 | 353 | 223 | 7 | 702.49 | 3.0543 | 4064.12 | 17.6701 | 38.33 |

---

## 3. Geographical Zone Demand Analysis (`zone_demand_analysis.csv`)

- **Active Pickup Zones**: **66** of **265** lookup zones (**24.91%** coverage; **199** inactive in stream)
- **Average Pickups per Active Zone**: **9.09** (median: **5.5**)
- **Top 10 Concentration**: **262** / **600** pickups (**43.67%** of all demand)
- **High-Demand vs Low-Demand Zones**: **31** zones reached high demand (`>= 5` in at least one window) vs **35** low-demand active zones
- **Null Centroid Zone Handling**: Zone IDs without centroids (`[265]`) are retained transparently with `has_centroid=False` and omitted `geo_point` rather than inventing coordinates.

### Top 10 Busiest Pickup Zones
| rank | PULocationID | pickup_zone | pickup_borough | total_pickups | pct_of_total_demand | avg_pickups_per_window | high_demand_windows | avg_fare_amount |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 114 | Greenwich Village South | Manhattan | 36 | 6.0 | 18.0 | 2 | 15.5444 |
| 2 | 132 | JFK Airport | Queens | 31 | 5.17 | 15.5 | 2 | 60.7387 |
| 3 | 142 | Lincoln Square East | Manhattan | 29 | 4.83 | 14.5 | 2 | 14.7314 |
| 4 | 161 | Midtown Center | Manhattan | 26 | 4.33 | 13.0 | 2 | 20.15 |
| 5 | 138 | LaGuardia Airport | Queens | 24 | 4.0 | 12.0 | 2 | 37.55 |
| 6 | 239 | Upper West Side South | Manhattan | 24 | 4.0 | 12.0 | 2 | 13.2667 |
| 7 | 249 | West Village | Manhattan | 24 | 4.0 | 12.0 | 2 | 17.9042 |
| 8 | 79 | East Village | Manhattan | 23 | 3.83 | 11.5 | 2 | 17.3709 |
| 9 | 263 | Yorkville West | Manhattan | 23 | 3.83 | 11.5 | 2 | 13.967 |
| 10 | 237 | Upper East Side South | Manhattan | 22 | 3.67 | 11.0 | 2 | 10.0955 |

### Bottom 10 Active Pickup Zones
| rank | PULocationID | pickup_zone | pickup_borough | total_pickups | pct_of_total_demand | avg_pickups_per_window | high_demand_windows | avg_fare_amount |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 47 | 4 | Alphabet City | Manhattan | 1 | 0.17 | 1.0 | 0 | 11.4 |
| 48 | 7 | Astoria | Queens | 1 | 0.17 | 1.0 | 0 | 43.83 |
| 49 | 17 | Bedford | Brooklyn | 1 | 0.17 | 1.0 | 0 | 52.7 |
| 50 | 36 | Bushwick North | Brooklyn | 1 | 0.17 | 1.0 | 0 | 12.8 |
| 51 | 45 | Chinatown | Manhattan | 1 | 0.17 | 1.0 | 0 | 8.6 |
| 52 | 74 | East Harlem North | Manhattan | 1 | 0.17 | 1.0 | 0 | 19.1 |
| 53 | 80 | East Williamsburg | Brooklyn | 1 | 0.17 | 1.0 | 0 | 12.1 |
| 54 | 88 | Financial District South | Manhattan | 1 | 0.17 | 1.0 | 0 | 38.0 |
| 55 | 100 | Garment District | Manhattan | 1 | 0.17 | 1.0 | 0 | 8.6 |
| 56 | 125 | Hudson Sq | Manhattan | 1 | 0.17 | 1.0 | 0 | 40.1 |

---

## 4. Borough-Wise Analysis (`borough_demand_analysis.csv`)

- **Highest-Demand Borough**: **Manhattan** with **530** pickups (**88.33%** of total demand)
- **Boroughs with 0 Pickups in the 600-Trip ES Sample**: `['Bronx', 'Staten Island', 'Unknown', 'EWR']`
- **N/A or Unknown Zones**: **1** trip(s) (**0.17%** — LocationID `265`, `Outside of NYC`, `pickup_borough='N/A'`)

| borough | total_pickups | pct_of_total_demand | active_zones | catalog_zones | avg_pickups_per_active_zone | avg_pickups_per_catalog_zone | high_demand_windows | unique_high_demand_zones | total_trip_distance | avg_trip_distance | total_fare_amount | avg_fare_amount |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Manhattan | 530 | 88.33 | 51 | 69 | 10.39 | 7.68 | 44 | 29 | 1316.05 | 2.4831 | 8509.51 | 16.0557 |
| Queens | 62 | 10.33 | 8 | 69 | 7.75 | 0.9 | 4 | 2 | 713.65 | 11.5105 | 2933.43 | 47.3134 |
| Brooklyn | 7 | 1.17 | 6 | 61 | 1.17 | 0.11 | 0 | 0 | 58.71 | 8.3871 | 248.61 | 35.5157 |
| N/A | 1 | 0.17 | 1 | 1 | 1.0 | 1.0 | 0 | 0 | 0.0 | 0.0 | 450.0 | 450.0 |
| Bronx | 0 | 0.0 | 0 | 43 | 0.0 | 0.0 | 0 | 0 | 0.0 | 0.0 | 0.0 | 0.0 |
| Staten Island | 0 | 0.0 | 0 | 20 | 0.0 | 0.0 | 0 | 0 | 0.0 | 0.0 | 0.0 | 0.0 |
| Unknown | 0 | 0.0 | 0 | 2 | 0.0 | 0.0 | 0 | 0 | 0.0 | 0.0 | 0.0 | 0.0 |
| EWR | 0 | 0.0 | 0 | 1 | 0.0 | 0.0 | 0 | 0 | 0.0 | 0.0 | 0.0 | 0.0 |

---

## 5. High-Demand Zone Analysis (`high_demand_analysis.csv`)

- **Configured Threshold Preserved**: **`5`** trips per 5-minute zone-window (unchanged from `taxi-demand-windows`)
- **High-Demand Windows Flagged**: **48** / **109** zone-window records (**44.04%**), accounting for **486** / **600** trips (**81.0%**)
- **Unique High-Demand Zones**: **31** zones
- **Highest Observed Single Zone-Window Trip Count**: **24** pickups (`PULocationID=114`, `Greenwich Village South`, `2025-01-01T00:05:00`)
- **Most Frequently High-Demand Zones**: **17** zones reached high demand in both **2 / 2** windows (`100%` of stream windows)

### Top High-Demand Zones (per-zone summary)
| PULocationID | pickup_zone | pickup_borough | high_demand_windows | total_high_demand_pickups | max_window_pickups | avg_pickups_when_high_demand | avg_fare_amount | avg_trip_distance |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 114 | Greenwich Village South | Manhattan | 2 | 36 | 24 | 18.0 | 15.76 | 2.38 |
| 132 | JFK Airport | Queens | 2 | 31 | 24 | 15.5 | 61.88 | 15.28 |
| 142 | Lincoln Square East | Manhattan | 2 | 29 | 16 | 14.5 | 14.8 | 2.3 |
| 161 | Midtown Center | Manhattan | 2 | 26 | 15 | 13.0 | 19.67 | 3.07 |
| 138 | LaGuardia Airport | Queens | 2 | 24 | 17 | 12.0 | 37.04 | 8.78 |
| 239 | Upper West Side South | Manhattan | 2 | 24 | 13 | 12.0 | 13.32 | 2.19 |
| 249 | West Village | Manhattan | 2 | 24 | 13 | 12.0 | 17.92 | 2.87 |
| 79 | East Village | Manhattan | 2 | 23 | 14 | 11.5 | 17.65 | 3.07 |
| 263 | Yorkville West | Manhattan | 2 | 23 | 12 | 11.5 | 14.06 | 2.34 |
| 237 | Upper East Side South | Manhattan | 2 | 22 | 16 | 11.0 | 10.36 | 1.36 |
| 164 | Midtown South | Manhattan | 2 | 19 | 10 | 9.5 | 17.92 | 2.77 |
| 113 | Greenwich Village North | Manhattan | 2 | 17 | 10 | 8.5 | 15.5 | 2.51 |
| 107 | Gramercy | Manhattan | 2 | 15 | 8 | 7.5 | 17.12 | 2.84 |
| 68 | East Chelsea | Manhattan | 2 | 14 | 8 | 7.0 | 28.9 | 4.7 |
| 144 | Little Italy/NoLiTa | Manhattan | 2 | 13 | 8 | 6.5 | 13.45 | 1.77 |

---

## 6. Pipeline Performance Evaluation (`pipeline_performance_evaluation.csv`)

- **Producer Throughput**: **67.46** to **213.04 events/s** (avg latency **4.6939**–**14.8243 ms/event**, **0** failures)
- **Consumer Throughput (`JSONL_ONLY`)**: **988.25** to **8461.35 events/s**
- **Consumer Throughput (`ES+JSONL`)**: **164.33 events/s** (**6.0853 ms/event**)
- **End-to-End Throughput**: **55.42** to **111.68 events/s** (avg **90.52 events/s**, avg E2E latency **12.1905 ms/event**, **100.0%** delivery)
- **Reliability Test Success**: **10 / 10 (100.0%)**
- **Data Consistency Success**: **7 / 7 (100.0%)**

**Why Stage Throughputs Differ:** Consumer JSONL-only throughput reaches 988.25 to 8,461.35 events/s because it reads pre-buffered Kafka records in batches using pure in-memory validation and tumbling-window aggregation. Adding synchronous Elasticsearch bulk indexing + index refresh reduces consumer throughput to 164.33 events/s (6.0853 ms/event). Producer throughput (67.46 to 213.04 events/s) is bounded by simulated inter-trip replay pacing (at 100x) and per-record Kafka acks=all broker acknowledgments. Concurrent end-to-end throughput (55.42 to 111.68 events/s) reflects both producer pacing and Elasticsearch sink commit overhead.

| stage | scenario_id | configuration | events_count | execution_time_s | throughput_events_per_s | avg_latency_ms | delivery_or_pass_pct |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Producer | prod_1 | speed=100.0x, n=200 | 200 | 2.9649 | 67.46 | 14.8243 | 100.0 |
| Producer | prod_2 | speed=1000.0x, n=500 | 500 | 3.1104 | 160.75 | 6.2208 | 100.0 |
| Producer | prod_3 | speed=10000.0x, n=1000 | 1000 | 5.383 | 185.77 | 5.383 | 100.0 |
| Producer | prod_4 | speed=100000.0x, n=2000 | 2000 | 9.3879 | 213.04 | 4.6939 | 100.0 |
| Consumer (JSONL_ONLY) | cons_1 | mode=JSONL_ONLY, n=500 | 500 | 0.5059 | 988.25 | 1.0119 | 100.0 |
| Consumer (JSONL_ONLY) | cons_2 | mode=JSONL_ONLY, n=1000 | 1000 | 0.3274 | 3053.91 | 0.3274 | 100.0 |
| Consumer (JSONL_ONLY) | cons_3 | mode=JSONL_ONLY, n=2000 | 2000 | 0.2364 | 8461.35 | 0.1182 | 100.0 |
| Consumer (ES+JSONL) | cons_4 | mode=ES+JSONL, n=1000 | 1000 | 6.0853 | 164.33 | 6.0853 | 100.0 |
| End-to-End | e2e_1 | speed=10000.0x, n=250 | 250 | 4.5112 | 55.42 | 18.0449 | 100.0 |
| End-to-End | e2e_2 | speed=10000.0x, n=500 | 500 | 4.4772 | 111.68 | 8.9543 | 100.0 |
| End-to-End | e2e_3 | speed=100000.0x, n=1000 | 1000 | 9.5722 | 104.47 | 9.5722 | 100.0 |

---

## 7. Generated Charts

- `01_five_minute_taxi_demand_trend.png`
- `02_top_10_busiest_pickup_zones.png`
- `03_bottom_10_active_pickup_zones.png`
- `04_borough_wise_pickup_demand.png`
- `05_pickup_demand_distribution.png`
- `06_high_demand_zone_frequency.png`
- `07_producer_vs_consumer_throughput.png`
- `08_end_to_end_latency_analysis.png`
- `09_demand_contribution_by_borough.png`
- `10_peak_demand_window_analysis.png`

---

## 8. Limitations
- The live Elasticsearch demonstration index holds **600** replayed trips over **10 minutes** (`2025-01-01 00:05`–`00:15`), so peripheral boroughs (`Bronx`, `Staten Island`, `EWR`) have zero pickups in this narrow slice and the second window is capped mid-window.
- Historical taxi records are replayed via accelerated simulation rather than live vehicle GPS telemetry.
- Pipeline benchmarks reflect single-broker Kafka (`partitions=1`) and single-node Elasticsearch (`512m` JVM heap).
