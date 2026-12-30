# P-13 Google Colab Notebooks Guide (`COLAB_README.md`)

Two separate, fully validated Google Colab notebooks are available in this folder for **P-13: Live Ride-Demand Heatmap**:

| Notebook | Structure | Local Execution Status | Embedded Plots |
| --- | --- | --- | --- |
| **`P13_Interactive_Data_Engineering_Analysis.ipynb`** | **Exact 30 cells** (10 sections: Inspection → Cleaning → Accuracy Validation → Preprocessing → EDA → 5-Min Agg → Maps → Dashboard → Streaming → Evaluation → Export) | **`29 / 30`** executed locally on the real `3,475,226`-row Jan 2025 dataset (`Cell 25` `ipywidgets` dashboard runs in Colab) | **`26` separate standalone PNG plots** + HTML PASS/FAIL tables |
| **`P13_Live_Ride_Demand_Heatmap_Complete.ipynb`** | **103 cells** (14 sections, granular cell-by-cell walkthrough) | **`48 / 51`** executed locally (`3` Colab-only cells: `%pip`, Folium, `ipywidgets`) | **`17` real PNG plots** + HTML tables |

> **Scope Note:** Both notebooks replay historical January 2025 NYC TLC records as a simulated real-time stream. They do **not** use live GPS telemetry, Machine Learning, or a local Kafka/Elasticsearch setup.

## Required Dataset Files
1. `yellow_tripdata_2025-01.parquet` (`3,475,226` rows, `20` columns, `~56.42 MB`)
2. `taxi_zone_lookup.csv` (`265` rows)
3. `taxi_zones.zip` or `taxi_zones_enriched.geojson` (recommended for real-boundary maps; `263` polygons; IDs `264`/`265` excluded without fabricating coordinates)

## How to Run in Google Colab
1. Open [https://colab.research.google.com](https://colab.research.google.com) → **Upload** → select either `.ipynb` file.
2. Uncomment and run the `%pip install` line in **Cell 01** (30-cell notebook) or run **Cell 002** (103-cell notebook) to install `plotly`, `folium`, `ipywidgets`, and `seaborn`.
3. In the loading cell, set either `USE_GOOGLE_DRIVE = True` (recommended; place files in `/content/drive/MyDrive/P13_Ride_Demand_Heatmap`) or `USE_DIRECT_UPLOAD = True`.
4. Run all cells sequentially (`Runtime → Run all`). On low-RAM Colab tiers, set `MAX_LOAD_ROWS = 500_000`.

## Exported Outputs
Saved under `/content/p13_colab/outputs/`:
- `yellow_tripdata_2025-01_cleaned.parquet`
- `yellow_tripdata_2025-01_enriched_slice.parquet`
- `five_minute_zone_demand.csv`
- `high_demand_zone_windows.csv`
- `final_evaluation_summary.json`
- `charts/*.html` (interactive Plotly/Folium HTML exports when run in Colab)
