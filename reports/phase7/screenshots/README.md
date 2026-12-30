# Phase 7 – Kibana Dashboard Screenshots (Manual Capture Guide)

> **Status:** Pending manual capture. Automated browser screenshot capture was **not** performed because Chrome remote debugging was unavailable (`DevToolsActivePort` not found at `C:\Users\Harshitha\AppData\Local\Google\Chrome\User Data\DevToolsActivePort`). No artificial or generated screenshots have been placed in this directory.

## How to Capture the 10 Required Screenshots

Ensure the Docker stack is running (`docker compose up -d`) and both dashboards are open in your browser at 100% zoom:

- **Original Heatmap Dashboard**: `http://localhost:5601/app/dashboards#/view/p13-nyc-live-ride-demand-heatmap`
- **Phase 6 Analytics Dashboard**: `http://localhost:5601/app/dashboards#/view/p13-nyc-taxi-demand-analytics`

Use Windows Snipping Tool (`Win + Shift + S`) or browser DevTools screenshot capture and save each image in this folder with these exact filenames:

| # | Filename | Dashboard | Panel / View to Capture |
| --- | --- | --- | --- |
| 1 | `01_live_heatmap_dashboard_full.png` | `NYC Live Ride-Demand Heatmap` | Full 7-panel dashboard view |
| 2 | `02_kpi_total_trips_active_zones.png` | `NYC Live Ride-Demand Heatmap` | `Total Trips & Active Zones` KPI & `High-Demand Zones` metric |
| 3 | `03_geographical_heatmap.png` | `NYC Live Ride-Demand Heatmap` | `NYC Pickup Demand Geographic Heatmap` map panel |
| 4 | `04_top_10_pickup_zones.png` | `NYC Live Ride-Demand Heatmap` | `Top 10 Pickup Zones` horizontal bar chart |
| 5 | `05_five_minute_demand_trend.png` | `NYC Live Ride-Demand Heatmap` | `Five-Minute Pickup Demand Trend` line chart |
| 6 | `06_borough_comparison.png` | `NYC Live Ride-Demand Heatmap` | `Borough Demand Comparison` vertical bar chart |
| 7 | `07_high_demand_zone_windows.png` | `NYC Live Ride-Demand Heatmap` | `High-Demand Zone Windows` table panel |
| 8 | `08_analytics_dashboard_full.png` | `NYC Taxi Demand Analytics` | Full 4-panel companion analytics dashboard view |
| 9 | `09_peak_demand_analysis.png` | `NYC Taxi Demand Analytics` | `Peak-Demand Windows` panel |
| 10 | `10_borough_demand_distribution.png` | `NYC Taxi Demand Analytics` | `Borough-Wise Demand Distribution` donut chart |
