"""Kibana Data View, Visualization, Map, and Dashboard provisioning for Phase 4."""

from __future__ import annotations

import json
import logging
from typing import Any

import requests

from elastic.es_config import ElasticConfig

logger = logging.getLogger(__name__)

DEMAND_DATA_VIEW_ID = "p13-taxi-demand-windows"
ZONES_DATA_VIEW_ID = "p13-taxi-zones"
DASHBOARD_ID = "p13-nyc-live-ride-demand-heatmap"
ANALYTICS_DASHBOARD_ID = "p13-nyc-taxi-demand-analytics"


def _kibana_headers() -> dict[str, str]:
    return {
        "kbn-xsrf": "true",
        "Content-Type": "application/json",
    }


def _build_search_source(data_view_id: str, query_str: str = "") -> str:
    return json.dumps(
        {
            "query": {"query": query_str, "language": "kuery"},
            "filter": [],
            "indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index",
        }
    )


def build_kibana_objects(
    demand_data_view_id: str = DEMAND_DATA_VIEW_ID,
    zones_data_view_id: str = ZONES_DATA_VIEW_ID,
    dashboard_title: str = "NYC Live Ride-Demand Heatmap",
    time_from: str = "2024-12-31T23:55:00.000Z",
    time_to: str = "2025-01-01T00:25:00.000Z",
) -> list[dict[str, Any]]:
    """Build Kibana 8.x visualization, map, and dashboard saved-object definitions."""
    # 1. Geographic Heatmap & Zone Demand Map (Kibana Maps)
    map_state = {
        "zoom": 10.6,
        "center": {"lon": -73.95, "lat": 40.73},
        "timeFilters": {"from": time_from, "to": time_to},
        "refreshConfig": {"isPaused": False, "interval": 10000},
        "query": {"query": "", "language": "kuery"},
        "filters": [],
        "settings": {
            "autoFitToDataBounds": False,
            "initialLocation": "LAST_SAVED_LOCATION",
            "showSpatialFilters": True,
            "minZoom": 0,
            "maxZoom": 24,
        },
    }
    map_layers = [
        {
            "id": "p13-basemap-layer",
            "type": "EMS_VECTOR_TILE",
            "alpha": 1,
            "visible": True,
            "minZoom": 0,
            "maxZoom": 24,
            "locale": "__AUTOSELECT__",
            "sourceDescriptor": {
                "type": "EMS_TMS",
                "isAutoSelect": True,
                "lightModeDefault": "road_map_desaturated",
            },
            "style": {
                "type": "EMS_VECTOR_TILE",
                "color": "",
            },
        },
        {
            "id": "p13-zones-boundary-layer",
            "type": "GEOJSON_VECTOR",
            "alpha": 0.4,
            "visible": True,
            "minZoom": 0,
            "maxZoom": 24,
            "sourceDescriptor": {
                "type": "ES_SEARCH",
                "id": "p13-zones-source",
                "indexPatternRefName": "layer_1_index_pattern",
                "geoField": "geometry",
                "scalingType": "LIMIT",
                "limit": 1000,
                "filterByMapBounds": False,
                "tooltipProperties": ["LocationID", "Zone", "Borough", "service_zone"],
                "applyGlobalTime": False,
                "applyGlobalQuery": False,
            },
            "style": {
                "type": "VECTOR",
                "properties": {
                    "fillColor": {"type": "STATIC", "options": {"color": "#E6EEF8"}},
                    "lineColor": {"type": "STATIC", "options": {"color": "#5C7BA2"}},
                    "lineWidth": {"type": "STATIC", "options": {"size": 1}},
                    "iconSize": {"type": "STATIC", "options": {"size": 6}},
                },
                "isTimeAware": False,
            },
            "label": "NYC Taxi Zone Boundaries",
        },
        {
            "id": "p13-demand-heatmap-layer",
            "type": "HEATMAP",
            "alpha": 0.85,
            "visible": True,
            "minZoom": 0,
            "maxZoom": 24,
            "sourceDescriptor": {
                "type": "ES_GEO_GRID",
                "id": "p13-heatmap-source",
                "indexPatternRefName": "layer_2_index_pattern",
                "geoField": "zone_centroid",
                "requestType": "heatmap",
                "resolution": "FINE",
                "metrics": [{"type": "sum", "field": "trip_count", "label": "Trips"}],
                "applyGlobalTime": True,
                "applyGlobalQuery": True,
            },
            "style": {
                "type": "HEATMAP",
                "colorRampName": "theclassic",
            },
            "label": "Pickup Demand Heatmap",
        },
        {
            "id": "p13-demand-zones-layer",
            "type": "GEOJSON_VECTOR",
            "alpha": 0.9,
            "visible": True,
            "minZoom": 0,
            "maxZoom": 24,
            "sourceDescriptor": {
                "type": "ES_SEARCH",
                "id": "p13-demand-points-source",
                "indexPatternRefName": "layer_3_index_pattern",
                "geoField": "zone_centroid",
                "scalingType": "LIMIT",
                "limit": 1000,
                "filterByMapBounds": False,
                "sortField": "trip_count",
                "sortOrder": "desc",
                "tooltipProperties": [
                    "pickup_zone",
                    "pickup_borough",
                    "trip_count",
                    "demand_level",
                    "avg_fare_amount",
                ],
                "applyGlobalTime": True,
                "applyGlobalQuery": True,
            },
            "style": {
                "type": "VECTOR",
                "properties": {
                    "iconSize": {
                        "type": "DYNAMIC",
                        "options": {
                            "field": {"name": "trip_count", "origin": "source"},
                            "minSize": 6,
                            "maxSize": 22,
                            "fieldMetaOptions": {"isEnabled": True, "sigma": 3},
                        },
                    },
                    "fillColor": {
                        "type": "DYNAMIC",
                        "options": {
                            "field": {"name": "trip_count", "origin": "source"},
                            "color": "Yellow to Red",
                            "fieldMetaOptions": {"isEnabled": True, "sigma": 3},
                        },
                    },
                    "lineColor": {"type": "STATIC", "options": {"color": "#1D1E24"}},
                    "lineWidth": {"type": "STATIC", "options": {"size": 1}},
                    "symbolizeAs": {"options": {"value": "circle"}},
                },
                "isTimeAware": True,
            },
            "label": "Zone Demand Hotspots",
        },
    ]

    geo_map_obj = {
        "type": "map",
        "id": "p13-viz-geo-heatmap",
        "attributes": {
            "title": "NYC Pickup Demand Geographic Heatmap",
            "description": "5-minute taxi pickup demand heatmap and zone hotspots",
            "mapStateJSON": json.dumps(map_state),
            "layerListJSON": json.dumps(map_layers),
            "uiStateJSON": json.dumps({"isLayerTOCOpen": False, "openInspector": False}),
        },
        "references": [
            {"id": zones_data_view_id, "name": "layer_1_index_pattern", "type": "index-pattern"},
            {"id": demand_data_view_id, "name": "layer_2_index_pattern", "type": "index-pattern"},
            {"id": demand_data_view_id, "name": "layer_3_index_pattern", "type": "index-pattern"},
        ],
    }

    # 2. Five-minute demand trend (Line Chart)
    demand_trend_vis = {
        "title": "Five-Minute Pickup Demand Trend",
        "type": "line",
        "aggs": [
            {
                "id": "1",
                "enabled": True,
                "type": "sum",
                "params": {"field": "trip_count", "customLabel": "Trips"},
                "schema": "metric",
            },
            {
                "id": "2",
                "enabled": True,
                "type": "date_histogram",
                "params": {
                    "field": "@timestamp",
                    "interval": "5m",
                    "min_doc_count": 1,
                    "extended_bounds": {},
                    "customLabel": "5-Minute Window",
                },
                "schema": "segment",
            },
        ],
        "params": {
            "type": "line",
            "grid": {"categoryLines": False},
            "categoryAxes": [
                {
                    "id": "CategoryAxis-1",
                    "type": "category",
                    "position": "bottom",
                    "show": True,
                    "scale": {"type": "linear"},
                    "labels": {"show": True, "filter": True, "truncate": 100},
                    "title": {},
                    "style": {},
                }
            ],
            "valueAxes": [
                {
                    "id": "ValueAxis-1",
                    "name": "LeftAxis-1",
                    "type": "value",
                    "position": "left",
                    "show": True,
                    "scale": {"type": "linear", "mode": "normal"},
                    "labels": {"show": True, "rotate": 0, "filter": True, "truncate": 100},
                    "title": {"text": "Trips"},
                    "style": {},
                }
            ],
            "seriesParams": [
                {
                    "show": True,
                    "type": "line",
                    "mode": "normal",
                    "data": {"label": "Trips", "id": "1"},
                    "valueAxis": "ValueAxis-1",
                    "drawLinesBetweenPoints": True,
                    "lineWidth": 2,
                    "interpolate": "linear",
                    "showCircles": True,
                    "circlesRadius": 1,
                }
            ],
            "addTooltip": True,
            "detailedTooltip": True,
            "palette": {"type": "palette", "name": "default"},
            "addLegend": True,
            "legendPosition": "right",
            "times": [],
            "addTimeMarker": False,
        },
    }
    demand_trend_obj = {
        "type": "visualization",
        "id": "p13-viz-demand-trend",
        "attributes": {
            "title": "Five-Minute Pickup Demand Trend",
            "visState": json.dumps(demand_trend_vis),
            "uiStateJSON": "{}",
            "description": "Time-series of total taxi trip counts per 5-minute window",
            "kibanaSavedObjectMeta": {"searchSourceJSON": _build_search_source(demand_data_view_id)},
        },
        "references": [
            {
                "id": demand_data_view_id,
                "name": "kibanaSavedObjectMeta.searchSourceJSON.index",
                "type": "index-pattern",
            }
        ],
    }

    # 3. Top 10 pickup zones (Horizontal Bar)
    top10_vis = {
        "title": "Top 10 Pickup Zones",
        "type": "horizontal_bar",
        "aggs": [
            {
                "id": "1",
                "enabled": True,
                "type": "sum",
                "params": {"field": "trip_count", "customLabel": "Total Pickups"},
                "schema": "metric",
            },
            {
                "id": "2",
                "enabled": True,
                "type": "terms",
                "params": {
                    "field": "pickup_zone",
                    "orderBy": "1",
                    "order": "desc",
                    "size": 10,
                    "customLabel": "Pickup Zone",
                },
                "schema": "segment",
            },
        ],
        "params": {
            "type": "histogram",
            "grid": {"categoryLines": False},
            "addTooltip": True,
            "detailedTooltip": True,
            "palette": {"type": "palette", "name": "default"},
            "addLegend": False,
            "legendPosition": "right",
            "categoryAxes": [
                {
                    "id": "CategoryAxis-1",
                    "type": "category",
                    "position": "left",
                    "show": True,
                    "scale": {"type": "linear"},
                    "labels": {"show": True, "rotate": 0, "filter": True, "truncate": 200},
                    "title": {},
                    "style": {},
                }
            ],
            "valueAxes": [
                {
                    "id": "ValueAxis-1",
                    "name": "LeftAxis-1",
                    "type": "value",
                    "position": "bottom",
                    "show": True,
                    "scale": {"type": "linear", "mode": "normal"},
                    "labels": {"show": True, "rotate": 75, "filter": True, "truncate": 100},
                    "title": {"text": "Total Pickups"},
                    "style": {},
                }
            ],
            "seriesParams": [
                {
                    "show": True,
                    "type": "histogram",
                    "mode": "normal",
                    "data": {"label": "Total Pickups", "id": "1"},
                    "valueAxis": "ValueAxis-1",
                }
            ],
            "times": [],
            "addTimeMarker": False,
        },
    }
    top10_obj = {
        "type": "visualization",
        "id": "p13-viz-top10-zones",
        "attributes": {
            "title": "Top 10 Pickup Zones",
            "visState": json.dumps(top10_vis),
            "uiStateJSON": "{}",
            "description": "Top 10 taxi pickup zones ranked by cumulative trip count",
            "kibanaSavedObjectMeta": {"searchSourceJSON": _build_search_source(demand_data_view_id)},
        },
        "references": [
            {
                "id": demand_data_view_id,
                "name": "kibanaSavedObjectMeta.searchSourceJSON.index",
                "type": "index-pattern",
            }
        ],
    }

    # 4. Total Trips & Active Zones Metrics
    kpi_vis = {
        "title": "Total Trips & Active Zones",
        "type": "metric",
        "aggs": [
            {
                "id": "1",
                "enabled": True,
                "type": "sum",
                "params": {"field": "trip_count", "customLabel": "Total Trips"},
                "schema": "metric",
            },
            {
                "id": "2",
                "enabled": True,
                "type": "cardinality",
                "params": {"field": "PULocationID", "customLabel": "Active Pickup Zones"},
                "schema": "metric",
            },
            {
                "id": "3",
                "enabled": True,
                "type": "avg",
                "params": {"field": "avg_fare_amount", "customLabel": "Avg Fare ($)"},
                "schema": "metric",
            },
        ],
        "params": {
            "addTooltip": True,
            "addLegend": False,
            "type": "metric",
            "metric": {
                "percentageMode": False,
                "useRanges": False,
                "colorSchema": "Green to Red",
                "metricColorMode": "None",
                "colorsRange": [{"from": 0, "to": 10000}],
                "labels": {"show": True},
                "invertColors": False,
                "style": {"bgFill": "#000", "bgColor": False, "labelColor": False, "subText": "", "fontSize": 36},
            },
        },
    }
    kpi_obj = {
        "type": "visualization",
        "id": "p13-viz-kpi-metrics",
        "attributes": {
            "title": "Total Trips & Active Zones",
            "visState": json.dumps(kpi_vis),
            "uiStateJSON": "{}",
            "description": "Total trips, active zones, and average fare",
            "kibanaSavedObjectMeta": {"searchSourceJSON": _build_search_source(demand_data_view_id)},
        },
        "references": [
            {
                "id": demand_data_view_id,
                "name": "kibanaSavedObjectMeta.searchSourceJSON.index",
                "type": "index-pattern",
            }
        ],
    }

    # 5. High-Demand Zone Count Metric (filtered to is_high_demand: true)
    high_demand_metric_vis = {
        "title": "High-Demand Zones",
        "type": "metric",
        "aggs": [
            {
                "id": "1",
                "enabled": True,
                "type": "cardinality",
                "params": {"field": "PULocationID", "customLabel": "High-Demand Zones"},
                "schema": "metric",
            },
            {
                "id": "2",
                "enabled": True,
                "type": "count",
                "params": {"customLabel": "High-Demand Windows"},
                "schema": "metric",
            },
        ],
        "params": {
            "addTooltip": True,
            "addLegend": False,
            "type": "metric",
            "metric": {
                "percentageMode": False,
                "useRanges": False,
                "colorSchema": "Green to Red",
                "metricColorMode": "Labels",
                "colorsRange": [{"from": 0, "to": 10000}],
                "labels": {"show": True},
                "invertColors": False,
                "style": {"bgFill": "#000", "bgColor": False, "labelColor": False, "subText": "", "fontSize": 36},
            },
        },
    }
    high_demand_metric_obj = {
        "type": "visualization",
        "id": "p13-viz-high-demand-count",
        "attributes": {
            "title": "High-Demand Zones",
            "visState": json.dumps(high_demand_metric_vis),
            "uiStateJSON": "{}",
            "description": "Count of unique high-demand pickup zones and flagged windows",
            "kibanaSavedObjectMeta": {
                "searchSourceJSON": _build_search_source(demand_data_view_id, query_str="is_high_demand: true")
            },
        },
        "references": [
            {
                "id": demand_data_view_id,
                "name": "kibanaSavedObjectMeta.searchSourceJSON.index",
                "type": "index-pattern",
            }
        ],
    }

    # 6. Borough-Level Comparison (Vertical Bar)
    borough_vis = {
        "title": "Borough Demand Comparison",
        "type": "histogram",
        "aggs": [
            {
                "id": "1",
                "enabled": True,
                "type": "sum",
                "params": {"field": "trip_count", "customLabel": "Trips"},
                "schema": "metric",
            },
            {
                "id": "2",
                "enabled": True,
                "type": "terms",
                "params": {
                    "field": "pickup_borough",
                    "orderBy": "1",
                    "order": "desc",
                    "size": 8,
                    "customLabel": "Borough",
                },
                "schema": "segment",
            },
        ],
        "params": {
            "type": "histogram",
            "grid": {"categoryLines": False},
            "addTooltip": True,
            "detailedTooltip": True,
            "palette": {"type": "palette", "name": "default"},
            "addLegend": False,
            "legendPosition": "right",
            "categoryAxes": [
                {
                    "id": "CategoryAxis-1",
                    "type": "category",
                    "position": "bottom",
                    "show": True,
                    "scale": {"type": "linear"},
                    "labels": {"show": True, "filter": True, "truncate": 100},
                    "title": {},
                    "style": {},
                }
            ],
            "valueAxes": [
                {
                    "id": "ValueAxis-1",
                    "name": "LeftAxis-1",
                    "type": "value",
                    "position": "left",
                    "show": True,
                    "scale": {"type": "linear", "mode": "normal"},
                    "labels": {"show": True, "rotate": 0, "filter": True, "truncate": 100},
                    "title": {"text": "Trips"},
                    "style": {},
                }
            ],
            "seriesParams": [
                {
                    "show": True,
                    "type": "histogram",
                    "mode": "normal",
                    "data": {"label": "Trips", "id": "1"},
                    "valueAxis": "ValueAxis-1",
                }
            ],
            "times": [],
            "addTimeMarker": False,
        },
    }
    borough_obj = {
        "type": "visualization",
        "id": "p13-viz-borough-comparison",
        "attributes": {
            "title": "Borough Demand Comparison",
            "visState": json.dumps(borough_vis),
            "uiStateJSON": "{}",
            "description": "Pickup trip counts compared across NYC boroughs",
            "kibanaSavedObjectMeta": {"searchSourceJSON": _build_search_source(demand_data_view_id)},
        },
        "references": [
            {
                "id": demand_data_view_id,
                "name": "kibanaSavedObjectMeta.searchSourceJSON.index",
                "type": "index-pattern",
            }
        ],
    }

    # 7. High-Demand Zones Table
    high_demand_table_vis = {
        "title": "High-Demand Zone Windows",
        "type": "table",
        "aggs": [
            {
                "id": "1",
                "enabled": True,
                "type": "sum",
                "params": {"field": "trip_count", "customLabel": "Trips"},
                "schema": "metric",
            },
            {
                "id": "2",
                "enabled": True,
                "type": "terms",
                "params": {"field": "pickup_zone", "orderBy": "1", "order": "desc", "size": 15, "customLabel": "Zone"},
                "schema": "bucket",
            },
            {
                "id": "3",
                "enabled": True,
                "type": "terms",
                "params": {"field": "pickup_borough", "orderBy": "1", "order": "desc", "size": 5, "customLabel": "Borough"},
                "schema": "bucket",
            },
        ],
        "params": {"perPage": 10, "showPartialRows": False, "showMetricsAtAllLevels": False, "showTotal": False},
    }
    high_demand_table_obj = {
        "type": "visualization",
        "id": "p13-viz-high-demand-table",
        "attributes": {
            "title": "High-Demand Zone Windows",
            "visState": json.dumps(high_demand_table_vis),
            "uiStateJSON": "{}",
            "description": "Table of zones exceeding the high-demand threshold",
            "kibanaSavedObjectMeta": {
                "searchSourceJSON": _build_search_source(demand_data_view_id, query_str="is_high_demand: true")
            },
        },
        "references": [
            {
                "id": demand_data_view_id,
                "name": "kibanaSavedObjectMeta.searchSourceJSON.index",
                "type": "index-pattern",
            }
        ],
    }

    # 8. Dashboard: NYC Live Ride-Demand Heatmap (48-column Kibana grid)
    panels = [
        {"version": "8.17.3", "type": "visualization", "gridData": {"x": 0, "y": 0, "w": 30, "h": 7, "i": "1"}, "panelIndex": "1", "panelRefName": "panel_1"},
        {"version": "8.17.3", "type": "visualization", "gridData": {"x": 30, "y": 0, "w": 18, "h": 7, "i": "2"}, "panelIndex": "2", "panelRefName": "panel_2"},
        {"version": "8.17.3", "type": "map", "gridData": {"x": 0, "y": 7, "w": 28, "h": 18, "i": "3"}, "panelIndex": "3", "panelRefName": "panel_3"},
        {"version": "8.17.3", "type": "visualization", "gridData": {"x": 28, "y": 7, "w": 20, "h": 18, "i": "4"}, "panelIndex": "4", "panelRefName": "panel_4"},
        {"version": "8.17.3", "type": "visualization", "gridData": {"x": 0, "y": 25, "w": 24, "h": 14, "i": "5"}, "panelIndex": "5", "panelRefName": "panel_5"},
        {"version": "8.17.3", "type": "visualization", "gridData": {"x": 24, "y": 25, "w": 24, "h": 14, "i": "6"}, "panelIndex": "6", "panelRefName": "panel_6"},
        {"version": "8.17.3", "type": "visualization", "gridData": {"x": 0, "y": 39, "w": 48, "h": 12, "i": "7"}, "panelIndex": "7", "panelRefName": "panel_7"},
    ]
    dashboard_obj = {
        "type": "dashboard",
        "id": DASHBOARD_ID,
        "attributes": {
            "title": dashboard_title,
            "description": "Live NYC Yellow Taxi 5-minute pickup demand heatmap, high-demand alerts, and borough analytics.",
            "panelsJSON": json.dumps(panels),
            "optionsJSON": json.dumps({"useMargins": True, "syncColors": False, "syncCursor": True, "syncTooltips": False, "hidePanelTitles": False}),
            "timeRestore": True,
            "timeFrom": time_from,
            "timeTo": time_to,
            "refreshInterval": {"pause": False, "value": 10000},
            "kibanaSavedObjectMeta": {
                "searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"}, "filter": []})
            },
        },
        "references": [
            {"id": "p13-viz-kpi-metrics", "name": "panel_1", "type": "visualization"},
            {"id": "p13-viz-high-demand-count", "name": "panel_2", "type": "visualization"},
            {"id": "p13-viz-geo-heatmap", "name": "panel_3", "type": "map"},
            {"id": "p13-viz-top10-zones", "name": "panel_4", "type": "visualization"},
            {"id": "p13-viz-demand-trend", "name": "panel_5", "type": "visualization"},
            {"id": "p13-viz-borough-comparison", "name": "panel_6", "type": "visualization"},
            {"id": "p13-viz-high-demand-table", "name": "panel_7", "type": "visualization"},
        ],
    }

    return [
        geo_map_obj,
        demand_trend_obj,
        top10_obj,
        kpi_obj,
        high_demand_metric_obj,
        borough_obj,
        high_demand_table_obj,
        dashboard_obj,
    ]


def build_analytics_dashboard_objects(
    demand_data_view_id: str = DEMAND_DATA_VIEW_ID,
    dashboard_title: str = "NYC Taxi Demand Analytics",
    time_from: str = "2024-12-31T23:55:00.000Z",
    time_to: str = "2025-01-01T00:25:00.000Z",
) -> list[dict[str, Any]]:
    """Build companion Phase 6 analytical visualizations and dashboard saved objects.

    Keeps the original Phase 4 'NYC Live Ride-Demand Heatmap' dashboard untouched.
    """
    # 1. Peak-Demand Windows (5-Minute Total & Peak Zone Pickups)
    peak_windows_vis = {
        "title": "Peak-Demand Windows",
        "type": "histogram",
        "aggs": [
            {
                "id": "1",
                "enabled": True,
                "type": "sum",
                "params": {"field": "trip_count", "customLabel": "Window Total Pickups"},
                "schema": "metric",
            },
            {
                "id": "3",
                "enabled": True,
                "type": "max",
                "params": {"field": "trip_count", "customLabel": "Peak Zone Pickups"},
                "schema": "metric",
            },
            {
                "id": "2",
                "enabled": True,
                "type": "date_histogram",
                "params": {
                    "field": "@timestamp",
                    "interval": "5m",
                    "min_doc_count": 1,
                    "extended_bounds": {},
                    "customLabel": "5-Minute Window",
                },
                "schema": "segment",
            },
        ],
        "params": {
            "type": "histogram",
            "grid": {"categoryLines": False},
            "addTooltip": True,
            "detailedTooltip": True,
            "palette": {"type": "palette", "name": "default"},
            "addLegend": True,
            "legendPosition": "right",
            "categoryAxes": [
                {
                    "id": "CategoryAxis-1",
                    "type": "category",
                    "position": "bottom",
                    "show": True,
                    "scale": {"type": "linear"},
                    "labels": {"show": True, "filter": True, "truncate": 100},
                    "title": {},
                    "style": {},
                }
            ],
            "valueAxes": [
                {
                    "id": "ValueAxis-1",
                    "name": "LeftAxis-1",
                    "type": "value",
                    "position": "left",
                    "show": True,
                    "scale": {"type": "linear", "mode": "normal"},
                    "labels": {"show": True, "rotate": 0, "filter": True, "truncate": 100},
                    "title": {"text": "Pickups"},
                    "style": {},
                }
            ],
            "seriesParams": [
                {
                    "show": True,
                    "type": "histogram",
                    "mode": "normal",
                    "data": {"label": "Window Total Pickups", "id": "1"},
                    "valueAxis": "ValueAxis-1",
                },
                {
                    "show": True,
                    "type": "line",
                    "mode": "normal",
                    "data": {"label": "Peak Zone Pickups", "id": "3"},
                    "valueAxis": "ValueAxis-1",
                    "drawLinesBetweenPoints": True,
                    "lineWidth": 2,
                    "showCircles": True,
                    "interpolate": "linear",
                },
            ],
            "times": [],
            "addTimeMarker": False,
        },
    }
    peak_windows_obj = {
        "type": "visualization",
        "id": "p13-viz-analytics-peak-windows",
        "attributes": {
            "title": "Peak-Demand Windows",
            "visState": json.dumps(peak_windows_vis),
            "uiStateJSON": "{}",
            "description": "5-minute window total pickups and single-zone peak intensity",
            "kibanaSavedObjectMeta": {"searchSourceJSON": _build_search_source(demand_data_view_id)},
        },
        "references": [
            {
                "id": demand_data_view_id,
                "name": "kibanaSavedObjectMeta.searchSourceJSON.index",
                "type": "index-pattern",
            }
        ],
    }

    # 2. Borough-Wise Demand Distribution (Donut Chart)
    borough_share_vis = {
        "title": "Borough-Wise Demand Distribution",
        "type": "pie",
        "aggs": [
            {
                "id": "1",
                "enabled": True,
                "type": "sum",
                "params": {"field": "trip_count", "customLabel": "Total Pickups"},
                "schema": "metric",
            },
            {
                "id": "2",
                "enabled": True,
                "type": "terms",
                "params": {
                    "field": "pickup_borough",
                    "orderBy": "1",
                    "order": "desc",
                    "size": 10,
                    "otherBucket": False,
                    "otherBucketLabel": "Other",
                    "missingBucket": True,
                    "missingBucketLabel": "Missing",
                    "customLabel": "Borough",
                },
                "schema": "segment",
            },
        ],
        "params": {
            "type": "pie",
            "addTooltip": True,
            "addLegend": True,
            "legendPosition": "right",
            "isDonut": True,
            "labels": {"show": True, "values": True, "last_level": True, "truncate": 100},
        },
    }
    borough_share_obj = {
        "type": "visualization",
        "id": "p13-viz-analytics-borough-distribution",
        "attributes": {
            "title": "Borough-Wise Demand Distribution",
            "visState": json.dumps(borough_share_vis),
            "uiStateJSON": "{}",
            "description": "Percentage share of taxi pickups across NYC boroughs",
            "kibanaSavedObjectMeta": {"searchSourceJSON": _build_search_source(demand_data_view_id)},
        },
        "references": [
            {
                "id": demand_data_view_id,
                "name": "kibanaSavedObjectMeta.searchSourceJSON.index",
                "type": "index-pattern",
            }
        ],
    }

    # 3. High-Demand Zone Frequency (Horizontal Bar filtered to is_high_demand: true)
    hd_freq_vis = {
        "title": "High-Demand Zone Frequency",
        "type": "horizontal_bar",
        "aggs": [
            {
                "id": "1",
                "enabled": True,
                "type": "count",
                "params": {"customLabel": "High-Demand Windows"},
                "schema": "metric",
            },
            {
                "id": "2",
                "enabled": True,
                "type": "terms",
                "params": {
                    "field": "pickup_zone",
                    "orderBy": "1",
                    "order": "desc",
                    "size": 15,
                    "customLabel": "Pickup Zone",
                },
                "schema": "segment",
            },
        ],
        "params": {
            "type": "histogram",
            "grid": {"categoryLines": False},
            "addTooltip": True,
            "detailedTooltip": True,
            "palette": {"type": "palette", "name": "default"},
            "addLegend": False,
            "legendPosition": "right",
            "categoryAxes": [
                {
                    "id": "CategoryAxis-1",
                    "type": "category",
                    "position": "left",
                    "show": True,
                    "scale": {"type": "linear"},
                    "labels": {"show": True, "rotate": 0, "filter": True, "truncate": 200},
                    "title": {},
                    "style": {},
                }
            ],
            "valueAxes": [
                {
                    "id": "ValueAxis-1",
                    "name": "LeftAxis-1",
                    "type": "value",
                    "position": "bottom",
                    "show": True,
                    "scale": {"type": "linear", "mode": "normal"},
                    "labels": {"show": True, "rotate": 0, "filter": True, "truncate": 100},
                    "title": {"text": "High-Demand Windows"},
                    "style": {},
                }
            ],
            "seriesParams": [
                {
                    "show": True,
                    "type": "histogram",
                    "mode": "normal",
                    "data": {"label": "High-Demand Windows", "id": "1"},
                    "valueAxis": "ValueAxis-1",
                }
            ],
            "times": [],
            "addTimeMarker": False,
        },
    }
    hd_freq_obj = {
        "type": "visualization",
        "id": "p13-viz-analytics-high-demand-freq",
        "attributes": {
            "title": "High-Demand Zone Frequency",
            "visState": json.dumps(hd_freq_vis),
            "uiStateJSON": "{}",
            "description": "Zones ranked by frequency of exceeding the high-demand threshold",
            "kibanaSavedObjectMeta": {
                "searchSourceJSON": _build_search_source(demand_data_view_id, query_str="is_high_demand: true")
            },
        },
        "references": [
            {
                "id": demand_data_view_id,
                "name": "kibanaSavedObjectMeta.searchSourceJSON.index",
                "type": "index-pattern",
            }
        ],
    }

    # 4. Demand Contribution by Zone (Summary Table with Total Pickups & Avg Fare)
    zone_contrib_vis = {
        "title": "Demand Contribution by Zone",
        "type": "table",
        "aggs": [
            {
                "id": "1",
                "enabled": True,
                "type": "sum",
                "params": {"field": "trip_count", "customLabel": "Total Pickups"},
                "schema": "metric",
            },
            {
                "id": "2",
                "enabled": True,
                "type": "avg",
                "params": {"field": "avg_fare_amount", "customLabel": "Avg Fare ($)"},
                "schema": "metric",
            },
            {
                "id": "3",
                "enabled": True,
                "type": "terms",
                "params": {"field": "pickup_zone", "orderBy": "1", "order": "desc", "size": 25, "customLabel": "Pickup Zone"},
                "schema": "bucket",
            },
            {
                "id": "4",
                "enabled": True,
                "type": "terms",
                "params": {"field": "pickup_borough", "orderBy": "1", "order": "desc", "size": 5, "customLabel": "Borough"},
                "schema": "bucket",
            },
        ],
        "params": {"perPage": 12, "showPartialRows": False, "showMetricsAtAllLevels": False, "showTotal": True, "totalFunc": "sum"},
    }
    zone_contrib_obj = {
        "type": "visualization",
        "id": "p13-viz-analytics-zone-contribution",
        "attributes": {
            "title": "Demand Contribution by Zone",
            "visState": json.dumps(zone_contrib_vis),
            "uiStateJSON": "{}",
            "description": "Zone-level demand contribution, borough breakdown, and average fare",
            "kibanaSavedObjectMeta": {"searchSourceJSON": _build_search_source(demand_data_view_id)},
        },
        "references": [
            {
                "id": demand_data_view_id,
                "name": "kibanaSavedObjectMeta.searchSourceJSON.index",
                "type": "index-pattern",
            }
        ],
    }

    analytics_panels = [
        {"version": "8.17.3", "type": "visualization", "gridData": {"x": 0, "y": 0, "w": 24, "h": 14, "i": "1"}, "panelIndex": "1", "panelRefName": "panel_1"},
        {"version": "8.17.3", "type": "visualization", "gridData": {"x": 24, "y": 0, "w": 24, "h": 14, "i": "2"}, "panelIndex": "2", "panelRefName": "panel_2"},
        {"version": "8.17.3", "type": "visualization", "gridData": {"x": 0, "y": 14, "w": 24, "h": 16, "i": "3"}, "panelIndex": "3", "panelRefName": "panel_3"},
        {"version": "8.17.3", "type": "visualization", "gridData": {"x": 24, "y": 14, "w": 24, "h": 16, "i": "4"}, "panelIndex": "4", "panelRefName": "panel_4"},
    ]
    analytics_dashboard_obj = {
        "type": "dashboard",
        "id": ANALYTICS_DASHBOARD_ID,
        "attributes": {
            "title": dashboard_title,
            "description": "Phase 6 analytical views: peak-demand windows, borough demand share, high-demand zone frequency, and zone contribution.",
            "panelsJSON": json.dumps(analytics_panels),
            "optionsJSON": json.dumps({"useMargins": True, "syncColors": False, "syncCursor": True, "syncTooltips": False, "hidePanelTitles": False}),
            "timeRestore": True,
            "timeFrom": time_from,
            "timeTo": time_to,
            "refreshInterval": {"pause": True, "value": 0},
            "kibanaSavedObjectMeta": {
                "searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"}, "filter": []})
            },
        },
        "references": [
            {"id": "p13-viz-analytics-peak-windows", "name": "panel_1", "type": "visualization"},
            {"id": "p13-viz-analytics-borough-distribution", "name": "panel_2", "type": "visualization"},
            {"id": "p13-viz-analytics-high-demand-freq", "name": "panel_3", "type": "visualization"},
            {"id": "p13-viz-analytics-zone-contribution", "name": "panel_4", "type": "visualization"},
        ],
    }

    return [
        peak_windows_obj,
        borough_share_obj,
        hd_freq_obj,
        zone_contrib_obj,
        analytics_dashboard_obj,
    ]


class KibanaProvisioner:
    """Provisions Kibana Data Views, Visualizations, Maps, and the Ride-Demand Dashboard."""

    def __init__(
        self,
        config: ElasticConfig | None = None,
        session: requests.Session | None = None,
    ) -> None:
        self.config = config or ElasticConfig()
        self.session = session or requests.Session()

    def check_status(self) -> dict[str, Any]:
        resp = self.session.get(
            f"{self.config.kibana_url}/api/status",
            timeout=self.config.request_timeout_seconds,
        )
        resp.raise_for_status()
        return resp.json()

    def upsert_data_view(
        self,
        data_view_id: str,
        title_pattern: str,
        name: str,
        time_field_name: str | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "data_view": {
                "id": data_view_id,
                "title": title_pattern,
                "name": name,
            },
            "override": True,
        }
        if time_field_name:
            payload["data_view"]["timeFieldName"] = time_field_name

        resp = self.session.post(
            f"{self.config.kibana_url}/api/data_views/data_view",
            headers=_kibana_headers(),
            json=payload,
            timeout=self.config.request_timeout_seconds,
        )
        resp.raise_for_status()
        return resp.json()

    def upsert_saved_object(self, obj: dict[str, Any]) -> dict[str, Any]:
        obj_type = obj["type"]
        obj_id = obj["id"]
        body = {
            "attributes": obj["attributes"],
            "references": obj.get("references", []),
        }
        resp = self.session.post(
            f"{self.config.kibana_url}/api/saved_objects/{obj_type}/{obj_id}?overwrite=true",
            headers=_kibana_headers(),
            json=body,
            timeout=self.config.request_timeout_seconds,
        )
        resp.raise_for_status()
        return resp.json()

    def provision_analytics_dashboard(
        self,
        time_from: str = "2024-12-31T23:55:00.000Z",
        time_to: str = "2025-01-01T00:25:00.000Z",
    ) -> dict[str, Any]:
        """Provision the companion Phase 6 'NYC Taxi Demand Analytics' dashboard."""
        objects = build_analytics_dashboard_objects(
            demand_data_view_id=DEMAND_DATA_VIEW_ID,
            dashboard_title="NYC Taxi Demand Analytics",
            time_from=time_from,
            time_to=time_to,
        )
        created_ids: list[str] = []
        for obj in objects:
            self.upsert_saved_object(obj)
            created_ids.append(f"{obj['type']}:{obj['id']}")

        analytics_url = f"{self.config.kibana_url}/app/dashboards#/view/{ANALYTICS_DASHBOARD_ID}"
        logger.info("Provisioned companion Kibana dashboard 'NYC Taxi Demand Analytics' at %s", analytics_url)
        return {
            "saved_objects": created_ids,
            "analytics_dashboard_id": ANALYTICS_DASHBOARD_ID,
            "analytics_dashboard_title": "NYC Taxi Demand Analytics",
            "analytics_dashboard_url": analytics_url,
        }

    def provision_all(
        self,
        time_from: str = "2024-12-31T23:55:00.000Z",
        time_to: str = "2025-01-01T00:25:00.000Z",
    ) -> dict[str, Any]:
        """Create/update data views, visualizations, map, and dashboard in Kibana."""
        self.upsert_data_view(
            data_view_id=DEMAND_DATA_VIEW_ID,
            title_pattern=f"{self.config.demand_index_name}*",
            name=self.config.kibana_data_view_title,
            time_field_name="@timestamp",
        )
        self.upsert_data_view(
            data_view_id=ZONES_DATA_VIEW_ID,
            title_pattern=f"{self.config.zones_index_name}*",
            name="NYC Taxi Zone Boundaries",
            time_field_name=None,
        )

        objects = build_kibana_objects(
            demand_data_view_id=DEMAND_DATA_VIEW_ID,
            zones_data_view_id=ZONES_DATA_VIEW_ID,
            dashboard_title=self.config.kibana_dashboard_title,
            time_from=time_from,
            time_to=time_to,
        )
        created_ids: list[str] = []
        for obj in objects:
            self.upsert_saved_object(obj)
            created_ids.append(f"{obj['type']}:{obj['id']}")

        analytics_info = self.provision_analytics_dashboard(time_from=time_from, time_to=time_to)
        created_ids.extend(analytics_info["saved_objects"])

        dashboard_url = f"{self.config.kibana_url}/app/dashboards#/view/{DASHBOARD_ID}"
        logger.info("Provisioned Kibana dashboard '%s' at %s", self.config.kibana_dashboard_title, dashboard_url)
        return {
            "data_views": [DEMAND_DATA_VIEW_ID, ZONES_DATA_VIEW_ID],
            "saved_objects": created_ids,
            "dashboard_id": DASHBOARD_ID,
            "dashboard_title": self.config.kibana_dashboard_title,
            "dashboard_url": dashboard_url,
            "analytics_dashboard_id": analytics_info["analytics_dashboard_id"],
            "analytics_dashboard_title": analytics_info["analytics_dashboard_title"],
            "analytics_dashboard_url": analytics_info["analytics_dashboard_url"],
        }


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)-8s | %(message)s")
    result = KibanaProvisioner().provision_all()
    print(json.dumps(result, indent=2))
