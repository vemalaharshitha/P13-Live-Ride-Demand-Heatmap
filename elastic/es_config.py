"""Environment-driven configuration for Elasticsearch and Kibana (Phase 4)."""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(slots=True)
class ElasticConfig:
    """Connection, index, and retry configuration loaded from environment or overrides."""

    es_url: str = os.getenv("ELASTICSEARCH_URL", "http://localhost:9200")
    es_username: str | None = os.getenv("ELASTICSEARCH_USERNAME") or None
    es_password: str | None = os.getenv("ELASTICSEARCH_PASSWORD") or None
    es_api_key: str | None = os.getenv("ELASTICSEARCH_API_KEY") or None

    demand_index_name: str = os.getenv("ES_DEMAND_INDEX", "taxi-demand-windows")
    zones_index_name: str = os.getenv("ES_ZONES_INDEX", "taxi-zones")

    kibana_url: str = os.getenv("KIBANA_URL", "http://localhost:5601")
    kibana_data_view_title: str = os.getenv("KIBANA_DATA_VIEW_TITLE", "NYC Taxi Demand Windows")
    kibana_dashboard_title: str = os.getenv(
        "KIBANA_DASHBOARD_TITLE", "NYC Live Ride-Demand Heatmap"
    )

    request_timeout_seconds: float = float(os.getenv("ES_TIMEOUT_SECONDS", "15.0"))
    max_retries: int = int(os.getenv("ES_MAX_RETRIES", "3"))
    retry_backoff_seconds: float = float(os.getenv("ES_RETRY_BACKOFF_SECONDS", "1.0"))
    bulk_chunk_size: int = int(os.getenv("ES_BULK_CHUNK_SIZE", "500"))
    verify_certs: bool = os.getenv("ES_VERIFY_CERTS", "false").lower() in {"1", "true", "yes"}

    def __post_init__(self) -> None:
        if not self.es_url.strip():
            raise ValueError("es_url must not be empty")
        if not self.demand_index_name.strip():
            raise ValueError("demand_index_name must not be empty")
        if not self.zones_index_name.strip():
            raise ValueError("zones_index_name must not be empty")
        if self.max_retries < 0:
            raise ValueError(f"max_retries must be >= 0, got {self.max_retries}")
        if self.bulk_chunk_size <= 0:
            raise ValueError(f"bulk_chunk_size must be positive, got {self.bulk_chunk_size}")
        if self.request_timeout_seconds <= 0:
            raise ValueError(
                f"request_timeout_seconds must be positive, got {self.request_timeout_seconds}"
            )

    def to_client_kwargs(self) -> dict[str, object]:
        """Build keyword arguments for elasticsearch.Elasticsearch."""
        kwargs: dict[str, object] = {
            "hosts": [self.es_url],
            "request_timeout": self.request_timeout_seconds,
            "verify_certs": self.verify_certs,
        }
        if self.es_api_key:
            kwargs["api_key"] = self.es_api_key
        elif self.es_username and self.es_password:
            kwargs["basic_auth"] = (self.es_username, self.es_password)
        return kwargs
