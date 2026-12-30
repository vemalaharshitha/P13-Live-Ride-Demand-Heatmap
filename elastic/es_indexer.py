"""Elasticsearch bulk indexing service with deterministic IDs and retry handling."""

from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Protocol

from elasticsearch import ApiError, ConnectionError as ESConnectionError, Elasticsearch, TransportError
from elasticsearch.helpers import bulk
from shapely.geometry import shape

from config.settings import ZONE_BOUNDARIES_GEOJSON_PATH
from elastic.es_config import ElasticConfig
from elastic.es_mappings import get_demand_windows_index_body, get_taxi_zones_index_body

logger = logging.getLogger(__name__)


class ElasticsearchClientProtocol(Protocol):
    """Minimal Elasticsearch client interface supporting dependency injection for tests."""

    @property
    def indices(self) -> Any: ...

    def info(self) -> Any: ...

    def count(self, *, index: str) -> Any: ...


@dataclass
class IndexerStats:
    """Tracks Elasticsearch bulk indexing attempts, successes, and failures."""

    batches_indexed: int = 0
    documents_indexed: int = 0
    late_updates_indexed: int = 0
    failed_documents: int = 0
    retries_used: int = 0
    errors: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "batches_indexed": self.batches_indexed,
            "documents_indexed": self.documents_indexed,
            "late_updates_indexed": self.late_updates_indexed,
            "failed_documents": self.failed_documents,
            "retries_used": self.retries_used,
            "sample_errors": self.errors[:10],
        }


class ElasticsearchIndexer:
    """Manages index creation and idempotent bulk indexing into Elasticsearch."""

    def __init__(
        self,
        config: ElasticConfig | None = None,
        client: Any = None,
        bulk_fn: Callable[..., tuple[int, list[Any]]] | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self.config = config or ElasticConfig()
        self._owns_client = client is None
        self.client: Any = (
            client if client is not None else Elasticsearch(**self.config.to_client_kwargs())
        )
        self._bulk_fn = bulk_fn if bulk_fn is not None else bulk
        self._sleep_fn = sleep_fn
        self._ensured_indices: set[str] = set()
        self.stats = IndexerStats()

    def close(self) -> None:
        if self._owns_client and hasattr(self.client, "close"):
            self.client.close()

    def check_health(self) -> dict[str, Any]:
        """Query cluster health from Elasticsearch."""
        return dict(self.client.cluster.health())

    def ensure_index(self, index_name: str, body: dict[str, Any]) -> bool:
        """Create index with explicit mappings if it does not already exist."""
        if index_name in self._ensured_indices:
            return False

        if self.client.indices.exists(index=index_name):
            self._ensured_indices.add(index_name)
            return False

        try:
            self.client.indices.create(index=index_name, body=body)
            logger.info("Created Elasticsearch index '%s'.", index_name)
            self._ensured_indices.add(index_name)
            return True
        except ApiError as exc:
            if getattr(exc, "error", "") == "resource_already_exists_exception":
                self._ensured_indices.add(index_name)
                return False
            raise

    def ensure_demand_index(self) -> bool:
        """Ensure the 5-minute taxi demand index exists with proper geo_point & date mappings."""
        return self.ensure_index(
            index_name=self.config.demand_index_name,
            body=get_demand_windows_index_body(),
        )

    def ensure_zones_index(self) -> bool:
        """Ensure the taxi-zones geo_shape index exists."""
        return self.ensure_index(
            index_name=self.config.zones_index_name,
            body=get_taxi_zones_index_body(),
        )

    @staticmethod
    def build_demand_bulk_actions(
        documents: list[dict[str, Any]],
        index_name: str,
    ) -> list[dict[str, Any]]:
        """Convert window aggregate documents into idempotent Elasticsearch bulk actions."""
        actions: list[dict[str, Any]] = []
        for doc in documents:
            doc_id = doc.get("document_id") or f"{doc['window_start']}_{doc['PULocationID']}"
            source = dict(doc)
            source["document_id"] = doc_id
            # Omit null zone_centroid so ES geo_point field stays valid for non-geometric zones (264/265)
            if source.get("zone_centroid") is None:
                source.pop("zone_centroid", None)
            actions.append(
                {
                    "_op_type": "index",
                    "_index": index_name,
                    "_id": doc_id,
                    "_source": source,
                }
            )
        return actions

    def _execute_bulk_with_retries(
        self,
        actions: list[dict[str, Any]],
        refresh: bool = False,
    ) -> tuple[int, list[Any]]:
        """Execute bulk indexing with exponential backoff on transient transport errors."""
        last_exc: Exception | None = None
        for attempt in range(self.config.max_retries + 1):
            try:
                success_count, errors = self._bulk_fn(
                    self.client,
                    actions,
                    chunk_size=self.config.bulk_chunk_size,
                    refresh="wait_for" if refresh else False,
                    raise_on_error=False,
                    raise_on_exception=False,
                )
                return int(success_count), list(errors)
            except (ESConnectionError, TransportError, ConnectionError, TimeoutError) as exc:
                last_exc = exc
                if attempt >= self.config.max_retries:
                    break
                self.stats.retries_used += 1
                delay = self.config.retry_backoff_seconds * (2 ** attempt)
                logger.warning(
                    "Elasticsearch bulk error (attempt %d/%d); retrying in %.1fs: %s",
                    attempt + 1,
                    self.config.max_retries + 1,
                    delay,
                    exc,
                )
                self._sleep_fn(delay)

        raise RuntimeError(
            f"Elasticsearch bulk indexing failed after {self.config.max_retries + 1} attempts: {last_exc}"
        ) from last_exc

    def index_windows(
        self,
        documents: list[dict[str, Any]],
        refresh: bool = False,
    ) -> int:
        """Index completed 5-minute window documents idempotently using deterministic IDs."""
        if not documents:
            return 0

        self.ensure_demand_index()
        actions = self.build_demand_bulk_actions(
            documents=documents,
            index_name=self.config.demand_index_name,
        )
        success_count, errors = self._execute_bulk_with_retries(actions, refresh=refresh)

        self.stats.batches_indexed += 1
        self.stats.documents_indexed += success_count
        self.stats.late_updates_indexed += sum(
            1 for doc in documents if doc.get("is_late_update")
        )

        if errors:
            self.stats.failed_documents += len(errors)
            for err in errors[:10]:
                self.stats.errors.append(str(err))
            raise RuntimeError(
                f"Elasticsearch bulk indexing reported {len(errors)} item error(s): {errors[:3]}"
            )

        return success_count

    def index_zone_boundaries(
        self,
        geojson_path: Path = ZONE_BOUNDARIES_GEOJSON_PATH,
        refresh: bool = True,
    ) -> int:
        """Index NYC taxi zone boundaries (geo_shape + centroid) into taxi-zones index."""
        if not geojson_path.is_file():
            raise FileNotFoundError(f"Zone boundaries GeoJSON not found: {geojson_path}")

        self.ensure_zones_index()
        data = json.loads(geojson_path.read_text(encoding="utf-8"))
        actions: list[dict[str, Any]] = []
        for idx, feature in enumerate(data.get("features", [])):
            props = feature.get("properties") or {}
            geom = feature.get("geometry")
            if geom is None or props.get("LocationID") is None:
                continue
            loc_id = int(props["LocationID"])
            pt = shape(geom).centroid
            doc_id = f"zone_{loc_id}_{props.get('OBJECTID', idx)}"
            actions.append(
                {
                    "_op_type": "index",
                    "_index": self.config.zones_index_name,
                    "_id": doc_id,
                    "_source": {
                        "LocationID": loc_id,
                        "Zone": props.get("Zone", "Unknown"),
                        "Borough": props.get("Borough", "Unknown"),
                        "service_zone": props.get("service_zone", "N/A"),
                        "geometry": geom,
                        "zone_centroid": {
                            "lat": round(float(pt.y), 6),
                            "lon": round(float(pt.x), 6),
                        },
                    },
                }
            )

        if not actions:
            return 0
        success_count, errors = self._execute_bulk_with_retries(actions, refresh=refresh)
        if errors:
            raise RuntimeError(f"Failed indexing taxi-zones geometries: {errors[:3]}")
        logger.info(
            "Indexed %d zone boundary documents into '%s'.",
            success_count,
            self.config.zones_index_name,
        )
        return success_count
