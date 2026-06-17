"""
ArchivistSession — thin HTTP client wrapping the Archivist graph API.

Passed through Cartography's sync pipeline in place of a neo4j.Session.
Intel modules never call methods on this directly; they pass it to load(),
which dispatches to archivist_load() when the backend is 'archivist'.
"""

from __future__ import annotations

import logging
import time
from typing import Callable

import requests

logger = logging.getLogger(__name__)


class ArchivistSession:
    """HTTP client for the Archivist /api/v1/graph/* endpoints."""

    def __init__(
        self,
        archivist_url: str,
        source_prefix: str = "cartography",
        token_provider: Callable[[], str] | None = None,
        timeout: int = 60,
    ):
        self.archivist_url = archivist_url.rstrip("/")
        self.source_prefix = source_prefix
        self._token_provider = token_provider
        self.timeout = timeout
        self._http = requests.Session()

    def _headers(self) -> dict[str, str]:
        headers = {"Content-Type": "application/json"}
        if self._token_provider:
            token = self._token_provider()
            headers["Authorization"] = f"Bearer {token}"
        return headers

    def upsert(
        self,
        source: str,
        nodes: list[dict],
        edges: list[dict],
        reconcile: dict | None = None,
        batch_id: str | None = None,
    ) -> dict:
        """POST to /api/v1/graph/upsert. Returns the response body dict."""
        url = f"{self.archivist_url}/api/v1/graph/upsert"
        payload = {
            "source": source,
            "batch_id": batch_id or f"{int(time.time())}",
            "nodes": nodes,
            "edges": edges,
            "reconcile": reconcile or {},
        }
        resp = self._http.post(url, json=payload, headers=self._headers(), timeout=self.timeout)
        resp.raise_for_status()
        result = resp.json()
        if result.get("errors"):
            logger.warning("Archivist upsert partial errors: %s", result["errors"])
        logger.info(
            "Archivist upsert: %d nodes, %d edges, source=%s — %s",
            len(nodes), len(edges), source, result.get("digest", ""),
        )
        return result

    def query(self, pattern: str, **kwargs) -> dict:
        """POST to /api/v1/graph/query."""
        url = f"{self.archivist_url}/api/v1/graph/query"
        payload = {"pattern": pattern, **kwargs}
        resp = self._http.post(url, json=payload, headers=self._headers(), timeout=self.timeout)
        resp.raise_for_status()
        return resp.json()

    def health(self) -> dict:
        """GET /api/v1/graph/health."""
        url = f"{self.archivist_url}/api/v1/graph/health"
        resp = self._http.get(url, headers=self._headers(), timeout=self.timeout)
        resp.raise_for_status()
        return resp.json()

    # Duck-typing stubs so Cartography code that passes neo4j_session around doesn't crash.
    def execute_write(self, *args, **kwargs):
        raise NotImplementedError(
            "Direct neo4j writes not supported in archivist backend. "
            "Use cartography.client.archivist.tx.archivist_load() instead."
        )

    def execute_read(self, *args, **kwargs):
        raise NotImplementedError(
            "Direct neo4j reads not supported in archivist backend."
        )
