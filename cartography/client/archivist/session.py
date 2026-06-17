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

DEFAULT_TOKEN_AUDIENCE = "archivist"


# GCP ID tokens are valid for 1 hour; refresh comfortably inside that window.
_TOKEN_REFRESH_SECONDS = 50 * 60


def make_gcp_id_token_provider(
    audience: str = DEFAULT_TOKEN_AUDIENCE,
    refresh_seconds: int = _TOKEN_REFRESH_SECONDS,
) -> Callable[[], str]:
    """Build a token provider that mints a GCP ID token for ``audience``.

    The returned callable is invoked on every request (via
    ``ArchivistSession._headers``), so it caches the token and only re-mints
    once ``refresh_seconds`` have elapsed — a full sync makes thousands of
    requests and we don't want a metadata fetch / gcloud subprocess per batch.

    Resolution order, so the same code path works in-cluster and on a laptop:

    1. Workload identity / GCE metadata server via
       ``google.oauth2.id_token.fetch_id_token`` — produces a token with the
       requested custom audience. This is the path used by the CronJob on GKE.
    2. ``gcloud auth print-identity-token`` subprocess — for local runs where
       (1) isn't available. User credentials can't set a custom audience, so
       this yields a default-audience token; the dev Archivist accepts it.

    The returned callable returns an empty string if neither path works, so
    ArchivistSession can decide whether to send an Authorization header.
    Failures are not cached, so a transient error is retried on the next call.
    """
    cache: dict[str, float | str] = {"token": "", "fetched_at": 0.0}

    def _fetch() -> str:
        # 1. Workload identity / metadata server (custom audience).
        try:
            import google.auth.transport.requests
            import google.oauth2.id_token

            request = google.auth.transport.requests.Request()
            token = google.oauth2.id_token.fetch_id_token(request, audience)
            if token:
                return token
        except Exception as e:
            logger.debug(
                "Workload-identity ID token fetch failed (%s); "
                "falling back to gcloud.", e,
            )

        # 2. gcloud subprocess (laptop / local dev). gcloud is normally
        # sub-second; a short timeout fails fast on a hung process.
        try:
            import subprocess

            result = subprocess.run(
                ["gcloud", "auth", "print-identity-token"],
                capture_output=True,
                text=True,
                check=True,
                timeout=10,
            )
            return result.stdout.strip()
        except Exception as e:
            logger.warning(
                "Could not obtain a GCP ID token for audience '%s' via "
                "workload identity or gcloud: %s. Requests will be sent "
                "unauthenticated.", audience, e,
            )
            return ""

    def _provider() -> str:
        now = time.time()
        if cache["token"] and now - cache["fetched_at"] < refresh_seconds:
            return cache["token"]  # type: ignore[return-value]
        token = _fetch()
        if token:
            # Only cache successes; let failures retry on the next call.
            cache["token"] = token
            cache["fetched_at"] = now
        return token

    return _provider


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
            # A falsy token means the provider couldn't mint one (e.g. no
            # gcloud/WI available). Send no Authorization header rather than a
            # bogus "Bearer " — lets a no-auth local Archivist work and yields
            # a clean 401 against an authed endpoint.
            if token:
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
