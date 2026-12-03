"""Read-only ClickHouse HTTP client with properly parameterized filtering."""
from __future__ import annotations
import os
from typing import Any
import httpx

class AnalyticsUnavailable(RuntimeError):
    pass

class ClickHouseClient:
    def __init__(self, url: str | None = None, timeout: float = 5.0):
        self.url = (url or os.getenv("CLICKHOUSE_URL", "http://localhost:8123")).rstrip("/")
        self.timeout = timeout
        self.user = os.getenv("CLICKHOUSE_USER", "default")
        self.password = os.getenv("CLICKHOUSE_PASSWORD", "")

    def query(self, sql: str, *, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        request_params = {"default_format": "JSON", "database": "market"}
        request_params.update({f"param_{k}": str(v) for k, v in (params or {}).items()})
        try:
            with httpx.Client(timeout=self.timeout) as client:
                response = client.post(self.url + "/", params=request_params,
                                       auth=(self.user, self.password), content=sql)
                response.raise_for_status()
                data = response.json()
        except (httpx.HTTPError, ValueError, KeyError) as exc:
            raise AnalyticsUnavailable(str(exc)) from exc
        if not isinstance(data, dict) or not isinstance(data.get("data"), list):
            raise AnalyticsUnavailable("unexpected ClickHouse JSON response")
        return data["data"]

    def ping(self) -> bool:
        try:
            with httpx.Client(timeout=self.timeout) as client:
                response = client.get(self.url + "/ping")
                response.raise_for_status()
                return response.text.strip() == "Ok."
        except httpx.HTTPError:
            return False
