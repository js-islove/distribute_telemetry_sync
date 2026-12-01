from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

import httpx
import pytest
from fastapi.testclient import TestClient

from backend.db import init_db
from backend.main import create_app


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    """Isolated SQLite database per test."""
    path = tmp_path / "central_test.db"
    init_db(path)
    return path


@pytest.fixture
def app(db_path: Path):
    """FastAPI application bound to the test's isolated SQLite database."""
    return create_app(db_path=db_path)


@pytest.fixture
def client(app) -> TestClient:
    """Synchronous FastAPI TestClient using the isolated app."""
    with TestClient(app) as test_client:
        yield test_client


@pytest.fixture
def make_record() -> Callable[..., dict[str, Any]]:
    """Factory for deterministic valid telemetry records."""
    base_time = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)

    def _factory(
        device_id: str = "D001",
        seq_num: int = 1,
        temperature: float = 24.5,
        battery_pct: float = 88.0,
        status: str = "OK",
        timestamp: str | None = None,
    ) -> dict[str, Any]:
        ts = timestamp or (base_time + timedelta(seconds=seq_num)).isoformat()
        return {
            "device_id": device_id,
            "seq_num": seq_num,
            "timestamp": ts,
            "temperature": temperature,
            "battery_pct": battery_pct,
            "status": status,
        }

    return _factory


class FaultyAppTransport(httpx.BaseTransport):
    """
    Synchronous httpx transport that routes requests directly to an in-process
    FastAPI app while allowing deterministic fault injection:
      - mode='online': normal forwarding to FastAPI
      - mode='offline': raises httpx.ConnectError before reaching the server
      - mode='http_503': returns HTTP 503 Service Unavailable without reaching the server
      - mode='drop_ack': forwards the request to the real FastAPI server so the DB
        commits, then raises httpx.ReadTimeout before returning the response to the client
    """

    def __init__(self, app, mode: str = "online") -> None:
        self._test_client = TestClient(app)
        self.mode = mode
        self.requests_seen = 0
        self.server_commits_dropped = 0

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        self.requests_seen += 1

        if self.mode == "offline":
            raise httpx.ConnectError("Simulated server unavailability", request=request)

        if self.mode == "http_503":
            return httpx.Response(
                status_code=503,
                json={"detail": "Service temporarily unavailable"},
                request=request,
            )

        # Forward to the real FastAPI app (executes endpoint & commits to SQLite)
        resp = self._test_client.request(
            method=request.method,
            url=request.url.raw_path.decode("ascii"),
            headers=dict(request.headers),
            content=request.content,
        )

        if self.mode == "drop_ack":
            self.server_commits_dropped += 1
            raise httpx.ReadTimeout(
                "Simulated network drop after server commit (lost ACK)",
                request=request,
            )

        return httpx.Response(
            status_code=resp.status_code,
            headers=resp.headers,
            content=resp.content,
            request=request,
        )

    def close(self) -> None:
        self._test_client.close()
