"""
Module E tests covering:
  5. Concurrent submissions (multi-device parallel writes & same-record race conditions)
  6. Recovery following server unavailability (ConnectError, HTTP 503, device restart, backlog drain)
  7. Recovery when the server saves a record but the client fails to receive its ACK (lost ACK)
"""

import asyncio
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import httpx
from fastapi.testclient import TestClient

from backend.db import db_connection
from backend.reconciler import reconcile_batch
from simulator.device import SimulatedDevice
from simulator.local_store import SyncStatus
from tests.conftest import FaultyAppTransport


def _attach_transport(device: SimulatedDevice, transport: FaultyAppTransport) -> None:
    """Replaces a SimulatedDevice's httpx.Client with one backed by FaultyAppTransport."""
    device._client.close()
    device._client = httpx.Client(transport=transport, base_url="http://testserver")
    device.server_url = "http://testserver"


# ---------------------------------------------------------------------------
# 5. Concurrent Submissions
# ---------------------------------------------------------------------------


def test_concurrent_multi_device_submissions(app, db_path, make_record):
    """
    Multiple devices posting batches concurrently through FastAPI's ASGI sync endpoint
    (dispatched simultaneously across FastAPI's AnyIO worker thread pool) succeed with
    zero SQLite lock errors and exact per-device and global totals.
    """
    num_devices = 10
    records_per_device = 25

    async def _run_concurrent_http() -> list[list[str]]:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as ac:
            async def submit_device(idx: int) -> list[str]:
                device_id = f"D{idx:03d}"
                batch = [
                    make_record(
                        device_id=device_id,
                        seq_num=seq,
                        temperature=20.0 + (seq % 10),
                        battery_pct=100.0 - seq * 0.5,
                    )
                    for seq in range(1, records_per_device + 1)
                ]
                resp = await ac.post(
                    "/api/v1/sync",
                    json={"device_id": device_id, "pending_count": 0, "records": batch},
                )
                assert resp.status_code == 200
                return [r["outcome"] for r in resp.json()["results"]]

            return await asyncio.gather(*(submit_device(i) for i in range(1, num_devices + 1)))

    all_outcomes = asyncio.run(_run_concurrent_http())

    for outcomes in all_outcomes:
        assert len(outcomes) == records_per_device
        assert all(o == "ACCEPTED" for o in outcomes)

    expected_total = num_devices * records_per_device
    with db_connection(db_path) as conn:
        db_count = conn.execute("SELECT COUNT(*) FROM telemetry_records").fetchone()[0]
    assert db_count == expected_total

    with TestClient(app) as client:
        summary = client.get("/api/v1/dashboard/summary").json()
    assert summary["totals"]["devices"] == num_devices
    assert summary["totals"]["accepted"] == expected_total
    assert summary["totals"]["duplicates"] == 0
    assert summary["totals"]["conflicts"] == 0


def test_concurrent_same_device_same_seq_race_condition(app, db_path, make_record):
    """
    When 12 OS threads race to submit the exact same (device_id, seq_num) concurrently:
      - 8 threads send the identical canonical payload
      - 4 threads send a conflicting payload
      Regardless of scheduling order, strictly 1 submission is ACCEPTED, the rest are
      cleanly classified as DUPLICATE or CONFLICT, and SQLite holds strictly 1 row
      with zero IntegrityError or OperationalError.
    """
    payload_a = make_record(device_id="RACE01", seq_num=1, temperature=25.0, battery_pct=85.0)
    payload_b = make_record(device_id="RACE01", seq_num=1, temperature=44.4, battery_pct=85.0)
    submissions = [payload_a] * 8 + [payload_b] * 4

    def reconcile_one(rec) -> str:
        results = reconcile_batch(
            device_id="RACE01",
            raw_records=[rec],
            reported_pending_count=0,
            db_path=db_path,
        )
        return results[0]["outcome"]

    with ThreadPoolExecutor(max_workers=12) as pool:
        outcomes = list(pool.map(reconcile_one, submissions))

    assert outcomes.count("ACCEPTED") == 1
    assert outcomes.count("DUPLICATE") + outcomes.count("CONFLICT") == 11
    assert outcomes.count("INVALID") == 0

    with db_connection(db_path) as conn:
        rec_count = conn.execute(
            "SELECT COUNT(*) FROM telemetry_records WHERE device_id = 'RACE01' AND seq_num = 1"
        ).fetchone()[0]
        conflict_count = conn.execute(
            "SELECT COUNT(*) FROM telemetry_conflicts WHERE device_id = 'RACE01' AND seq_num = 1"
        ).fetchone()[0]

    assert rec_count == 1
    assert conflict_count == outcomes.count("CONFLICT")


# ---------------------------------------------------------------------------
# 6. Recovery Following Server Unavailability
# ---------------------------------------------------------------------------


def test_recovery_following_server_unavailability_and_device_restart(app, db_path, tmp_path: Path):
    """
    End-to-end outage recovery:
      1. Server is unreachable (ConnectError) and later returns HTTP 503.
      2. Device generates records offline; sync fails safely and keeps all rows PENDING.
      3. Device restarts (simulating power loss); LocalStore preserves pending rows and seq_num.
      4. Device generates more records offline, then server recovers.
      5. Device drains the entire backlog cleanly with zero data loss and exact ordering.
    """
    local_dir = tmp_path / "device_dbs"
    transport = FaultyAppTransport(app, mode="offline")

    # Phase 1: Outage (ConnectError)
    device = SimulatedDevice(device_id="OFFLINE01", db_dir=local_dir, batch_size=4)
    _attach_transport(device, transport)
    try:
        for _ in range(5):
            device.generate_record()
        assert device.store.count_pending() == 5

        assert device.sync_once() is False
        assert device.store.count_pending() == 5

        # Phase 2: Server responds with HTTP 503 Service Unavailable
        transport.mode = "http_503"
        assert device.sync_once() is False
        assert device.store.count_pending() == 5
    finally:
        device.stop()

    # Central DB must still have 0 records
    with db_connection(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM telemetry_records").fetchone()[0] == 0

    # Phase 3: Device restarts while server is still offline, generates 3 more records
    transport_after_restart = FaultyAppTransport(app, mode="http_503")
    restarted_device = SimulatedDevice(device_id="OFFLINE01", db_dir=local_dir, batch_size=4)
    _attach_transport(restarted_device, transport_after_restart)
    try:
        assert restarted_device.store.count_pending() == 5
        for _ in range(3):
            restarted_device.generate_record()
        assert restarted_device.store.count_pending() == 8

        # Phase 4: Server recovers -> drain backlog in batches of 4
        transport_after_restart.mode = "online"
        assert restarted_device.sync_once() is True
        assert restarted_device.store.count_pending() == 4

        assert restarted_device.sync_once() is True
        assert restarted_device.store.count_pending() == 0

        # Next sync with empty queue is a clean no-op
        assert restarted_device.sync_once() is True
    finally:
        restarted_device.stop()
        transport_after_restart.close()

    # Verify all 8 contiguous records (seq 1..8) reached central DB
    with db_connection(db_path) as conn:
        seqs = [
            r["seq_num"]
            for r in conn.execute(
                "SELECT seq_num FROM telemetry_records WHERE device_id = 'OFFLINE01' ORDER BY seq_num"
            ).fetchall()
        ]
    assert seqs == list(range(1, 9))

    with TestClient(app) as client:
        summary = client.get("/api/v1/dashboard/summary").json()
    assert summary["totals"]["accepted"] == 8
    assert summary["totals"]["duplicates"] == 0
    assert summary["totals"]["pending"] == 0


# ---------------------------------------------------------------------------
# 7. Recovery When Server Saves a Record But Client Fails to Receive ACK
# ---------------------------------------------------------------------------


def test_recovery_when_server_commits_but_client_loses_ack(app, db_path, tmp_path: Path):
    """
    Lost-ACK scenario:
      1. Device sends batch [seq 1..5] while transport is in 'drop_ack' mode.
      2. Server commits all 5 records to central DB, then network times out before ACK arrives.
      3. Client keeps all 5 records PENDING (never marks SYNCED without explicit ACK).
      4. Device also generates 2 brand-new records [seq 6..7] before connectivity stabilizes.
      5. On retry (transport 'online'), server returns DUPLICATE for [1..5] and ACCEPTED for [6..7].
      6. Client marks all 7 SYNCED (pending=0), central DB has strictly 7 rows (no duplicates).
    """
    local_dir = tmp_path / "ack_dbs"
    transport = FaultyAppTransport(app, mode="drop_ack")

    device = SimulatedDevice(device_id="ACK01", db_dir=local_dir, batch_size=10)
    _attach_transport(device, transport)

    try:
        for _ in range(5):
            device.generate_record()
        assert device.store.count_pending() == 5

        # Attempt 1: Server commits [1..5], but client times out before receiving ACK
        ok = device.sync_once()
        assert ok is False
        assert transport.server_commits_dropped == 1

        # Proof of split state: server already saved all 5, client still has all 5 PENDING
        assert device.store.count_pending() == 5
        with db_connection(db_path) as conn:
            saved_after_drop = conn.execute(
                "SELECT COUNT(*) FROM telemetry_records WHERE device_id = 'ACK01'"
            ).fetchone()[0]
        assert saved_after_drop == 5

        # Device generates 2 more readings before retry succeeds
        device.generate_record()
        device.generate_record()
        assert device.store.count_pending() == 7

        # Attempt 2: Network recovers -> client resends [1..7]
        transport.mode = "online"
        ok_retry = device.sync_once()
        assert ok_retry is True

        # Local queue is completely drained (both DUPLICATE and ACCEPTED map to SYNCED)
        assert device.store.count_pending() == 0
        local_statuses = [
            r["sync_status"]
            for r in device.store._conn.execute(
                "SELECT sync_status FROM local_records ORDER BY seq_num"
            ).fetchall()
        ]
        assert local_statuses == [SyncStatus.SYNCED.value] * 7
    finally:
        device.stop()
        transport.close()

    # Central DB has strictly 7 unique records (seq 1..7), 5 recorded duplicates, 0 conflicts
    with db_connection(db_path) as conn:
        seqs = [
            r["seq_num"]
            for r in conn.execute(
                "SELECT seq_num FROM telemetry_records WHERE device_id = 'ACK01' ORDER BY seq_num"
            ).fetchall()
        ]
    assert seqs == [1, 2, 3, 4, 5, 6, 7]

    with TestClient(app) as client:
        summary = client.get("/api/v1/dashboard/summary").json()
    assert summary["totals"]["accepted"] == 7
    assert summary["totals"]["duplicates"] == 5
    assert summary["totals"]["conflicts"] == 0
    assert summary["totals"]["pending"] == 0
