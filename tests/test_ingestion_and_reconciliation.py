"""
Module E tests covering:
  1. Successful data ingestion (single/multi-batch, partial-batch invalid handling, dashboard summary)
  2. Duplicate prevention (cross-batch replay, in-batch duplicates, canonical timestamp equivalence)
  3. Conflict detection (cross-batch, in-batch, original record immutability, conflict audit API, client status)
  4. Out-of-order data handling (across batches and within a batch, non-regressing latest device state)
"""

from pathlib import Path

import httpx

from backend.db import db_connection
from simulator.device import SimulatedDevice
from simulator.local_store import SyncStatus
from tests.conftest import FaultyAppTransport


# ---------------------------------------------------------------------------
# 1. Successful Data Ingestion
# ---------------------------------------------------------------------------


def test_successful_data_ingestion_and_dashboard_summary(client, db_path, make_record):
    """Valid telemetry batches are persisted and accurately reflected in dashboard metrics."""
    batch = [
        make_record(device_id="D001", seq_num=1, temperature=22.1, battery_pct=95.0, status="OK"),
        make_record(device_id="D001", seq_num=2, temperature=23.4, battery_pct=94.5, status="OK"),
        make_record(device_id="D001", seq_num=3, temperature=36.2, battery_pct=94.0, status="WARN"),
    ]

    resp = client.post(
        "/api/v1/sync",
        json={"device_id": "D001", "pending_count": 0, "records": batch},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["device_id"] == "D001"
    assert [r["outcome"] for r in body["results"]] == ["ACCEPTED", "ACCEPTED", "ACCEPTED"]

    # Verify rows exist in central SQLite
    with db_connection(db_path) as conn:
        rows = conn.execute(
            "SELECT seq_num, temperature, battery_pct, status FROM telemetry_records WHERE device_id = ? ORDER BY seq_num",
            ("D001",),
        ).fetchall()
    assert len(rows) == 3
    assert [r["seq_num"] for r in rows] == [1, 2, 3]
    assert rows[-1]["temperature"] == 36.2
    assert rows[-1]["status"] == "WARN"

    # Verify dashboard summary matches latest state & counters
    summary = client.get("/api/v1/dashboard/summary").json()
    assert summary["totals"] == {
        "devices": 1,
        "accepted": 3,
        "duplicates": 0,
        "conflicts": 0,
        "invalid": 0,
        "pending": 0,
    }
    device = summary["devices"][0]
    assert device["device_id"] == "D001"
    assert device["latest_seq_num"] == 3
    assert device["temperature"] == 36.2
    assert device["battery_pct"] == 94.0
    assert device["status"] == "WARN"


def test_partial_batch_resilience_isolates_invalid_records(client, db_path, make_record):
    """Malformed or mismatched records are marked INVALID without rejecting valid siblings."""
    valid_1 = make_record(device_id="D001", seq_num=1, temperature=25.0)
    bad_temp = make_record(device_id="D001", seq_num=2, temperature=999.0)  # exceeds <= 200
    wrong_device = make_record(device_id="D999", seq_num=3, temperature=25.0)  # device mismatch
    valid_2 = make_record(device_id="D001", seq_num=4, temperature=26.5)

    resp = client.post(
        "/api/v1/sync",
        json={
            "device_id": "D001",
            "pending_count": 0,
            "records": [valid_1, bad_temp, wrong_device, valid_2],
        },
    )
    assert resp.status_code == 200
    results = resp.json()["results"]
    assert [r["outcome"] for r in results] == ["ACCEPTED", "INVALID", "INVALID", "ACCEPTED"]

    with db_connection(db_path) as conn:
        seqs = [
            r["seq_num"]
            for r in conn.execute(
                "SELECT seq_num FROM telemetry_records WHERE device_id = ? ORDER BY seq_num",
                ("D001",),
            ).fetchall()
        ]
    assert seqs == [1, 4]

    summary = client.get("/api/v1/dashboard/summary").json()
    assert summary["totals"]["accepted"] == 2
    assert summary["totals"]["invalid"] == 2


# ---------------------------------------------------------------------------
# 2. Duplicate Prevention
# ---------------------------------------------------------------------------


def test_duplicate_prevention_across_batches(client, db_path, make_record):
    """Re-submitting an identical batch returns DUPLICATE and never inserts duplicate DB rows."""
    batch = [
        make_record(device_id="D001", seq_num=1, temperature=24.0, battery_pct=90.0),
        make_record(device_id="D001", seq_num=2, temperature=24.5, battery_pct=89.5),
    ]

    first = client.post("/api/v1/sync", json={"device_id": "D001", "records": batch}).json()
    assert [r["outcome"] for r in first["results"]] == ["ACCEPTED", "ACCEPTED"]

    second = client.post("/api/v1/sync", json={"device_id": "D001", "records": batch}).json()
    assert [r["outcome"] for r in second["results"]] == ["DUPLICATE", "DUPLICATE"]

    with db_connection(db_path) as conn:
        row_count = conn.execute("SELECT COUNT(*) FROM telemetry_records").fetchone()[0]
    assert row_count == 2

    summary = client.get("/api/v1/dashboard/summary").json()
    assert summary["totals"]["accepted"] == 2
    assert summary["totals"]["duplicates"] == 2
    assert summary["totals"]["conflicts"] == 0


def test_duplicate_prevention_within_single_batch_and_canonical_timestamps(client, db_path, make_record):
    """
    Identical records repeated within the same batch or with equivalent timezone offsets
    resolve to the same canonical payload_hash -> DUPLICATE (not CONFLICT).
    """
    rec_utc = make_record(
        device_id="D002",
        seq_num=1,
        temperature=21.25,
        battery_pct=80.0,
        status="OK",
        timestamp="2026-01-01T12:00:00Z",
    )
    rec_offset = make_record(
        device_id="D002",
        seq_num=1,
        temperature=21.25,
        battery_pct=80.0,
        status="OK",
        timestamp="2026-01-01T17:30:00+05:30",  # Same UTC instant as 12:00:00Z
    )

    resp = client.post(
        "/api/v1/sync",
        json={"device_id": "D002", "records": [rec_utc, rec_offset]},
    )
    assert resp.status_code == 200
    assert [r["outcome"] for r in resp.json()["results"]] == ["ACCEPTED", "DUPLICATE"]

    with db_connection(db_path) as conn:
        row_count = conn.execute(
            "SELECT COUNT(*) FROM telemetry_records WHERE device_id = 'D002'"
        ).fetchone()[0]
    assert row_count == 1


# ---------------------------------------------------------------------------
# 3. Conflict Detection
# ---------------------------------------------------------------------------


def test_conflict_detection_preserves_original_and_logs_audit(client, db_path, make_record):
    """
    Same (device_id, seq_num) with altered payload triggers CONFLICT:
      - Original accepted record in telemetry_records stays immutable.
      - Conflicting payload and both hashes are stored in telemetry_conflicts.
      - /api/v1/conflicts returns the conflict (both globally and filtered by device_id).
    """
    original = make_record(device_id="D001", seq_num=1, temperature=22.0, battery_pct=91.0, status="OK")
    tampered = make_record(device_id="D001", seq_num=1, temperature=49.9, battery_pct=91.0, status="ERROR")

    r1 = client.post("/api/v1/sync", json={"device_id": "D001", "records": [original]}).json()
    assert r1["results"] == [{"seq_num": 1, "outcome": "ACCEPTED"}]

    r2 = client.post("/api/v1/sync", json={"device_id": "D001", "records": [tampered]}).json()
    assert r2["results"] == [{"seq_num": 1, "outcome": "CONFLICT"}]

    # Original record must remain completely unchanged
    with db_connection(db_path) as conn:
        stored = conn.execute(
            "SELECT temperature, status FROM telemetry_records WHERE device_id = 'D001' AND seq_num = 1"
        ).fetchone()
    assert stored["temperature"] == 22.0
    assert stored["status"] == "OK"

    # Conflict must be audited and queryable via API
    conflicts_resp = client.get("/api/v1/conflicts", params={"device_id": "D001"}).json()
    assert conflicts_resp["count"] == 1
    entry = conflicts_resp["conflicts"][0]
    assert entry["device_id"] == "D001"
    assert entry["seq_num"] == 1
    assert entry["existing_hash"] != entry["incoming_hash"]
    assert entry["incoming_payload"]["temperature"] == 49.9

    # Filtering by another device returns 0 conflicts
    other_resp = client.get("/api/v1/conflicts", params={"device_id": "D999"}).json()
    assert other_resp["count"] == 0

    # Dashboard conflict counter incremented, latest temperature NOT overwritten by conflict
    summary = client.get("/api/v1/dashboard/summary").json()
    assert summary["totals"]["accepted"] == 1
    assert summary["totals"]["conflicts"] == 1
    assert summary["devices"][0]["temperature"] == 22.0


def test_conflict_detection_within_same_batch_and_client_marking(app, db_path, tmp_path: Path, make_record):
    """
    1. Conflicting records inside the same batch accept the first and log the second as CONFLICT.
    2. When a SimulatedDevice receives CONFLICT from the server, it marks the local row CONFLICT
       so it stops retrying indefinitely.
    """
    transport = FaultyAppTransport(app, mode="online")
    device = SimulatedDevice(device_id="D003", db_dir=tmp_path / "local")
    device._client.close()
    device._client = httpx.Client(transport=transport, base_url="http://testserver")
    device.server_url = "http://testserver"

    try:
        # First, ingest an in-batch conflict directly via the API
        first_v = make_record(device_id="D003", seq_num=1, temperature=20.0)
        second_v = make_record(device_id="D003", seq_num=1, temperature=35.0)
        resp = transport._test_client.post(
            "/api/v1/sync",
            json={"device_id": "D003", "records": [first_v, second_v]},
        ).json()
        assert [r["outcome"] for r in resp["results"]] == ["ACCEPTED", "CONFLICT"]

        # Now insert a different payload for seq_num=1 into the device's LocalStore and sync
        conflicting_local = make_record(device_id="D003", seq_num=1, temperature=42.0)
        device.store.insert_record(conflicting_local)
        assert device.store.count_pending() == 1

        assert device.sync_once() is True
        assert device.store.count_pending() == 0

        row = device.store._conn.execute(
            "SELECT sync_status FROM local_records WHERE seq_num = 1"
        ).fetchone()
        assert row["sync_status"] == SyncStatus.CONFLICT.value
    finally:
        device.stop()
        transport.close()


# ---------------------------------------------------------------------------
# 4. Out-of-Order Data Handling
# ---------------------------------------------------------------------------


def test_out_of_order_across_batches_does_not_regress_latest_state(client, db_path, make_record):
    """
    Records arriving out of order across batches are all accepted into telemetry_records,
    while devices.latest_seq_num and latest sensor readings strictly track the highest seq_num.
    """
    r10 = make_record(device_id="D001", seq_num=10, temperature=30.0, battery_pct=70.0, status="OK")
    r3 = make_record(device_id="D001", seq_num=3, temperature=18.0, battery_pct=95.0, status="OK")
    r7 = make_record(device_id="D001", seq_num=7, temperature=24.0, battery_pct=82.0, status="OK")
    r12 = make_record(device_id="D001", seq_num=12, temperature=38.5, battery_pct=65.0, status="WARN")
    r5 = make_record(device_id="D001", seq_num=5, temperature=20.0, battery_pct=90.0, status="OK")

    # 1. Newer record arrives first (seq=10)
    resp1 = client.post("/api/v1/sync", json={"device_id": "D001", "records": [r10]}).json()
    assert resp1["results"] == [{"seq_num": 10, "outcome": "ACCEPTED"}]

    # 2. Older records arrive late (seq=3, seq=7)
    resp2 = client.post("/api/v1/sync", json={"device_id": "D001", "records": [r3, r7]}).json()
    assert [r["outcome"] for r in resp2["results"]] == ["ACCEPTED", "ACCEPTED"]

    summary_mid = client.get("/api/v1/dashboard/summary").json()["devices"][0]
    assert summary_mid["latest_seq_num"] == 10
    assert summary_mid["temperature"] == 30.0
    assert summary_mid["battery_pct"] == 70.0

    # 3. Mixed batch with a newer record (seq=12) followed by an older record (seq=5)
    resp3 = client.post("/api/v1/sync", json={"device_id": "D001", "records": [r12, r5]}).json()
    assert [r["outcome"] for r in resp3["results"]] == ["ACCEPTED", "ACCEPTED"]

    summary_final = client.get("/api/v1/dashboard/summary").json()["devices"][0]
    assert summary_final["latest_seq_num"] == 12
    assert summary_final["temperature"] == 38.5
    assert summary_final["battery_pct"] == 65.0
    assert summary_final["status"] == "WARN"
    assert summary_final["accepted_count"] == 5

    # All 5 records must be stored intact
    with db_connection(db_path) as conn:
        seqs = [
            r["seq_num"]
            for r in conn.execute(
                "SELECT seq_num FROM telemetry_records WHERE device_id = 'D001' ORDER BY seq_num"
            ).fetchall()
        ]
    assert seqs == [3, 5, 7, 10, 12]


def test_out_of_order_within_single_batch(client, make_record):
    """A single unsorted batch picks the highest seq_num for the device's latest state."""
    records = [
        make_record(device_id="D004", seq_num=4, temperature=24.0, battery_pct=84.0),
        make_record(device_id="D004", seq_num=9, temperature=29.0, battery_pct=79.0),
        make_record(device_id="D004", seq_num=1, temperature=21.0, battery_pct=91.0),
        make_record(device_id="D004", seq_num=6, temperature=26.0, battery_pct=82.0),
    ]
    resp = client.post("/api/v1/sync", json={"device_id": "D004", "records": records})
    assert resp.status_code == 200
    assert all(r["outcome"] == "ACCEPTED" for r in resp.json()["results"])

    dev = client.get("/api/v1/dashboard/summary").json()["devices"][0]
    assert dev["latest_seq_num"] == 9
    assert dev["temperature"] == 29.0
    assert dev["battery_pct"] == 79.0
    assert dev["accepted_count"] == 4
