import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pydantic import ValidationError

from backend.db import DEFAULT_DB_PATH, db_connection, db_write_lock
from backend.models import RecordOutcome, TelemetryRecord

# Keep SQLite IN (...) queries safely below SQLITE_MAX_VARIABLE_NUMBER
SQLITE_CHUNK_SIZE = 500


def _fetch_existing_hashes(
    conn, device_id: str, seq_nums: list[int]
) -> dict[int, str]:
    """Fetches stored payload_hash values for a device's sequence numbers in chunks."""
    existing: dict[int, str] = {}
    for i in range(0, len(seq_nums), SQLITE_CHUNK_SIZE):
        chunk = seq_nums[i : i + SQLITE_CHUNK_SIZE]
        placeholders = ",".join("?" for _ in chunk)
        rows = conn.execute(
            f"""
            SELECT seq_num, payload_hash
            FROM telemetry_records
            WHERE device_id = ? AND seq_num IN ({placeholders})
            """,
            [device_id, *chunk],
        ).fetchall()
        for row in rows:
            existing[row["seq_num"]] = row["payload_hash"]
    return existing


def reconcile_batch(
    device_id: str,
    raw_records: list[dict[str, Any]],
    reported_pending_count: int = 0,
    db_path: Path | str = DEFAULT_DB_PATH,
) -> list[dict[str, Any]]:
    """Validates and reconciles a batch of telemetry records atomically."""
    results: list[dict[str, Any]] = [{}] * len(raw_records)
    valid_items: list[tuple[int, TelemetryRecord, str]] = []
    counts = {"accepted": 0, "duplicate": 0, "conflict": 0, "invalid": 0}

    # 1. Per-record validation (invalid rows never reject valid rows)
    for idx, raw in enumerate(raw_records):
        try:
            rec = TelemetryRecord.model_validate(raw)
            if rec.device_id != device_id:
                raise ValueError(
                    f"Record device_id '{rec.device_id}' does not match batch device_id '{device_id}'"
                )
            valid_items.append((idx, rec, rec.payload_hash()))
        except (ValidationError, ValueError) as exc:
            counts["invalid"] += 1
            results[idx] = {
                "seq_num": raw.get("seq_num") if isinstance(raw, dict) else None,
                "outcome": RecordOutcome.INVALID.value,
                "reason": str(exc),
            }

    now_iso = datetime.now(timezone.utc).isoformat()

    # Single locked transaction guarantees race-free checks and writes in SQLite
    with db_write_lock, db_connection(db_path) as conn:
        # Ensure device exists before inserting child rows
        conn.execute(
            """
            INSERT OR IGNORE INTO devices (device_id, pending_count, last_sync_at)
            VALUES (?, ?, ?)
            """,
            (device_id, reported_pending_count, now_iso),
        )

        # 2. Fetch hashes already stored in central DB for these seq_nums
        unique_seqs = list({rec.seq_num for _, rec, _ in valid_items})
        known_hashes = _fetch_existing_hashes(conn, device_id, unique_seqs)

        to_insert: list[tuple] = []
        conflicts_to_log: list[tuple] = []
        highest_accepted: TelemetryRecord | None = None

        # 3. Classify each valid record (handles both DB collisions and in-batch repeats)
        for idx, rec, p_hash in valid_items:
            seq = rec.seq_num
            if seq not in known_hashes:
                # First time seeing this (device_id, seq_num) -> ACCEPT
                known_hashes[seq] = p_hash
                counts["accepted"] += 1
                results[idx] = {"seq_num": seq, "outcome": RecordOutcome.ACCEPTED.value}
                to_insert.append(
                    (
                        rec.device_id,
                        seq,
                        rec.normalized_timestamp(),
                        rec.temperature,
                        rec.battery_pct,
                        rec.status,
                        p_hash,
                        now_iso,
                    )
                )
                if highest_accepted is None or seq > highest_accepted.seq_num:
                    highest_accepted = rec
            elif known_hashes[seq] == p_hash:
                # Identical content -> DUPLICATE
                counts["duplicate"] += 1
                results[idx] = {"seq_num": seq, "outcome": RecordOutcome.DUPLICATE.value}
            else:
                # Different content for same (device_id, seq_num) -> CONFLICT
                counts["conflict"] += 1
                results[idx] = {"seq_num": seq, "outcome": RecordOutcome.CONFLICT.value}
                conflicts_to_log.append(
                    (
                        device_id,
                        seq,
                        json.dumps(rec.model_dump(mode="json")),
                        known_hashes[seq],
                        p_hash,
                        now_iso,
                    )
                )

        # 4. Bulk insert accepted records first, then conflicts (respects FK constraint)
        if to_insert:
            conn.executemany(
                """
                INSERT INTO telemetry_records
                    (device_id, seq_num, recorded_at, temperature, battery_pct, status, payload_hash, received_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                to_insert,
            )

        if conflicts_to_log:
            conn.executemany(
                """
                INSERT INTO telemetry_conflicts
                    (device_id, seq_num, incoming_payload, existing_hash, incoming_hash, detected_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                conflicts_to_log,
            )

        # 5. Update latest device state ONLY if incoming seq_num is higher
        if highest_accepted is not None:
            new_seq = highest_accepted.seq_num
            conn.execute(
                """
                UPDATE devices
                SET
                    latest_timestamp = CASE WHEN ? > latest_seq_num THEN ? ELSE latest_timestamp END,
                    temperature      = CASE WHEN ? > latest_seq_num THEN ? ELSE temperature END,
                    battery_pct      = CASE WHEN ? > latest_seq_num THEN ? ELSE battery_pct END,
                    status           = CASE WHEN ? > latest_seq_num THEN ? ELSE status END,
                    latest_seq_num   = CASE WHEN ? > latest_seq_num THEN ? ELSE latest_seq_num END,
                    accepted_count   = accepted_count + ?,
                    duplicate_count  = duplicate_count + ?,
                    conflict_count   = conflict_count + ?,
                    invalid_count    = invalid_count + ?,
                    pending_count    = ?,
                    last_sync_at     = ?
                WHERE device_id = ?
                """,
                (
                    new_seq,
                    highest_accepted.normalized_timestamp(),
                    new_seq,
                    highest_accepted.temperature,
                    new_seq,
                    highest_accepted.battery_pct,
                    new_seq,
                    highest_accepted.status,
                    new_seq,
                    new_seq,
                    counts["accepted"],
                    counts["duplicate"],
                    counts["conflict"],
                    counts["invalid"],
                    reported_pending_count,
                    now_iso,
                    device_id,
                ),
            )
        else:
            conn.execute(
                """
                UPDATE devices
                SET
                    duplicate_count = duplicate_count + ?,
                    conflict_count  = conflict_count + ?,
                    invalid_count   = invalid_count + ?,
                    pending_count   = ?,
                    last_sync_at    = ?
                WHERE device_id = ?
                """,
                (
                    counts["duplicate"],
                    counts["conflict"],
                    counts["invalid"],
                    reported_pending_count,
                    now_iso,
                    device_id,
                ),
            )

        conn.commit()

    return results