import sqlite3
import threading
from enum import Enum
from pathlib import Path
from typing import Any

class SyncStatus(str, Enum):
    PENDING = "PENDING"
    SYNCED = "SYNCED"
    CONFLICT = "CONFLICT"
    INVALID = "INVALID"
    
class LocalStore:
    """Per-device SQLite storage acting as a durable offline queue."""

    def __init__(self, device_id: str, db_dir: str | Path = "data") -> None:
        self.device_id = device_id
        self.db_path = Path(db_dir) / f"{device_id}.db"
        self.db_path.parent.mkdir(parents=True, exist_ok=True)

        self._lock = threading.Lock()
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.executescript(
                """
                PRAGMA journal_mode = WAL;
                PRAGMA synchronous = NORMAL;

                CREATE TABLE IF NOT EXISTS local_records (
                    seq_num      INTEGER PRIMARY KEY,
                    device_id    TEXT NOT NULL,
                    timestamp    TEXT NOT NULL,
                    temperature  REAL NOT NULL,
                    battery_pct  REAL NOT NULL,
                    status       TEXT NOT NULL,
                    sync_status  TEXT NOT NULL DEFAULT 'PENDING'
                        CHECK (sync_status IN ('PENDING', 'SYNCED', 'CONFLICT', 'INVALID')),
                    created_at   TEXT NOT NULL DEFAULT (datetime('now'))
                );

                CREATE INDEX IF NOT EXISTS idx_local_pending
                    ON local_records (sync_status, seq_num);
                """
            )
    
    
    def get_next_seq_num(self) -> int:
        """Returns the next monotonic sequence number, surviving restarts."""
        with self._lock:
            row = self._conn.execute(
                "SELECT COALESCE(MAX(seq_num), 0) + 1 FROM local_records"
            ).fetchone()
            return int(row[0])    
        
    def insert_record(self, record: dict[str, Any]) -> None:
        """Persists a new telemetry record as PENDING."""
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO local_records
                    (seq_num, device_id, timestamp, temperature, battery_pct, status, sync_status)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    record["seq_num"],
                    record["device_id"],
                    record["timestamp"],
                    record["temperature"],
                    record["battery_pct"],
                    record["status"],
                    SyncStatus.PENDING.value,
                ),
            )
            self._conn.commit()
    
    def count_pending(self) -> int:
        """Returns how many records are waiting to be synced."""
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) FROM local_records WHERE sync_status = ?",
                (SyncStatus.PENDING.value,),
            ).fetchone()
            return int(row[0])

    def close(self) -> None:
        with self._lock:
            self._conn.close()
    