-- 1. Registered devices, latest known state, and dashboard counters
CREATE TABLE IF NOT EXISTS devices (
    device_id        TEXT PRIMARY KEY,
    latest_seq_num   INTEGER NOT NULL DEFAULT -1,
    latest_timestamp TEXT,
    temperature      REAL,
    battery_pct      REAL,
    status           TEXT,
    accepted_count   INTEGER NOT NULL DEFAULT 0,
    duplicate_count  INTEGER NOT NULL DEFAULT 0,
    conflict_count   INTEGER NOT NULL DEFAULT 0,
    invalid_count    INTEGER NOT NULL DEFAULT 0,
    pending_count    INTEGER NOT NULL DEFAULT 0,
    last_sync_at     TEXT
);

-- 2. Immutable accepted telemetry records (insert-only logbook)
CREATE TABLE IF NOT EXISTS telemetry_records (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    device_id    TEXT NOT NULL REFERENCES devices(device_id),
    seq_num      INTEGER NOT NULL,
    recorded_at  TEXT NOT NULL,
    temperature  REAL NOT NULL,
    battery_pct  REAL NOT NULL,
    status       TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    received_at  TEXT NOT NULL DEFAULT (datetime('now')),
    CONSTRAINT uq_device_seq UNIQUE (device_id, seq_num)
);

-- 3. Conflict audit log (strictly tied to an existing accepted record)
CREATE TABLE IF NOT EXISTS telemetry_conflicts (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    device_id        TEXT NOT NULL,
    seq_num          INTEGER NOT NULL,
    incoming_payload TEXT NOT NULL,
    existing_hash    TEXT NOT NULL,
    incoming_hash    TEXT NOT NULL,
    detected_at      TEXT NOT NULL DEFAULT (datetime('now')),
    CONSTRAINT fk_conflict_record
        FOREIGN KEY (device_id, seq_num)
        REFERENCES telemetry_records (device_id, seq_num)
);

CREATE INDEX IF NOT EXISTS idx_conflicts_device_seq
    ON telemetry_conflicts (device_id, seq_num);