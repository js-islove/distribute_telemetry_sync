# Module E — 100,000-Record Ingestion Benchmark & Bottleneck Report

## 1. Benchmark Setup & Methodology

- **Benchmark script**: [benchmark_100k.py](benchmark_100k.py) (`python -m tests.benchmark_100k --records 100000 --devices 10 --batch-size 1000 --profile`)
- **Automated pytest verification**: [test_scale_100k.py](test_scale_100k.py) (`pytest -v -s`)
- **Dataset**: `100,000` synthetic telemetry records across `10` devices (`BENCH001`–`BENCH010`, `10,000` records per device).
- **Environment**: Windows (`win32`), Python `3.10.0`, SQLite 3 (WAL mode, `synchronous = NORMAL`, `foreign_keys = ON`), FastAPI + Pydantic v2, `psutil` + `tracemalloc` + `cProfile`.
- **Integrity assertion**: Every run verifies `telemetry_records` row count == `100,000`, `/api/v1/dashboard/summary` `accepted == 100,000`, `duplicates == 0`, `conflicts == 0`, `invalid == 0`.

---

## 2. Observed Execution Time & Memory Usage

### End-to-End API Ingestion (`POST /api/v1/sync`, `batch_size = 1,000`, 100 batches)

| Metric | Standalone CLI Run (`benchmark_100k.py`) | Pytest Scale Run (`test_scale_100k.py`) |
| --- | ---: | ---: |
| Synthetic record generation time | `1.977 s` | `2.718 s` |
| End-to-end API ingestion time | `17.544 s` | `17.052 s` |
| Total wall-clock time | `19.807 s` | `19.984 s` |
| **API throughput** | **5,700 records/sec** | **5,865 records/sec** |
| Batch latency (`avg` / `p95` / `max`) | `175.44 ms` / `214.91 ms` / `297.29 ms` | `170.52 ms` / `206.47 ms` / `268.40 ms` |
| Process RSS memory (`start` → `peak` → `end`) | `45.54` → `60.97` → `56.36 MB` (`+15.43 MB` peak) | `58.92` → `69.07` → `63.89 MB` (`+10.15 MB` peak) |
| Python heap peak (`tracemalloc`) | `7.55 MB` | `6.49 MB` |
| SQLite disk footprint (`.db` + `-wal` + `-shm`) | `18.50 MB` (`~194 bytes/record`) | `18.50 MB` (`~194 bytes/record`) |

### Direct Reconciler Comparison Across Batch Sizes (`reconcile_batch`, 100,000 records)

| Mode | Batch Size | Total Batches | Reconcile Time (`cProfile`) | Throughput |
| --- | ---: | ---: | ---: | ---: |
| Direct `reconcile_batch` | `1,000` | `100` | `7.225 s` | `13,841 records/sec` |
| Direct `reconcile_batch` | `50` *(simulator default)* | `2,000` | `46.849 s` | `2,135 records/sec` |
| Full HTTP API (`POST /api/v1/sync`) | `1,000` | `100` | `17.544 s` | `5,700 records/sec` |

---

## 3. Memory Profile Analysis

Memory usage remained **flat and bounded** throughout the 100,000-record run:

- Peak Python heap (`tracemalloc`) stayed at **`6.49–7.55 MB`** and process RSS delta stayed at **`+10.15 to +15.43 MB`**.
- This confirms there is **no memory leak** and no unbounded in-memory accumulation: records are generated, validated, reconciled, and flushed to SQLite one batch at a time (`O(batch_size)` resident memory).

---

## 4. Identified Bottlenecks (Backed by `cProfile`)

### Bottleneck 1 — Per-Request SQLite Connection Churn & WAL Checkpoints (Critical at small batch sizes)
- **Evidence**: Dropping `batch_size` from `1,000` to `50` (the default in `simulator/device.py`) increased `reconcile_batch` time **6.5×** (`7.23 s` → `46.85 s`).
- In the `batch_size=50` profile (2,000 batches):
  - `sqlite3.Connection.close()` took **`18.27 s` (39.0%)** — closing the sole open connection triggers SQLite WAL checkpoint/cleanup overhead on every batch.
  - `db.get_connection()` took **`10.22 s` (21.8%)** — opening a new `sqlite3.connect` (`4.03 s`), re-executing 4 `PRAGMA` statements on every call, and repeatedly calling `Path.mkdir(parents=True, exist_ok=True)` (`1.25 s` of `stat`/`mkdir` syscalls).
  - `sqlite3.Connection.commit()` took **`12.29 s` (26.2%)** across 2,000 separate transactions (vs `0.85 s` for 100 transactions at `batch_size=1,000`).
- **Combined impact**: **`87.1%` (`40.80 s / 46.85 s`)** at `batch_size=50`, and still **`34.7%` (`2.51 s / 7.23 s`)** at `batch_size=1,000`.
- **Mitigation**: Reuse a persistent/pooled SQLite connection (or keep a shared writer connection open under `db_write_lock`), run `mkdir` + `PRAGMA`s only once during initialization, and use larger adaptive batch sizes (e.g., `250–1,000`) when draining offline backlogs.

### Bottleneck 2 — Per-Record `payload_hash()` & Redundant `normalized_timestamp()` Calls (Top CPU hot spot at large batch sizes)
- **Evidence**: At `batch_size=1,000`, `TelemetryRecord.payload_hash()` (`backend/models.py`) consumed **`2.49 s` (34.4% of `reconcile_batch`)**:
  - `json.dumps(canonical, sort_keys=True, ...)` took **`1.17 s`** constructing and JSON-encoding 100,000 temporary dicts.
  - `TelemetryRecord.normalized_timestamp()` was called **`200,100` times** (`0.95 s`) — **twice per accepted record** (once inside `payload_hash()` at `backend/models.py:37` and again when building `to_insert` at `backend/reconciler.py:97`).
- **Mitigation**: Cache the normalized UTC timestamp once per record and hash a direct deterministic string (e.g., `f"{norm_ts}|{rec.temperature:.4f}|{rec.battery_pct:.4f}|{rec.status}"`) instead of allocating and JSON-serializing a dict per record.

### Bottleneck 3 — HTTP / JSON Serialization & Per-Record Response Payload Overhead
- **Evidence**: Direct `reconcile_batch` ran in **`7.23 s`**, whereas the full `POST /api/v1/sync` API took **`17.54 s`** (`+10.3 s` delta):
  - Client-side `json.dumps` of 100k dicts took `2.03 s`; server-side FastAPI/Starlette JSON parsing, Pydantic validation of `SyncBatchRequest`, and serializing `100,000` per-record ACK objects (`{"seq_num": ..., "outcome": "ACCEPTED"}`) accounted for the rest.
- **Mitigation**: Use `orjson` (`ORJSONResponse`) for faster JSON encode/decode, and optionally support compact range-based ACKs (e.g., contiguous `accepted_seq_ranges` plus explicit lists only for non-`ACCEPTED` exceptions).

### Bottleneck 4 — Global Process-Wide Write Lock (`db_write_lock`) & SQLite Single-Writer Ceiling
- **Evidence**: `backend/reconciler.py:67` acquires a single global `db_write_lock` around every batch transaction to prevent SQLite `database is locked` errors under concurrency.
- **Impact**: Guarantees strict atomicity and race-free duplicate/conflict detection for SQLite, but forces multi-device write throughput to scale linearly with a single writer thread (cannot scale horizontally across multiple API worker processes).
- **Mitigation**: For multi-worker production deployments, migrate storage to PostgreSQL (via `psycopg` / `psycopg-pool`, already listed in `requirements.txt`) using atomic `INSERT ... ON CONFLICT (device_id, seq_num) DO NOTHING` so distinct devices write concurrently with row-level locking.
