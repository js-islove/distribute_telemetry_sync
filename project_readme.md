# Telemetry Sync Engine

An offline-first data synchronisation prototype where remote devices collect telemetry locally when the internet is down and safely catch up with a central server once connectivity returns—handling duplicates, conflicts, and out-of-order records automatically.

---

## Project Structure

```text
telemetry-sync-engine/
├── backend/              # Central FastAPI server & SQLite reconciliation engine
│   ├── main.py           # HTTP endpoints (/sync, /dashboard/summary, /conflicts)
│   ├── db.py             # SQLite connection setup (WAL mode, foreign keys, write lock)
│   ├── schema.sql        # Central database tables & constraints
│   ├── models.py         # Per-record Pydantic validation & SHA-256 payload hashing
│   └── reconciler.py     # Core accept / duplicate / conflict / latest-state logic
│
├── simulator/            # Multi-device simulator & background sync worker
│   ├── local_store.py    # Per-device SQLite offline queue (data/D001.db, etc.)
│   ├── device.py         # Telemetry generator + batch sync loop with backoff
│   └── runner.py         # CLI entry point to run multiple devices concurrently
│
├── frontend/             # Monitoring dashboard (React + TypeScript + Vite)
│   └── src/
│       ├── App.tsx       # Live dashboard polling the backend every 2 seconds
│       └── types.ts      # TypeScript interfaces matching API responses
│
├── tests/                # Automated pytest suite (reconciliation, concurrency, recovery)
├── benchmarks/           # 100,000-record ingestion benchmark script
├── docs/                 # Architecture & database diagrams
├── data/                 # Runtime SQLite files (gitignored)
└── requirements.txt      # Python dependencies
```

---

## System Design

![System Architecture](docs/architecture.png)

### How Data Flows End-to-End
1. **Generate & Store Offline (Simulator):** Each simulated device runs independently and writes readings to its own local SQLite file (`data/D001.db`, `data/D002.db`, etc.) with `sync_status = 'PENDING'`. On restart, each device resumes from `MAX(seq_num) + 1`.
2. **Batch Sync with Backoff (Sync Worker):** A background worker grabs the oldest `PENDING` records in batches and sends them to `POST /api/v1/sync`. If the server is unreachable, records stay `PENDING` and the worker retries with exponential backoff + jitter.
3. **Validate & Reconcile (Central Backend):**
   - Each record in the batch is validated individually so one bad record (`INVALID`) never blocks valid ones.
   - Valid records are checked against `UNIQUE (device_id, seq_num)` and a normalized SHA-256 `payload_hash`:
     - **New `(device_id, seq_num)`** → Saved as `ACCEPTED`.
     - **Existing key + same hash** → Counted as `DUPLICATE` (ignored).
     - **Existing key + different hash** → Logged as `CONFLICT` in `telemetry_conflicts` without overwriting the original record.
   - Out-of-order records are accepted, and a device's latest state only updates if `incoming_seq_num > latest_seq_num`.
4. **Acknowledge & Clear Queue:** The server returns a per-record verdict. The device marks `ACCEPTED` and `DUPLICATE` rows as `SYNCED`, and `CONFLICT` / `INVALID` rows as terminal so they never retry forever.
5. **Live Monitoring (Dashboard):** The React frontend polls `GET /api/v1/dashboard/summary` and `GET /api/v1/conflicts` every 2 seconds.

---

## Database Design

![Database Schema](docs/database-schema.png)

The system uses **two separate SQLite layers** that only communicate over HTTP:

### 1. Local Device Storage (`data/D001.db`, one file per device)
Acts as a durable **offline outbox queue** using SQLite WAL mode.
- **`local_records`**: Stores `seq_num` (PK), `device_id`, `timestamp`, `temperature`, `battery_pct`, `status`, and `sync_status` (`PENDING`, `SYNCED`, `CONFLICT`, `INVALID`).
- Indexed on `(sync_status, seq_num)` so fetching the next batch of `PENDING` rows is fast.

### 2. Central Database (`data/central.db`)
Configured with `PRAGMA journal_mode = WAL`, `PRAGMA foreign_keys = ON`, and `PRAGMA busy_timeout = 5000`.

- **`devices`** *(Summary & Latest State)*: One row per device holding `latest_seq_num`, latest readings (`temperature`, `battery_pct`, `status`), running counters (`accepted_count`, `duplicate_count`, `conflict_count`, `invalid_count`, `pending_count`), and `last_sync_at`. Keeps dashboard queries instant without scanning all telemetry history.
- **`telemetry_records`** *(Immutable Logbook)*: Insert-only table storing every accepted reading with a `UNIQUE (device_id, seq_num)` constraint and a canonical SHA-256 `payload_hash`. Rows here are never overwritten.
- **`telemetry_conflicts`** *(Conflict Audit Log)*: Stores rejected conflicting payloads (`incoming_payload`, `existing_hash`, `incoming_hash`, `detected_at`) with a composite foreign key `(device_id, seq_num)` referencing `telemetry_records`.

---

## Setup & Execution Instructions

### Prerequisites
- Python 3.11+
- Node.js 18+ and npm

### 1. Install Dependencies
```bash
# Clone the repository
git clone <your-repo-url>
cd telemetry-sync-engine

# Create and activate a virtual environment
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate

# Install Python packages
pip install -r requirements.txt

# Install frontend packages
cd frontend
npm install
cd ..
```

### 2. Run the Application (3 Terminals)

**Terminal 1 — Start the Central FastAPI Server:**
```bash
uvicorn backend.main:app --reload
```
API docs are available at `http://localhost:8000/docs`.

**Terminal 2 — Start the Device Simulator:**
```bash
python -m simulator.runner --devices 3 --interval 2.0 --sync-interval 3.0
```
*(You can stop Terminal 1 with `Ctrl+C` to simulate a server outage, watch records queue locally, and restart Terminal 1 to see automatic catch-up.)*

**Terminal 3 — Start the Monitoring Dashboard:**
```bash
cd frontend
npm run dev
```
Open `http://localhost:5173` in your browser.

### 3. Run Automated Tests & Benchmark
```bash
# Run the pytest test suite
pytest -v

# Run the 100,000-record ingestion benchmark
python -m benchmarks.run_benchmark
```

---

## Architectural Decisions & Alternatives Considered

| Area | Chosen Approach | Alternative Considered | Why We Chose This |
| :--- | :--- | :--- | :--- |
| **Device ↔ Server Protocol** | **REST (Batch HTTP/JSON)** | gRPC / WebSockets / MQTT | Stateless HTTP handles frequent disconnects cleanly without managing broken TCP sockets. Batching keeps overhead low and fits FastAPI natively. |
| **Queueing** | **Local SQLite Outbox** | Kafka / RabbitMQ on the server | Devices need immediate per-record ACKs (`ACCEPTED`, `CONFLICT`, `INVALID`). A server-side message broker delays ACKs and adds extra infrastructure for no gain here. |
| **Central Database** | **SQLite (WAL + write lock)** | PostgreSQL | Zero-setup local execution (no Docker required) while still enforcing `UNIQUE (device_id, seq_num)` and foreign keys. For high-concurrency production workloads, PostgreSQL is the natural upgrade. |
| **Data Access** | **Raw SQL (`sqlite3`)** | SQLAlchemy ORM + Alembic | Direct SQL avoids ORM object overhead during the 100k-record benchmark and keeps database behavior completely transparent. |
| **Simulator Concurrency** | **Python `threading`** | `asyncio` + `aiosqlite` | Python's built-in `sqlite3` is blocking; `aiosqlite` uses background threads under the hood anyway. Dedicated threads are simpler to trace and debug for 3–50 devices. |
| **Dashboard Updates** | **2-Second HTTP Polling** | WebSockets / SSE | Simple, stateless, and automatically recovers if the backend restarts during a demo without custom reconnect logic. |
| **Conflict Detection** | **Normalized SHA-256 `payload_hash`** | Column-by-column comparison | Normalizing timestamps to UTC and rounding floats before hashing prevents false conflicts from harmless formatting differences (e.g., `25.0` vs `25.00`). |

---

## Benchmark Results (100,000 Records)

*(Update these values after running `python -m benchmarks.run_benchmark`)*

- **Environment:** OS / CPU / RAM / Python version
- **Total Records:** 100,000
- **Batch Size:** e.g., 1,000
- **Total Execution Time:** TBD
- **Throughput:** TBD records/sec
- **Peak Memory Usage:** TBD MB
- **Observed Bottlenecks:** e.g., SQLite single-writer serialization and per-record Pydantic validation overhead.

---

## Known Limitations

- **Offline Pending Count Visibility:** When a device is completely disconnected, it cannot report its growing local queue to the central server. The dashboard shows the last `pending_count` reported during the device's most recent sync until connectivity returns.
- **SQLite Write Concurrency:** SQLite allows only one write transaction at a time. While WAL mode and a write lock prevent errors at prototype scale, a production system with hundreds of concurrent devices would migrate the central DB to PostgreSQL.
- **No Schema Migrations:** Tables are initialized via an idempotent `schema.sql`. A production system would use Alembic for versioned schema migrations.
- **No Authentication:** Endpoints are open for local prototype testing; production deployments would add device API keys or mTLS.

---

## AI Usage Disclosure

- **Tools Used:** Gemini (for architecture discussion, code scaffolding, and documentation drafting).
- **How It Assisted:** Helped design the 3-table schema, outline the batch reconciliation logic, and structure the simulator, FastAPI routes, and React dashboard.
- **How Output Was Verified:** Every module was tested step-by-step locally—verifying SQLite persistence across restarts, running the assignment's exact out-of-order/duplicate/conflict scenario, testing live server-outage recovery across all 3 processes, and running the automated test suite.