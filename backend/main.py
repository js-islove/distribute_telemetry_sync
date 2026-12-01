import json
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware

from backend.db import DEFAULT_DB_PATH, db_connection, init_db
from backend.models import SyncBatchRequest
from backend.reconciler import reconcile_batch


def create_app(db_path: Path | str = DEFAULT_DB_PATH) -> FastAPI:
    resolved_db_path = Path(db_path)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        init_db(resolved_db_path)
        yield

    app = FastAPI(title="Offline-First Telemetry Sync Engine", lifespan=lifespan)

    # Allow React dev server (Module D) to poll the backend
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["*"],
        allow_headers=["*"],
    )

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.post("/api/v1/sync")
    def sync_records(payload: SyncBatchRequest) -> dict[str, Any]:
        results = reconcile_batch(
            device_id=payload.device_id,
            raw_records=payload.records,
            reported_pending_count=payload.pending_count,
            db_path=resolved_db_path,
        )
        return {"device_id": payload.device_id, "results": results}

    @app.get("/api/v1/dashboard/summary")
    def dashboard_summary() -> dict[str, Any]:
        with db_connection(resolved_db_path) as conn:
            rows = conn.execute(
                """
                SELECT
                    device_id,
                    latest_seq_num,
                    latest_timestamp,
                    temperature,
                    battery_pct,
                    status,
                    accepted_count,
                    duplicate_count,
                    conflict_count,
                    invalid_count,
                    pending_count,
                    last_sync_at
                FROM devices
                ORDER BY device_id ASC
                """
            ).fetchall()

        devices = [dict(row) for row in rows]
        return {
            "totals": {
                "devices": len(devices),
                "accepted": sum(d["accepted_count"] for d in devices),
                "duplicates": sum(d["duplicate_count"] for d in devices),
                "conflicts": sum(d["conflict_count"] for d in devices),
                "invalid": sum(d["invalid_count"] for d in devices),
                "pending": sum(d["pending_count"] for d in devices),
            },
            "devices": devices,
        }

    @app.get("/api/v1/conflicts")
    def list_conflicts(
        device_id: str | None = None,
        limit: int = Query(default=100, ge=1, le=1000),
    ) -> dict[str, Any]:
        with db_connection(resolved_db_path) as conn:
            if device_id:
                rows = conn.execute(
                    """
                    SELECT id, device_id, seq_num, incoming_payload,
                           existing_hash, incoming_hash, detected_at
                    FROM telemetry_conflicts
                    WHERE device_id = ?
                    ORDER BY id DESC
                    LIMIT ?
                    """,
                    (device_id, limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT id, device_id, seq_num, incoming_payload,
                           existing_hash, incoming_hash, detected_at
                    FROM telemetry_conflicts
                    ORDER BY id DESC
                    LIMIT ?
                    """,
                    (limit,),
                ).fetchall()

        conflicts = []
        for row in rows:
            item = dict(row)
            item["incoming_payload"] = json.loads(item["incoming_payload"])
            conflicts.append(item)

        return {"count": len(conflicts), "conflicts": conflicts}

    return app


app = create_app()