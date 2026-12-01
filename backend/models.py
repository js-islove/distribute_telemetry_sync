import hashlib
import json
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Literal

from pydantic import BaseModel, Field


class RecordOutcome(str, Enum):
    ACCEPTED = "ACCEPTED"
    DUPLICATE = "DUPLICATE"
    CONFLICT = "CONFLICT"
    INVALID = "INVALID"


class TelemetryRecord(BaseModel):
    device_id: str = Field(min_length=1, max_length=64)
    seq_num: int = Field(ge=0)
    timestamp: datetime
    temperature: float = Field(ge=-100.0, le=200.0)
    battery_pct: float = Field(ge=0.0, le=100.0)
    status: Literal["OK", "WARN", "ERROR", "OFFLINE"]

    def normalized_timestamp(self) -> str:
        """Converts any valid timestamp to a canonical UTC ISO-8601 string."""
        dt = self.timestamp
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        else:
            dt = dt.astimezone(timezone.utc)
        return dt.isoformat()

    def payload_hash(self) -> str:
        """Deterministic SHA-256 fingerprint of the canonical telemetry fields."""
        canonical = {
            "timestamp": self.normalized_timestamp(),
            "temperature": round(self.temperature, 4),
            "battery_pct": round(self.battery_pct, 4),
            "status": self.status,
        }
        encoded = json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()


class SyncBatchRequest(BaseModel):
    device_id: str = Field(min_length=1, max_length=64)
    pending_count: int = Field(default=0, ge=0)
    records: list[dict[str, Any]]