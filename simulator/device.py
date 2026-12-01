import logging
import random
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx

from simulator.local_store import LocalStore, SyncStatus

logger = logging.getLogger(__name__)

OUTCOME_TO_LOCAL_STATUS = {
    "ACCEPTED": SyncStatus.SYNCED,
    "DUPLICATE": SyncStatus.SYNCED,
    "CONFLICT": SyncStatus.CONFLICT,
    "INVALID": SyncStatus.INVALID,
}


class SimulatedDevice:
    """Represents one independent remote device generating, storing, and syncing telemetry."""

    def __init__(
        self,
        device_id: str,
        db_dir: str | Path = "data",
        interval_sec: float = 2.0,
        server_url: str = "http://localhost:8000",
        sync_interval_sec: float = 3.0,
        batch_size: int = 50,
    ) -> None:
        self.device_id = device_id
        self.interval_sec = interval_sec
        self.server_url = server_url.rstrip("/")
        self.sync_interval_sec = sync_interval_sec
        self.batch_size = batch_size

        self.store = LocalStore(device_id=device_id, db_dir=db_dir)
        self._seq_num = self.store.get_next_seq_num()

        # Starting sensor state for realistic drift
        self._temperature = round(random.uniform(20.0, 30.0), 2)
        self._battery_pct = round(random.uniform(60.0, 100.0), 1)

        self._backoff_sec = 1.0
        self._client = httpx.Client(timeout=5.0)
        self._stop_event = threading.Event()
        self._gen_thread: threading.Thread | None = None
        self._sync_thread: threading.Thread | None = None

    def _derive_status(self, temperature: float, battery_pct: float) -> str:
        if battery_pct < 5.0 or temperature > 45.0:
            return "ERROR"
        if battery_pct < 20.0 or temperature > 35.0:
            return "WARN"
        return "OK"

    def generate_record(self) -> dict[str, Any]:
        """Module A: Generates one telemetry reading and persists it locally as PENDING."""
        self._temperature = round(
            max(-20.0, min(60.0, self._temperature + random.uniform(-0.8, 0.8))), 2
        )
        self._battery_pct = round(self._battery_pct - random.uniform(0.1, 0.5), 1)
        if self._battery_pct <= 0.0:
            self._battery_pct = 100.0

        record = {
            "device_id": self.device_id,
            "seq_num": self._seq_num,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "temperature": self._temperature,
            "battery_pct": self._battery_pct,
            "status": self._derive_status(self._temperature, self._battery_pct),
        }

        self.store.insert_record(record)
        self._seq_num += 1
        return record

    def sync_once(self) -> bool:
        """Module B: Ships one pending batch and updates local SQLite only after explicit ACK."""
        batch = self.store.fetch_pending_batch(batch_size=self.batch_size)
        if not batch:
            self._backoff_sec = 1.0
            return True

        pending_total = self.store.count_pending()
        payload = {
            "device_id": self.device_id,
            "pending_count": max(0, pending_total - len(batch)),
            "records": batch,
        }

        try:
            resp = self._client.post(f"{self.server_url}/api/v1/sync", json=payload)
            resp.raise_for_status()
            results = resp.json().get("results", [])

            updates: list[tuple[SyncStatus, int]] = []
            for item in results:
                seq = item.get("seq_num")
                new_status = OUTCOME_TO_LOCAL_STATUS.get(item.get("outcome", ""))
                if seq is not None and new_status is not None:
                    updates.append((new_status, seq))

            self.store.update_sync_statuses(updates)
            self._backoff_sec = 1.0
            logger.info(
                "[%s] Synced batch of %d records (remaining pending=%d)",
                self.device_id,
                len(updates),
                self.store.count_pending(),
            )
            return True

        except (httpx.RequestError, httpx.HTTPStatusError) as exc:
            logger.warning(
                "[%s] Sync failed (%s). Keeping %d records PENDING.",
                self.device_id,
                exc,
                pending_total,
            )
            return False

    def _generator_loop(self) -> None:
        logger.info("[%s] Generator started (next seq=%d)", self.device_id, self._seq_num)
        while not self._stop_event.is_set():
            record = self.generate_record()
            logger.info(
                "[%s] Stored seq=%d temp=%.2f°C batt=%.1f%% status=%s (pending=%d)",
                self.device_id,
                record["seq_num"],
                record["temperature"],
                record["battery_pct"],
                record["status"],
                self.store.count_pending(),
            )
            self._stop_event.wait(timeout=self.interval_sec)

    def _sync_loop(self) -> None:
        logger.info("[%s] Sync worker started -> %s", self.device_id, self.server_url)
        while not self._stop_event.is_set():
            ok = self.sync_once()
            if ok:
                self._stop_event.wait(timeout=self.sync_interval_sec)
            else:
                delay = self._backoff_sec + random.uniform(0.0, 0.5)
                logger.info("[%s] Retrying sync in %.1fs...", self.device_id, delay)
                self._stop_event.wait(timeout=delay)
                self._backoff_sec = min(self._backoff_sec * 2, 30.0)

    def start(self) -> None:
        """Starts both the telemetry generator and the background sync worker."""
        self._stop_event.clear()

        if not (self._gen_thread and self._gen_thread.is_alive()):
            self._gen_thread = threading.Thread(
                target=self._generator_loop,
                name=f"{self.device_id}-generator",
                daemon=True,
            )
            self._gen_thread.start()

        if not (self._sync_thread and self._sync_thread.is_alive()):
            self._sync_thread = threading.Thread(
                target=self._sync_loop,
                name=f"{self.device_id}-sync",
                daemon=True,
            )
            self._sync_thread.start()

    def stop(self) -> None:
        """Stops both threads and closes HTTP and SQLite resources cleanly."""
        self._stop_event.set()
        for thread in (self._gen_thread, self._sync_thread):
            if thread and thread.is_alive():
                thread.join(timeout=5.0)
        self._client.close()
        self.store.close()
        logger.info("[%s] Stopped cleanly.", self.device_id)