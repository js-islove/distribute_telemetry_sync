import logging
import random
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from simulator.local_store import LocalStore

logger = logging.getLogger(__name__)


class SimulatedDevice:
    """Represents one independent remote device generating and storing telemetry locally."""

    def __init__(
        self,
        device_id: str,
        db_dir: str | Path = "data",
        interval_sec: float = 2.0,
    ) -> None:
        self.device_id = device_id
        self.interval_sec = interval_sec
        self.store = LocalStore(device_id=device_id, db_dir=db_dir)

        # Resume sequence numbering from disk so restarts never reset to 1
        self._seq_num = self.store.get_next_seq_num()

        # Starting sensor state for realistic drift
        self._temperature = round(random.uniform(20.0, 30.0), 2)
        self._battery_pct = round(random.uniform(60.0, 100.0), 1)

        self._stop_event = threading.Event()
        self._gen_thread: threading.Thread | None = None

    def _derive_status(self, temperature: float, battery_pct: float) -> str:
        if battery_pct < 5.0 or temperature > 45.0:
            return "ERROR"
        if battery_pct < 20.0 or temperature > 35.0:
            return "WARN"
        return "OK"

    def generate_record(self) -> dict[str, Any]:
        """Generates one telemetry reading, saves it locally as PENDING, and returns it."""
        # Apply small realistic drift
        self._temperature = round(
            max(-20.0, min(60.0, self._temperature + random.uniform(-0.8, 0.8))), 2
        )
        self._battery_pct = round(self._battery_pct - random.uniform(0.1, 0.5), 1)
        if self._battery_pct <= 0.0:
            self._battery_pct = 100.0  # Simulate battery swap/recharge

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
            # Wait for interval_sec, or wake immediately if stop() is called
            self._stop_event.wait(timeout=self.interval_sec)

    def start(self) -> None:
        """Starts the background telemetry generator thread."""
        if self._gen_thread and self._gen_thread.is_alive():
            return
        self._stop_event.clear()
        self._gen_thread = threading.Thread(
            target=self._generator_loop,
            name=f"{self.device_id}-generator",
            daemon=True,
        )
        self._gen_thread.start()

    def stop(self) -> None:
        """Signals the generator thread to stop and closes local storage."""
        self._stop_event.set()
        if self._gen_thread and self._gen_thread.is_alive():
            self._gen_thread.join(timeout=5.0)
        self.store.close()
        logger.info("[%s] Stopped cleanly.", self.device_id)