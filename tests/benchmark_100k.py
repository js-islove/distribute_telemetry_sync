"""
Module E — 100,000+ Synthetic Records Ingestion Benchmark.

Run directly from the repository root:
    python -m tests.benchmark_100k
    python -m tests.benchmark_100k --records 100000 --devices 10 --batch-size 1000 --profile
"""

from __future__ import annotations

import argparse
import cProfile
import gc
import io
import os
import pstats
import tempfile
import time
import tracemalloc
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import psutil
from fastapi.testclient import TestClient

from backend.db import db_connection, init_db
from backend.main import create_app


@dataclass
class BenchmarkMetrics:
    total_records: int
    num_devices: int
    batch_size: int
    total_batches: int
    generation_sec: float
    ingestion_sec: float
    total_sec: float
    throughput_rec_per_sec: float
    avg_batch_ms: float
    p95_batch_ms: float
    max_batch_ms: float
    rss_start_mb: float
    rss_peak_mb: float
    rss_end_mb: float
    rss_delta_mb: float
    tracemalloc_peak_mb: float
    db_size_mb: float
    accepted_count: int
    duplicate_count: int
    conflict_count: int
    invalid_count: int
    db_row_count: int


def _generate_batch(
    device_id: str,
    start_seq: int,
    count: int,
    base_time: datetime,
) -> list[dict[str, Any]]:
    """Generates a deterministic synthetic batch of telemetry records."""
    statuses = ("OK", "OK", "OK", "WARN", "OK")
    records: list[dict[str, Any]] = []
    for offset in range(count):
        seq = start_seq + offset
        records.append(
            {
                "device_id": device_id,
                "seq_num": seq,
                "timestamp": (base_time + timedelta(seconds=seq)).isoformat(),
                "temperature": round(20.0 + (seq % 250) * 0.1, 2),
                "battery_pct": round(100.0 - (seq % 1000) * 0.08, 1),
                "status": statuses[seq % len(statuses)],
            }
        )
    return records


def _db_disk_usage_mb(db_path: Path) -> float:
    total_bytes = 0
    for suffix in ("", "-wal", "-shm"):
        p = Path(f"{db_path}{suffix}")
        if p.exists():
            total_bytes += p.stat().st_size
    return total_bytes / (1024 * 1024)


def run_benchmark(
    total_records: int = 100_000,
    num_devices: int = 10,
    batch_size: int = 1_000,
    db_path: Path | None = None,
    enable_profile: bool = False,
) -> tuple[BenchmarkMetrics, str]:
    """
    Ingests `total_records` synthetic telemetry rows through FastAPI POST /api/v1/sync
    and captures wall-clock timings, batch latency distribution, RSS & heap memory,
    SQLite disk size, and optional cProfile hot spots.
    """
    if total_records % num_devices != 0:
        raise ValueError("total_records must be divisible by num_devices")

    records_per_device = total_records // num_devices
    process = psutil.Process(os.getpid())
    gc.collect()

    tmp_ctx = tempfile.TemporaryDirectory() if db_path is None else None
    resolved_db_path = Path(tmp_ctx.name) / "benchmark_100k.db" if tmp_ctx else Path(db_path)

    try:
        init_db(resolved_db_path)
        app = create_app(db_path=resolved_db_path)
        base_time = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)

        rss_start_mb = process.memory_info().rss / (1024 * 1024)
        rss_peak_mb = rss_start_mb

        tracemalloc.start()
        profiler = cProfile.Profile() if enable_profile else None

        generation_sec = 0.0
        ingestion_sec = 0.0
        batch_latencies_ms: list[float] = []

        t_total_start = time.perf_counter()

        with TestClient(app) as client:
            for dev_idx in range(1, num_devices + 1):
                device_id = f"BENCH{dev_idx:03d}"
                for start_seq in range(1, records_per_device + 1, batch_size):
                    count = min(batch_size, records_per_device - start_seq + 1)

                    t_gen0 = time.perf_counter()
                    batch = _generate_batch(device_id, start_seq, count, base_time)
                    generation_sec += time.perf_counter() - t_gen0

                    remaining = max(0, records_per_device - (start_seq + count - 1))
                    payload = {
                        "device_id": device_id,
                        "pending_count": remaining,
                        "records": batch,
                    }

                    t_ing0 = time.perf_counter()
                    if profiler:
                        profiler.enable()
                    resp = client.post("/api/v1/sync", json=payload)
                    if profiler:
                        profiler.disable()
                    dt = time.perf_counter() - t_ing0

                    if resp.status_code != 200:
                        raise RuntimeError(f"Sync failed with HTTP {resp.status_code}: {resp.text}")

                    ingestion_sec += dt
                    batch_latencies_ms.append(dt * 1000.0)

                    current_rss_mb = process.memory_info().rss / (1024 * 1024)
                    if current_rss_mb > rss_peak_mb:
                        rss_peak_mb = current_rss_mb

            summary = client.get("/api/v1/dashboard/summary").json()

        total_sec = time.perf_counter() - t_total_start
        _, peak_heap_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()

        rss_end_mb = process.memory_info().rss / (1024 * 1024)
        rss_peak_mb = max(rss_peak_mb, rss_end_mb)

        with db_connection(resolved_db_path) as conn:
            db_row_count = conn.execute("SELECT COUNT(*) FROM telemetry_records").fetchone()[0]

        db_size_mb = _db_disk_usage_mb(resolved_db_path)

        sorted_lat = sorted(batch_latencies_ms)
        p95_idx = min(len(sorted_lat) - 1, int(len(sorted_lat) * 0.95))

        metrics = BenchmarkMetrics(
            total_records=total_records,
            num_devices=num_devices,
            batch_size=batch_size,
            total_batches=len(batch_latencies_ms),
            generation_sec=generation_sec,
            ingestion_sec=ingestion_sec,
            total_sec=total_sec,
            throughput_rec_per_sec=total_records / ingestion_sec if ingestion_sec > 0 else 0.0,
            avg_batch_ms=sum(batch_latencies_ms) / len(batch_latencies_ms),
            p95_batch_ms=sorted_lat[p95_idx],
            max_batch_ms=sorted_lat[-1],
            rss_start_mb=rss_start_mb,
            rss_peak_mb=rss_peak_mb,
            rss_end_mb=rss_end_mb,
            rss_delta_mb=rss_peak_mb - rss_start_mb,
            tracemalloc_peak_mb=peak_heap_bytes / (1024 * 1024),
            db_size_mb=db_size_mb,
            accepted_count=summary["totals"]["accepted"],
            duplicate_count=summary["totals"]["duplicates"],
            conflict_count=summary["totals"]["conflicts"],
            invalid_count=summary["totals"]["invalid"],
            db_row_count=db_row_count,
        )

        profile_text = ""
        if profiler:
            buf = io.StringIO()
            stats = pstats.Stats(profiler, stream=buf).sort_stats("cumtime")
            stats.print_stats(25)
            profile_text = buf.getvalue()

        return metrics, profile_text
    finally:
        if tmp_ctx is not None:
            tmp_ctx.cleanup()


def format_report(m: BenchmarkMetrics, profile_text: str = "") -> str:
    lines = [
        "=" * 72,
        f"SYNTHETIC SCALE BENCHMARK ({m.total_records:,} RECORDS)",
        "=" * 72,
        f"Configuration        : {m.num_devices} devices x {m.total_records // m.num_devices:,} records "
        f"(batch_size={m.batch_size:,}, batches={m.total_batches})",
        f"Generation time      : {m.generation_sec:.3f} s",
        f"Ingestion time (API) : {m.ingestion_sec:.3f} s",
        f"Total wall time      : {m.total_sec:.3f} s",
        f"Throughput           : {m.throughput_rec_per_sec:,.0f} records/sec",
        f"Batch latency        : avg={m.avg_batch_ms:.2f} ms | p95={m.p95_batch_ms:.2f} ms | max={m.max_batch_ms:.2f} ms",
        f"Process RSS memory   : start={m.rss_start_mb:.2f} MB | peak={m.rss_peak_mb:.2f} MB | "
        f"end={m.rss_end_mb:.2f} MB (peak delta=+{m.rss_delta_mb:.2f} MB)",
        f"Python heap peak     : {m.tracemalloc_peak_mb:.2f} MB (tracemalloc)",
        f"SQLite disk usage    : {m.db_size_mb:.2f} MB (.db + -wal + -shm)",
        f"Integrity verification: db_rows={m.db_row_count:,} | accepted={m.accepted_count:,} | "
        f"duplicates={m.duplicate_count} | conflicts={m.conflict_count} | invalid={m.invalid_count}",
        "=" * 72,
    ]
    if profile_text:
        lines.append("\nTop 25 functions by cumulative time (cProfile):")
        lines.append(profile_text)
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description="100k+ synthetic telemetry ingestion benchmark")
    parser.add_argument("--records", type=int, default=100_000)
    parser.add_argument("--devices", type=int, default=10)
    parser.add_argument("--batch-size", type=int, default=1_000)
    parser.add_argument("--profile", action="store_true", help="Print cProfile breakdown")
    args = parser.parse_args()

    metrics, profile_text = run_benchmark(
        total_records=args.records,
        num_devices=args.devices,
        batch_size=args.batch_size,
        enable_profile=args.profile,
    )
    print(format_report(metrics, profile_text))


if __name__ == "__main__":
    main()
