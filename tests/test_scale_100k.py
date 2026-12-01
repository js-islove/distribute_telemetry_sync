"""
Module E — Automated 100,000-record synthetic scale test.

Verifies that 100,000 synthetic telemetry records across 10 devices ingest cleanly
through POST /api/v1/sync with zero data loss, zero duplicates/conflicts/invalids,
and prints the observed execution time, throughput, and memory metrics.
"""

from pathlib import Path

from tests.benchmark_100k import format_report, run_benchmark


def test_ingest_100k_synthetic_records(tmp_path: Path):
    metrics, _ = run_benchmark(
        total_records=100_000,
        num_devices=10,
        batch_size=1_000,
        db_path=tmp_path / "scale_100k.db",
        enable_profile=False,
    )

    print("\n" + format_report(metrics))

    assert metrics.db_row_count == 100_000
    assert metrics.accepted_count == 100_000
    assert metrics.duplicate_count == 0
    assert metrics.conflict_count == 0
    assert metrics.invalid_count == 0
