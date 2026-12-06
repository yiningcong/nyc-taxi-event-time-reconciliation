"""Reconciliation of a run: recount the zone-windows that lost late events."""

from __future__ import annotations

import json
import logging
import os
import resource
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any

from reconciliation.loader import utc_from_ms

if TYPE_CHECKING:
    from psycopg import Connection

LOGGER = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parents[1]
PREPARED_PATH = (
    PROJECT_ROOT / "data" / "prepared" / "yellow_taxi_2024_01_23.parquet"
)
SPARK_JOB = PROJECT_ROOT / "reconciliation" / "spark_job.py"
SPARK_SUBMIT = Path(sys.executable).with_name("spark-submit")
WINDOW_MS = 900_000
DEFAULT_MASTER = "local[4]"

UPSERT_COUNTS = """
INSERT INTO zone_window_counts (run_id, pickup_location_id, window_start_utc,
                                pickup_count, writer, reconciled_at_utc)
VALUES (%s, %s, %s, %s, 'reconciliation', %s)
ON CONFLICT (run_id, pickup_location_id, window_start_utc) DO UPDATE SET
    pickup_count = EXCLUDED.pickup_count,
    writer = 'reconciliation',
    reconciled_at_utc = EXCLUDED.reconciled_at_utc
"""

RECORD_RUN = """
INSERT INTO reconciliation_runs (run_id, started_at_utc, finished_at_utc,
                                 wall_seconds, cpu_seconds, late_event_count,
                                 affected_pair_count, recomputed_source_rows,
                                 spark_master, spark_start_seconds,
                                 spark_recount_seconds)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (run_id) DO UPDATE SET
    started_at_utc = EXCLUDED.started_at_utc,
    finished_at_utc = EXCLUDED.finished_at_utc,
    wall_seconds = EXCLUDED.wall_seconds,
    cpu_seconds = EXCLUDED.cpu_seconds,
    late_event_count = EXCLUDED.late_event_count,
    affected_pair_count = EXCLUDED.affected_pair_count,
    recomputed_source_rows = EXCLUDED.recomputed_source_rows,
    spark_master = EXCLUDED.spark_master,
    spark_start_seconds = EXCLUDED.spark_start_seconds,
    spark_recount_seconds = EXCLUDED.spark_recount_seconds
"""


def window_start_ms(event_time_ms: int) -> int:
    """Return the start of the 15-minute window an event belongs to."""
    return event_time_ms // WINDOW_MS * WINDOW_MS


def affected_pairs(conn: Connection, run_id: str) -> tuple[int, list[tuple[int, int]]]:
    """Return how many late events a run had and the zone-windows they belong to."""
    with conn.cursor() as cursor:
        cursor.execute(
            "SELECT pickup_location_id, event_time_utc FROM late_events "
            "WHERE run_id = %s",
            (run_id,),
        )
        rows = cursor.fetchall()
    pairs = sorted(
        {
            (int(zone), window_start_ms(round(event_time.timestamp() * 1000)))
            for zone, event_time in rows
        }
    )
    return len(rows), pairs


def cpu_seconds() -> float:
    """CPU time used by this process and by the children it has waited for."""
    own = resource.getrusage(resource.RUSAGE_SELF)
    children = resource.getrusage(resource.RUSAGE_CHILDREN)
    return own.ru_utime + own.ru_stime + children.ru_utime + children.ru_stime


def reconcile_run(
    conn: Connection,
    run_id: str,
    *,
    work_dir: Path,
    prepared_path: Path = PREPARED_PATH,
    master: str = DEFAULT_MASTER,
) -> dict[str, Any]:
    """Recount every zone-window that lost a late event and publish the result.

    The Spark job runs as a process of its own, so its start-up is part of the
    time and CPU measured here.
    """
    if not SPARK_SUBMIT.exists():
        raise RuntimeError(
            "spark-submit was not found; run poetry install --with spark"
        )
    work_dir.mkdir(parents=True, exist_ok=True)
    pairs_path = work_dir / "affected_pairs.json"
    report_path = work_dir / "recomputed_counts.json"
    spark_log_path = work_dir / "spark.log"

    started_at = datetime.now(timezone.utc)
    cpu_before = cpu_seconds()
    wall_start = time.perf_counter()
    late_event_count, pairs = affected_pairs(conn, run_id)
    pairs_path.write_text(json.dumps(pairs), encoding="utf-8")
    with spark_log_path.open("wb") as spark_log:
        try:
            subprocess.run(
                [
                    str(SPARK_SUBMIT),
                    "--master",
                    master,
                    str(SPARK_JOB),
                    "--prepared",
                    str(prepared_path),
                    "--pairs",
                    str(pairs_path),
                    "--output",
                    str(report_path),
                ],
                check=True,
                env={
                    **os.environ,
                    "PYSPARK_PYTHON": sys.executable,
                    "PYSPARK_DRIVER_PYTHON": sys.executable,
                },
                stdout=spark_log,
                stderr=subprocess.STDOUT,
            )
        except subprocess.CalledProcessError as exc:
            raise RuntimeError(
                f"The Spark job failed with exit code {exc.returncode}; "
                f"see {spark_log_path}"
            ) from exc

    report = json.loads(report_path.read_text())
    counts = [tuple(count) for count in report["pickup_counts"]]
    if len(counts) != len(pairs):
        raise RuntimeError(
            f"The Spark job recounted {len(counts)} zone-windows, "
            f"but {len(pairs)} were affected"
        )
    cpu_used = cpu_seconds() - cpu_before

    finished_at = datetime.now(timezone.utc)
    rows = [
        (run_id, zone, utc_from_ms(window_ms), count, finished_at)
        for zone, window_ms, count in counts
    ]
    recomputed_rows = sum(count for _, _, count in counts)
    with conn.transaction(), conn.cursor() as cursor:
        if rows:
            cursor.executemany(UPSERT_COUNTS, rows)
        wall_seconds = time.perf_counter() - wall_start
        cursor.execute(
            RECORD_RUN,
            (
                run_id,
                started_at,
                finished_at,
                wall_seconds,
                cpu_used,
                late_event_count,
                len(pairs),
                recomputed_rows,
                master,
                report["session_start_seconds"],
                report["recount_seconds"],
            ),
        )
    LOGGER.info(
        "Reconciled run %s: %d late events, %d zone-windows, %.1f s wall, %.1f s CPU",
        run_id,
        late_event_count,
        len(pairs),
        wall_seconds,
        cpu_used,
    )
    return {
        "late_event_count": late_event_count,
        "affected_pair_count": len(pairs),
        "recomputed_source_rows": recomputed_rows,
        "wall_seconds": wall_seconds,
        "cpu_seconds": cpu_used,
        "spark_start_seconds": report["session_start_seconds"],
        "spark_recount_seconds": report["recount_seconds"],
    }
