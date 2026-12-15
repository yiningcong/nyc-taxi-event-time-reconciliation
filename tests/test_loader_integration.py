"""End-to-end checks of the database side: the local PostgreSQL and Spark."""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

import pandas as pd
import pytest

from reconciliation.reconcile import SPARK_SUBMIT

pytestmark = pytest.mark.integration

UTC = timezone.utc
WINDOW_A_MS = 1_705_986_900_000
WINDOW_B_MS = 1_705_987_800_000

PUBLISHED_QUERY = """
SELECT pickup_location_id, window_start_utc, pickup_count,
       flink_pickup_count, emission_count, writer
FROM zone_window_counts WHERE run_id = %s
ORDER BY pickup_location_id
"""


@pytest.fixture
def db() -> Iterator[Any]:
    """A connection to the local PostgreSQL with the experiment tables in place."""
    pytest.importorskip("psycopg")
    from reconciliation.db import connect, create_schema

    with connect() as conn:
        create_schema(conn)
        yield conn


def register_test_run(conn: Any, run_id: str) -> None:
    from reconciliation.db import register_run

    register_run(
        conn,
        run_id=run_id,
        scenario="S1",
        repetition=1,
        watermark_bound_ms=30_000,
        allowed_lateness_ms=0,
        input_topic="test",
    )


def result(zone: int, window_ms: int, count: int, emitted_at_ms: int) -> bytes:
    return json.dumps(
        {
            "pickup_location_id": zone,
            "window_start_ms": window_ms,
            "window_end_ms": window_ms + 900_000,
            "pickup_count": count,
            "emitted_at_ms": emitted_at_ms,
            "watermark_ms": window_ms + 900_000,
        }
    ).encode("utf-8")


def late(event_id: str, arrival_offset_ms: int) -> bytes:
    return json.dumps(
        {
            "pickup_location_id": 7,
            "event_time_ms": WINDOW_A_MS + 60_000,
            "event_id": event_id,
            "artificial_delay_ms": 5_000,
            "scheduled_arrival_offset_ms": arrival_offset_ms,
            "replay_sequence": 3,
        }
    ).encode("utf-8")


def behind(event_id: str, watermark_ms: int) -> bytes:
    """A report of an event that arrived behind the given watermark."""
    return json.dumps(
        {
            "pickup_location_id": 7,
            "event_time_ms": WINDOW_A_MS + 60_000,
            "event_id": event_id,
            "artificial_delay_ms": 5_000,
            "scheduled_arrival_offset_ms": 40_000,
            "replay_sequence": 6,
            "watermark_ms": watermark_ms,
        }
    ).encode("utf-8")


def write_prepared_dataset(path: Path) -> None:
    """Zone 7 has four pickups in window A and zone 8 has two in window B."""
    events = [(7, WINDOW_A_MS + offset) for offset in (10_000, 20_000, 30_000, 40_000)]
    events += [(8, WINDOW_B_MS + offset) for offset in (10_000, 20_000)]
    events += [(9, WINDOW_A_MS + 50_000)]
    pd.DataFrame(
        {
            "pickup_location_id": [zone for zone, _ in events],
            "event_time_utc": pd.to_datetime(
                [ms for _, ms in events], unit="ms", utc=True
            ),
            "window_start_utc": pd.to_datetime(
                [ms // 900_000 * 900_000 for _, ms in events], unit="ms", utc=True
            ),
        }
    ).to_parquet(path, index=False)


# Window A is published twice, the second time with a corrected count.
RESULTS = [
    result(7, WINDOW_A_MS, 1, 1_700_000_000_000),
    result(7, WINDOW_A_MS, 2, 1_700_000_002_000),
    result(8, WINDOW_B_MS, 5, 1_700_000_003_000),
]
LATE = [late("t3", 20_000), late("t5", 30_000)]
BEHIND = [
    behind("t2", WINDOW_A_MS + 300_000),
    behind("t3", WINDOW_A_MS + 900_000),
    behind("t5", WINDOW_A_MS + 2_400_000),
]


def test_loading_twice_changes_nothing_and_publishes_the_latest_count(
    db: Any,
) -> None:
    from reconciliation.db import delete_run
    from reconciliation.loader import load_flink_outputs

    run_id = f"test-loader-{uuid.uuid4().hex[:8]}"
    register_test_run(db, run_id)
    try:
        first = load_flink_outputs(db, run_id, RESULTS, LATE, BEHIND)
        second = load_flink_outputs(db, run_id, RESULTS, LATE, BEHIND)
        with db.cursor() as cursor:
            cursor.execute(
                "SELECT count(*) FROM window_emissions WHERE run_id = %s", (run_id,)
            )
            stored_emissions = cursor.fetchone()[0]
            cursor.execute(
                "SELECT count(*) FROM late_events WHERE run_id = %s", (run_id,)
            )
            stored_late_events = cursor.fetchone()[0]
            cursor.execute(
                "SELECT count(*) FROM watermark_late_events WHERE run_id = %s",
                (run_id,),
            )
            stored_behind_events = cursor.fetchone()[0]
            cursor.execute(PUBLISHED_QUERY, (run_id,))
            published = cursor.fetchall()
    finally:
        delete_run(db, run_id)

    assert first == second == {
        "emission_count": 3,
        "late_event_count": 2,
        "watermark_late_event_count": 3,
    }
    assert (stored_emissions, stored_late_events) == (3, 2)
    assert stored_behind_events == 3
    assert published == [
        (7, datetime(2024, 1, 23, 5, 15, tzinfo=UTC), 2, 2, 2, "flink"),
        (8, datetime(2024, 1, 23, 5, 30, tzinfo=UTC), 5, 5, 1, "flink"),
    ]


def test_reconciliation_corrects_only_the_windows_that_lost_events(
    db: Any, tmp_path: Path
) -> None:
    if not SPARK_SUBMIT.exists():
        pytest.skip("Spark is not installed; run poetry install --with spark")
    from reconciliation.db import delete_run
    from reconciliation.loader import load_flink_outputs
    from reconciliation.reconcile import reconcile_run

    prepared_path = tmp_path / "prepared.parquet"
    write_prepared_dataset(prepared_path)
    run_id = f"test-reconcile-{uuid.uuid4().hex[:8]}"
    register_test_run(db, run_id)
    try:
        # Flink saw two of the four pickups in window A of zone 7; two were late.
        load_flink_outputs(db, run_id, RESULTS, LATE)
        summary = reconcile_run(
            db,
            run_id,
            work_dir=tmp_path / "reconciliation",
            prepared_path=prepared_path,
        )
        with db.cursor() as cursor:
            cursor.execute(PUBLISHED_QUERY, (run_id,))
            published = cursor.fetchall()
            cursor.execute(
                """
                SELECT late_event_count, affected_pair_count,
                       recomputed_source_rows, spark_master
                FROM reconciliation_runs WHERE run_id = %s
                """,
                (run_id,),
            )
            recorded = cursor.fetchone()
    finally:
        delete_run(db, run_id)

    assert published == [
        (7, datetime(2024, 1, 23, 5, 15, tzinfo=UTC), 4, 2, 2, "reconciliation"),
        (8, datetime(2024, 1, 23, 5, 30, tzinfo=UTC), 5, 5, 1, "flink"),
    ]
    assert recorded == (2, 1, 4, "local[4]")
    assert summary["late_event_count"] == 2
    assert summary["affected_pair_count"] == 1
    assert summary["recomputed_source_rows"] == 4
    assert summary["wall_seconds"] > 0
    assert summary["cpu_seconds"] > 0
