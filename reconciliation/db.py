"""PostgreSQL schema and run bookkeeping for the reconciliation experiments."""

from __future__ import annotations

import argparse
import logging
from datetime import datetime
from pathlib import Path
from typing import Sequence

import psycopg
from psycopg import Connection

LOGGER = logging.getLogger(__name__)

SCHEMA_PATH = Path(__file__).resolve().parents[1] / "database" / "schema.sql"
# Matches the postgres service in docker-compose.yml.
DSN = "host=127.0.0.1 port=5432 dbname=taxi user=taxi password=taxi"
# Children before parents, so that nothing refers to a table that is gone.
TABLES = (
    "verifications",
    "reconciliation_runs",
    "zone_window_counts",
    "watermark_late_events",
    "late_events",
    "window_emissions",
    "runs",
)


def connect() -> Connection:
    """Open a connection on which each function manages its own transaction."""
    return psycopg.connect(DSN, autocommit=True)


def create_schema(conn: Connection) -> None:
    """Create the experiment tables that do not exist yet."""
    with conn.transaction(), conn.cursor() as cursor:
        cursor.execute(SCHEMA_PATH.read_text(encoding="utf-8"))


def drop_schema(conn: Connection) -> None:
    """Drop the experiment tables and everything stored in them."""
    with conn.transaction(), conn.cursor() as cursor:
        for table in TABLES:
            cursor.execute(f"DROP TABLE IF EXISTS {table}")


def register_run(
    conn: Connection,
    *,
    run_id: str,
    scenario: str,
    repetition: int,
    watermark_bound_ms: int,
    allowed_lateness_ms: int,
    input_topic: str,
    event_limit: int | None = None,
) -> None:
    """Record a run as started, replacing anything left under the same id."""
    with conn.transaction(), conn.cursor() as cursor:
        cursor.execute("DELETE FROM runs WHERE run_id = %s", (run_id,))
        cursor.execute(
            """
            INSERT INTO runs (run_id, scenario, repetition, watermark_bound_ms,
                              allowed_lateness_ms, input_topic, event_limit,
                              status, started_at_utc)
            VALUES (%s, %s, %s, %s, %s, %s, %s, 'started', now())
            """,
            (
                run_id,
                scenario,
                repetition,
                watermark_bound_ms,
                allowed_lateness_ms,
                input_topic,
                event_limit,
            ),
        )


def finish_run(
    conn: Connection,
    run_id: str,
    *,
    status: str,
    replay_start_utc: datetime | None = None,
    schedule_sha256: str | None = None,
    error: str | None = None,
) -> None:
    """Record how a run ended."""
    with conn.cursor() as cursor:
        cursor.execute(
            """
            UPDATE runs
            SET status = %s, finished_at_utc = now(), replay_start_utc = %s,
                schedule_sha256 = %s, error = %s
            WHERE run_id = %s
            """,
            (status, replay_start_utc, schedule_sha256, error, run_id),
        )


def delete_run(conn: Connection, run_id: str) -> None:
    """Remove a run and everything stored for it."""
    with conn.cursor() as cursor:
        cursor.execute("DELETE FROM runs WHERE run_id = %s", (run_id,))


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Create or reset the experiment tables in PostgreSQL."
    )
    parser.add_argument(
        "command",
        choices=("create", "reset"),
        help="create: add missing tables; reset: drop every table and recreate them",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    with connect() as conn:
        if args.command == "reset":
            drop_schema(conn)
            LOGGER.info("Dropped the experiment tables")
        create_schema(conn)
        LOGGER.info("The experiment tables are ready")


if __name__ == "__main__":
    main()
