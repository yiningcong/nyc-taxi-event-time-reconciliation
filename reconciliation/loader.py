"""Loading what Flink reported about a run into PostgreSQL."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any, Sequence

if TYPE_CHECKING:
    from psycopg import Connection

LOGGER = logging.getLogger(__name__)

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)

INSERT_EMISSION = """
INSERT INTO window_emissions (run_id, kafka_offset, pickup_location_id,
                              window_start_utc, window_end_utc, pickup_count,
                              emitted_at_utc, watermark_utc)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (run_id, kafka_offset) DO NOTHING
"""

INSERT_LATE_EVENT = """
INSERT INTO late_events (run_id, kafka_offset, event_id, pickup_location_id,
                         event_time_utc, artificial_delay_ms,
                         scheduled_arrival_offset_ms, replay_sequence)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (run_id, kafka_offset) DO NOTHING
"""

INSERT_WATERMARK_LATE_EVENT = """
INSERT INTO watermark_late_events (run_id, kafka_offset, event_id,
                                   pickup_location_id, event_time_utc,
                                   watermark_utc, artificial_delay_ms,
                                   scheduled_arrival_offset_ms, replay_sequence)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (run_id, kafka_offset) DO NOTHING
"""

PUBLISH_COUNTS = """
INSERT INTO zone_window_counts (run_id, pickup_location_id, window_start_utc,
                                pickup_count, flink_pickup_count, emission_count,
                                first_emitted_at_utc, last_emitted_at_utc, writer)
SELECT run_id,
       pickup_location_id,
       window_start_utc,
       (array_agg(pickup_count ORDER BY kafka_offset DESC))[1],
       (array_agg(pickup_count ORDER BY kafka_offset DESC))[1],
       count(*),
       min(emitted_at_utc),
       max(emitted_at_utc),
       'flink'
FROM window_emissions
WHERE run_id = %s
GROUP BY run_id, pickup_location_id, window_start_utc
ON CONFLICT (run_id, pickup_location_id, window_start_utc) DO UPDATE SET
    flink_pickup_count = EXCLUDED.flink_pickup_count,
    emission_count = EXCLUDED.emission_count,
    first_emitted_at_utc = EXCLUDED.first_emitted_at_utc,
    last_emitted_at_utc = EXCLUDED.last_emitted_at_utc
"""


def utc_from_ms(milliseconds: int) -> datetime:
    return EPOCH + timedelta(milliseconds=milliseconds)


def parse_window_result(value: bytes, kafka_offset: int) -> tuple[Any, ...]:
    """Turn one result message into a ``window_emissions`` row without run_id."""
    message = json.loads(value)
    return (
        kafka_offset,
        int(message["pickup_location_id"]),
        utc_from_ms(int(message["window_start_ms"])),
        utc_from_ms(int(message["window_end_ms"])),
        int(message["pickup_count"]),
        utc_from_ms(int(message["emitted_at_ms"])),
        utc_from_ms(int(message["watermark_ms"])),
    )


def parse_late_event(value: bytes, kafka_offset: int) -> tuple[Any, ...]:
    """Turn one late-event message into a ``late_events`` row without run_id."""
    message = json.loads(value)
    return (
        kafka_offset,
        str(message["event_id"]),
        int(message["pickup_location_id"]),
        utc_from_ms(int(message["event_time_ms"])),
        int(message["artificial_delay_ms"]),
        int(message["scheduled_arrival_offset_ms"]),
        int(message["replay_sequence"]),
    )


def parse_watermark_late_event(value: bytes, kafka_offset: int) -> tuple[Any, ...]:
    """Turn one behind-the-watermark message into a ``watermark_late_events`` row."""
    message = json.loads(value)
    return (
        kafka_offset,
        str(message["event_id"]),
        int(message["pickup_location_id"]),
        utc_from_ms(int(message["event_time_ms"])),
        utc_from_ms(int(message["watermark_ms"])),
        int(message["artificial_delay_ms"]),
        int(message["scheduled_arrival_offset_ms"]),
        int(message["replay_sequence"]),
    )


def load_flink_outputs(
    conn: Connection,
    run_id: str,
    results: Sequence[bytes],
    late: Sequence[bytes],
    watermark_late: Sequence[bytes] = (),
) -> dict[str, int]:
    """Store what Flink reported for a run and publish the latest count per window.

    The published counts are rebuilt from the complete list of emissions, so
    loading the same output again changes nothing. Counts already corrected by
    the reconciliation job are left as they are.
    """
    emissions = [
        (run_id, *parse_window_result(value, offset))
        for offset, value in enumerate(results)
    ]
    late_rows = [
        (run_id, *parse_late_event(value, offset)) for offset, value in enumerate(late)
    ]
    behind_watermark = [
        (run_id, *parse_watermark_late_event(value, offset))
        for offset, value in enumerate(watermark_late)
    ]
    with conn.transaction(), conn.cursor() as cursor:
        if emissions:
            cursor.executemany(INSERT_EMISSION, emissions)
        if late_rows:
            cursor.executemany(INSERT_LATE_EVENT, late_rows)
        if behind_watermark:
            cursor.executemany(INSERT_WATERMARK_LATE_EVENT, behind_watermark)
        cursor.execute(PUBLISH_COUNTS, (run_id,))
    LOGGER.info(
        "Loaded %d window results, %d late events and %d events behind the "
        "watermark for run %s",
        len(emissions),
        len(late_rows),
        len(behind_watermark),
        run_id,
    )
    return {
        "emission_count": len(emissions),
        "late_event_count": len(late_rows),
        "watermark_late_event_count": len(behind_watermark),
    }
