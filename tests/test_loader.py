from __future__ import annotations

import json
from datetime import datetime, timezone

from reconciliation.loader import (
    parse_late_event,
    parse_watermark_late_event,
    parse_window_result,
    utc_from_ms,
)

UTC = timezone.utc


def test_utc_from_ms_keeps_milliseconds() -> None:
    assert utc_from_ms(0) == datetime(1970, 1, 1, tzinfo=UTC)
    assert utc_from_ms(1_001) == datetime(1970, 1, 1, 0, 0, 1, 1000, tzinfo=UTC)


def test_window_result_becomes_an_emission_row() -> None:
    value = json.dumps(
        {
            "pickup_location_id": 7,
            "window_start_ms": 1_705_986_900_000,
            "window_end_ms": 1_705_987_800_000,
            "pickup_count": 2,
            "emitted_at_ms": 1_796_314_381_109,
            "watermark_ms": 1_705_987_829_999,
        }
    ).encode("utf-8")

    row = parse_window_result(value, kafka_offset=3)

    assert row == (
        3,
        7,
        datetime(2024, 1, 23, 5, 15, tzinfo=UTC),
        datetime(2024, 1, 23, 5, 30, tzinfo=UTC),
        2,
        utc_from_ms(1_796_314_381_109),
        datetime(2024, 1, 23, 5, 30, 29, 999_000, tzinfo=UTC),
    )


def test_late_event_becomes_a_row_keeping_its_delay_and_sequence() -> None:
    value = json.dumps(
        {
            "pickup_location_id": 161,
            "event_time_ms": 1_705_986_960_000,
            "event_id": "taxi:10",
            "artificial_delay_ms": 15_000,
            "scheduled_arrival_offset_ms": 20_000,
            "replay_sequence": 4,
        }
    ).encode("utf-8")

    row = parse_late_event(value, kafka_offset=9)

    assert row == (
        9,
        "taxi:10",
        161,
        datetime(2024, 1, 23, 5, 16, tzinfo=UTC),
        15_000,
        20_000,
        4,
    )


def test_behind_watermark_event_keeps_the_watermark_it_arrived_behind() -> None:
    value = json.dumps(
        {
            "pickup_location_id": 161,
            "event_time_ms": 1_705_986_960_000,
            "event_id": "taxi:10",
            "artificial_delay_ms": 15_000,
            "scheduled_arrival_offset_ms": 20_000,
            "replay_sequence": 4,
            "watermark_ms": 1_705_987_829_999,
        }
    ).encode("utf-8")

    row = parse_watermark_late_event(value, kafka_offset=9)

    assert row == (
        9,
        "taxi:10",
        161,
        datetime(2024, 1, 23, 5, 16, tzinfo=UTC),
        datetime(2024, 1, 23, 5, 30, 29, 999_000, tzinfo=UTC),
        15_000,
        20_000,
        4,
    )
