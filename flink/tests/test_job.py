from __future__ import annotations

import json

from pyflink.common import Row

from flink.job import (
    CONTROL_ZONE,
    CountPickups,
    ParsePickup,
    parse_args,
    pickup_row_type,
    pickup_to_json,
    result_to_json,
)

WINDOW_START_MS = 1_705_986_900_000
WINDOW_END_MS = 1_705_987_800_000


def pickup_message(event_time_ms: int) -> str:
    return json.dumps(
        {
            "schema_version": 1,
            "event_id": "taxi:1",
            "pickup_location_id": 161,
            "event_time_ms": event_time_ms,
            "artificial_delay_ms": 10_000,
            "scheduled_arrival_offset_ms": 20_000,
            "replay_sequence": 1,
        }
    )


class FakeWindow:
    def __init__(self, start: int, end: int) -> None:
        self.start = start
        self.end = end


class FakeContext:
    def __init__(self, processing_time_ms: int, watermark_ms: int) -> None:
        self.processing_time_ms = processing_time_ms
        self.watermark_ms = watermark_ms

    def window(self) -> FakeWindow:
        return FakeWindow(WINDOW_START_MS, WINDOW_END_MS)

    def current_processing_time(self) -> int:
        return self.processing_time_ms

    def current_watermark(self) -> int:
        return self.watermark_ms


def test_pickup_message_becomes_a_row_with_the_fields_the_job_needs() -> None:
    (row,) = ParsePickup().process_element(pickup_message(1_705_986_960_000), None)

    assert tuple(row) == (161, 1_705_986_960_000, "taxi:1", 10_000, 20_000, 1)


def test_control_message_becomes_a_row_outside_every_zone() -> None:
    message = json.dumps(
        {
            "record_type": "control",
            "event_id": "control:advance-watermark",
            "event_time_ms": 1_706_072_400_000,
        }
    )

    (row,) = ParsePickup().process_element(message, None)

    assert tuple(row) == (
        CONTROL_ZONE,
        1_706_072_400_000,
        "control:advance-watermark",
        0,
        0,
        -1,
    )


def test_window_result_carries_window_count_and_clock_readings() -> None:
    context = FakeContext(
        processing_time_ms=1_796_309_335_205, watermark_ms=1_706_072_369_999
    )

    (result,) = CountPickups().process(7, context, ["a", "b", "c"])

    assert json.loads(result_to_json(result)) == {
        "pickup_location_id": 7,
        "window_start_ms": WINDOW_START_MS,
        "window_end_ms": WINDOW_END_MS,
        "pickup_count": 3,
        "emitted_at_ms": 1_796_309_335_205,
        "watermark_ms": 1_706_072_369_999,
    }


def test_late_event_keeps_every_field_of_the_pickup() -> None:
    row = Row(161, 1_705_986_960_000, "taxi:1", 10_000, 20_000, 1)

    assert json.loads(pickup_to_json(row)) == {
        "pickup_location_id": 161,
        "event_time_ms": 1_705_986_960_000,
        "event_id": "taxi:1",
        "artificial_delay_ms": 10_000,
        "scheduled_arrival_offset_ms": 20_000,
        "replay_sequence": 1,
    }


def test_pickup_row_type_is_a_new_object_each_time() -> None:
    # The late-event tag is serialized to the workers, and a type already
    # handed to Flink's Java side holds references that cannot be serialized.
    assert pickup_row_type() is not pickup_row_type()


def test_topic_names_and_group_default_to_the_input_topic() -> None:
    args = parse_args(["--input-topic", "replay-1", "--watermark-bound-ms", "30000"])

    assert args.results_topic == "replay-1-results"
    assert args.late_topic == "replay-1-late"
    assert args.group_id == "flink-replay-1"
    assert args.allowed_lateness_ms == 0
