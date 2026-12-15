from __future__ import annotations

import builtins
import json

import pytest
from pyflink.common import Row
from pyflink.datastream.window import TimeWindow, TriggerResult

from flink.job import (
    CONTROL_ZONE,
    KEY,
    PICKUP,
    TALLY_NAME,
    CountLateEvents,
    CountPickups,
    ParsePickup,
    PickupEventTime,
    build_job,
    keyed_pickup_row_type,
    late_event_tallies,
    parse_args,
    pickup_row_type,
    pickup_to_json,
    result_to_json,
)

WINDOW_START_MS = 1_705_986_900_000
WINDOW_END_MS = 1_705_987_800_000


@pytest.fixture(autouse=True)
def fresh_tallies():
    builtins.__dict__.pop(TALLY_NAME, None)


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


def test_pickup_message_becomes_a_zone_paired_with_the_pickup_row() -> None:
    (row,) = ParsePickup().process_element(pickup_message(1_705_986_960_000), None)

    assert row[KEY] == 161
    assert tuple(row[PICKUP]) == (161, 1_705_986_960_000, "taxi:1", 10_000, 20_000, 1)


def test_control_message_becomes_a_row_outside_every_zone() -> None:
    message = json.dumps(
        {
            "record_type": "control",
            "event_id": "control:advance-watermark",
            "event_time_ms": 1_706_072_400_000,
        }
    )

    (row,) = ParsePickup().process_element(message, None)

    assert row[KEY] == CONTROL_ZONE
    assert tuple(row[PICKUP]) == (
        CONTROL_ZONE,
        1_706_072_400_000,
        "control:advance-watermark",
        0,
        0,
        -1,
    )


def test_event_time_is_read_from_the_pickup_row() -> None:
    (row,) = ParsePickup().process_element(pickup_message(1_705_986_960_000), None)

    assert PickupEventTime().extract_timestamp(row, 0) == 1_705_986_960_000


def test_keyed_row_type_is_a_new_object_each_time() -> None:
    # Each type must be new: once handed to Flink's Java side it cannot be
    # serialized to the workers.
    assert keyed_pickup_row_type() is not keyed_pickup_row_type()


def test_pickup_row_type_is_a_new_object_each_time() -> None:
    assert pickup_row_type() is not pickup_row_type()


def test_window_result_carries_counts_clock_readings_and_late_event_tallies() -> None:
    tallies = late_event_tallies()
    tallies["absorbed_in_open_window"] = 3
    tallies["found_window_published"] = 2
    tallies["caused_by_late_event"] = 1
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
        "late_events_absorbed_total": 3,
        "late_events_published_total": 2,
        "caused_by_late_event": 1,
    }
    # The mark belongs to this result alone.
    assert tallies["caused_by_late_event"] == 0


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


def test_topic_names_and_group_default_to_the_input_topic() -> None:
    args = parse_args(["--input-topic", "replay-1", "--watermark-bound-ms", "30000"])

    assert args.results_topic == "replay-1-results"
    assert args.late_topic == "replay-1-late"
    assert args.group_id == "flink-replay-1"
    assert args.allowed_lateness_ms == 0
    assert args.bundle_size == 100


def test_the_job_graph_is_built_without_a_running_cluster() -> None:
    args = parse_args(["--input-topic", "replay-1", "--watermark-bound-ms", "30000"])

    build_job(args)


class FakeTriggerContext:
    def __init__(self, watermark_ms: int) -> None:
        self._watermark_ms = watermark_ms
        self.registered_timers: list[int] = []

    def get_current_watermark(self) -> int:
        return self._watermark_ms

    def register_event_time_timer(self, time: int) -> None:
        self.registered_timers.append(time)


WINDOW = TimeWindow(WINDOW_START_MS, WINDOW_END_MS)
# A quarter past five; the window runs from five to half past five.
EVENT_TIME_MS = WINDOW_START_MS + 90_000


def count(timestamp_ms: int, watermark_ms: int) -> TriggerResult:
    context = FakeTriggerContext(watermark_ms)
    return CountLateEvents().on_element(None, timestamp_ms, WINDOW, context)


def test_an_event_behind_the_watermark_is_counted_while_its_window_is_open() -> None:
    # 05:16:30 is behind the watermark 05:20, and the window stays open.
    result = count(EVENT_TIME_MS, watermark_ms=WINDOW_START_MS + 300_000)

    assert result == TriggerResult.CONTINUE
    assert late_event_tallies() == {
        "absorbed_in_open_window": 1,
        "found_window_published": 0,
        "caused_by_late_event": 0,
    }


def test_a_late_event_finding_its_window_published_fires_it() -> None:
    # The window ends at 05:29:59.999 at the latest, so the watermark has passed it.
    result = count(EVENT_TIME_MS, watermark_ms=WINDOW_END_MS + 29_999)

    assert result == TriggerResult.FIRE
    assert late_event_tallies() == {
        "absorbed_in_open_window": 0,
        "found_window_published": 1,
        "caused_by_late_event": 1,
    }


def test_an_event_ahead_of_the_watermark_is_not_counted_as_late() -> None:
    # 05:29:59.999 equals the watermark; only an event behind it is late.
    result = count(WINDOW_END_MS - 1, watermark_ms=WINDOW_END_MS - 1)

    assert result == TriggerResult.FIRE
    assert late_event_tallies() == {
        "absorbed_in_open_window": 0,
        "found_window_published": 0,
        "caused_by_late_event": 0,
    }
