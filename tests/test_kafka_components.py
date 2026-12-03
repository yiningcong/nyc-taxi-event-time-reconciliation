from __future__ import annotations

import io
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pytest

from replay.kafka.config import ReplayConfig
from replay.kafka.control_event import build_control_event
from replay.kafka.metrics import DeliveryRecorder
from replay.kafka.plan import validate_replay_plan_frame
from replay.kafka.scheduler import ReplayClock
from replay.kafka.serialization import build_event_payload, serialize_event


def valid_plan_frame() -> tuple[pd.DataFrame, dict[str, object]]:
    plan = pd.DataFrame(
        {
            "replay_sequence": [1, 2],
            "event_id": ["taxi:1", "taxi:2"],
            "source_row_number": [1, 2],
            "event_time_utc": pd.to_datetime(
                ["2024-01-23T05:00:00Z", "2024-01-23T05:00:01Z"], utc=True
            ),
            "pickup_location_id": [100, 100],
            "artificial_delay_ms": [0, 10_000],
            "scheduled_arrival_offset_ms": [0, 11_000],
        }
    )
    manifest: dict[str, object] = {
        "schema_version": 2,
        "schedule_time_unit": "milliseconds",
        "replay_speedup_factor": 60.0,
        "event_count": 2,
        "scheduled_duration_simulated_ms": 11_000,
        "delayed_event_count": 1,
        "delay_min_ms": 10_000,
        "delay_max_ms": 10_000,
        "configured_delay_min_ms": 10_000,
        "configured_delay_max_ms": 120_000,
    }
    return plan, manifest


def test_validate_replay_plan_rejects_old_schema() -> None:
    plan, manifest = valid_plan_frame()
    manifest["schema_version"] = 1
    with pytest.raises(ValueError, match="Regenerate the schedule"):
        validate_replay_plan_frame(plan, manifest)


def test_validate_replay_plan_checks_time_unit_and_duration() -> None:
    plan, manifest = valid_plan_frame()
    checked = validate_replay_plan_frame(plan, manifest)
    assert checked["scheduled_arrival_offset_ms"].tolist() == [0, 11_000]

    manifest["scheduled_duration_simulated_ms"] = 11_000_000
    with pytest.raises(ValueError, match="duration"):
        validate_replay_plan_frame(plan, manifest)


def test_replay_config_restricts_no_wait_to_smoke_tests() -> None:
    with pytest.raises(ValueError, match="limit <= 1000"):
        ReplayConfig(
            schedule_path=Path("schedule.parquet"),
            manifest_path=Path("schedule.json"),
            topic="taxi-test",
            no_wait=True,
        )


def test_replay_clock_converts_milliseconds_to_accelerated_seconds() -> None:
    clock = ReplayClock(speedup_factor=60.0, no_wait=True)
    assert clock.wall_offset_seconds(86_400_000) == pytest.approx(1_440.0)


def test_event_payload_preserves_event_time_and_serializes_zone_key() -> None:
    timestamp = pd.Timestamp("2024-01-23T05:00:00.123456Z")
    row = {
        "scheduled_arrival_offset_ms": 15_000,
        "event_time_utc": timestamp,
        "event_id": "taxi:10",
        "source_row_number": 10,
        "pickup_location_id": 161,
        "artificial_delay_ms": 15_000,
        "replay_sequence": 1,
    }
    manifest = {
        "schedule_id": "s1_rep01",
        "scenario": "S1",
        "repetition": 1,
        "replay_speedup_factor": 60.0,
    }
    start = datetime(2026, 11, 30, 12, 0, tzinfo=timezone.utc)
    payload = build_event_payload(
        row,
        manifest,
        replay_start_utc=start,
        producer_send_time_utc=start,
    )

    assert payload["event_time_utc"] == "2024-01-23T05:00:00.123456Z"
    assert payload["event_time_ms"] == 1_705_986_000_123
    assert payload["scheduled_arrival_time_utc"] == "2026-11-30T12:00:00.250Z"

    key, value = serialize_event(payload)
    assert key == b"161"
    assert b'"event_id":"taxi:10"' in value


def test_delivery_recorder_captures_successful_log_append_time() -> None:
    class FakeMessage:
        def timestamp(self) -> tuple[int, int]:
            return 2, 1_795_000_000_000

        def partition(self) -> int:
            return 0

        def offset(self) -> int:
            return 12

    output = io.StringIO()
    recorder = DeliveryRecorder(output)
    recorder.on_delivery(
        None,
        FakeMessage(),
        context={"event_id": "taxi:1", "replay_sequence": 1},
    )

    assert recorder.stats.delivered == 1
    assert recorder.stats.failed == 0
    assert recorder.stats.timestamp_types == {2}
    assert not recorder.stats.has_contiguous_single_partition_offsets(1)
    assert "LOG_APPEND_TIME" in output.getvalue()


def test_delivery_stats_validate_single_partition_contiguous_offsets() -> None:
    from replay.kafka.metrics import DeliveryStats

    stats = DeliveryStats(partition_offsets=[(0, 0), (0, 1), (0, 2)])
    assert stats.has_contiguous_single_partition_offsets(3)

    wrong_partition = DeliveryStats(partition_offsets=[(0, 0), (1, 1)])
    assert not wrong_partition.has_contiguous_single_partition_offsets(2)

    missing_offset = DeliveryStats(partition_offsets=[(0, 0), (0, 2)])
    assert not missing_offset.has_contiguous_single_partition_offsets(2)


def test_publish_events_retries_full_queue_and_records_delivery() -> None:
    from replay.kafka.metrics import DeliveryRecorder
    from replay.kafka.producer import _publish_events

    class FakeMessage:
        def __init__(self, offset: int) -> None:
            self._offset = offset

        def timestamp(self) -> tuple[int, int]:
            return 2, 1_795_000_000_000 + self._offset

        def partition(self) -> int:
            return 0

        def offset(self) -> int:
            return self._offset

    class FakeProducer:
        def __init__(self) -> None:
            self.queue = []
            self.calls = 0
            self.poll_calls = 0

        def produce(self, **kwargs: object) -> None:
            self.calls += 1
            if self.calls == 1:
                raise BufferError("queue is full")
            self.queue.append(kwargs)

        def poll(self, timeout: float) -> None:
            self.poll_calls += 1
            if self.queue:
                item = self.queue.pop(0)
                callback = item["callback"]
                callback(None, FakeMessage(self.calls - 2))

        def flush(self, timeout: float) -> int:
            while self.queue:
                self.poll(0)
            return 0

    plan, _ = valid_plan_frame()
    # Add original source fields that the event envelope requires.
    plan["event_time_utc"] = pd.to_datetime(
        ["2024-01-23T05:00:00Z", "2024-01-23T05:00:01Z"], utc=True
    )
    manifest = {
        "schedule_id": "s1_rep01",
        "scenario": "S1",
        "repetition": 1,
        "replay_speedup_factor": 60.0,
        "scheduled_duration_simulated_ms": 11_000,
    }
    config = ReplayConfig(
        schedule_path=Path("schedule.parquet"),
        manifest_path=Path("schedule.json"),
        topic="taxi-unit-test",
        limit=2,
        no_wait=True,
    )
    producer = FakeProducer()
    metrics_file = io.StringIO()
    recorder = DeliveryRecorder(metrics_file)
    replay_start = datetime(2026, 11, 30, 12, 0, tzinfo=timezone.utc)

    pending = _publish_events(
        plan,
        manifest,
        config,
        producer,
        recorder,
        replay_start_utc=replay_start,
        replay_start_monotonic=0.0,
    )

    assert pending == 0
    assert producer.calls == 3  # one rejected enqueue plus two accepted events
    assert producer.poll_calls >= 2
    assert recorder.stats.delivered == 2
    assert recorder.stats.failed == 0
    assert recorder.stats.has_contiguous_single_partition_offsets(2)


def test_replay_config_limits_no_wait_mode_to_small_smoke_tests() -> None:
    with pytest.raises(ValueError, match="limit <= 1000"):
        ReplayConfig(
            schedule_path=Path("schedule.parquet"),
            manifest_path=Path("schedule.json"),
            topic="taxi-test",
            limit=1001,
            no_wait=True,
        )


def test_control_event_is_marked_as_control_and_keeps_its_event_time() -> None:
    event = build_control_event(1_706_140_800_000)

    assert event["record_type"] == "control"
    assert event["event_time_ms"] == 1_706_140_800_000


def test_control_event_rejects_a_negative_event_time() -> None:
    with pytest.raises(ValueError, match="negative"):
        build_control_event(-1)
