"""End-to-end check of the Flink job against the local Kafka broker."""

from __future__ import annotations

import json
import time
import uuid
from pathlib import Path
from typing import Sequence

import pytest

from experiments.flink_job import FLINK_PYTHON, FlinkJob
from replay.kafka.consumer import read_topic_to_end, topic_size
from replay.kafka.control_event import build_control_event
from replay.kafka.topics import create_topic, delete_topic

pytestmark = pytest.mark.integration

BOOTSTRAP_SERVERS = "127.0.0.1:9092"
WATERMARK_BOUND_MS = 30_000
ZONE = 7
# 05:00:00 UTC on the replayed day; the first window starts fifteen minutes later.
DAY_START_MS = 1_705_986_000_000
MINUTE_MS = 60_000


def window(start_minute: int) -> tuple[int, int]:
    start_ms = DAY_START_MS + start_minute * MINUTE_MS
    return start_ms, start_ms + 15 * MINUTE_MS


FIRST_WINDOW = window(15)
SECOND_WINDOW = window(30)


def pickup(event_id: str, minute: int, second: int, sequence: int) -> bytes:
    return json.dumps(
        {
            "schema_version": 1,
            "event_id": event_id,
            "pickup_location_id": ZONE,
            "event_time_ms": DAY_START_MS + (minute * 60 + second) * 1000,
            "artificial_delay_ms": 0,
            "scheduled_arrival_offset_ms": 0,
            "replay_sequence": sequence,
        }
    ).encode("utf-8")


# Sent in this order, a second apart. t2 publishes the first window, t3 belongs
# to that already-published window, and t5 arrives after the control message.
MESSAGES = [
    pickup("t1", 16, 0, 1),
    pickup("t2", 31, 0, 2),
    pickup("t3", 16, 30, 3),
    pickup("t4", 40, 0, 4),
    json.dumps(build_control_event(DAY_START_MS + 86_400_000)).encode("utf-8"),
    pickup("t5", 17, 0, 5),
]


def publish_slowly(topic: str, messages: Sequence[bytes]) -> None:
    """Publish messages one by one, so that Flink sees them arrive in turn."""
    confluent_kafka = pytest.importorskip("confluent_kafka")
    producer = confluent_kafka.Producer(
        {"bootstrap.servers": BOOTSTRAP_SERVERS, "acks": "all", "linger.ms": 0}
    )
    for value in messages:
        producer.produce(topic=topic, value=value)
        producer.flush(10)
        time.sleep(1)


def wait_for_output(
    job: FlinkJob, expected_counts: tuple[int, int, int], timeout_seconds: float = 30.0
) -> None:
    """Wait until each output topic holds at least its expected messages."""
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        sizes = tuple(
            topic_size(BOOTSTRAP_SERVERS, topic) for topic in job.output_topics
        )
        if all(size >= want for size, want in zip(sizes, expected_counts)):
            return
        time.sleep(0.5)
    raise TimeoutError("The Flink job did not produce the expected output in time")


@pytest.mark.parametrize(
    ("allowed_lateness_ms", "expected_results", "expected_late"),
    [
        (0, [(FIRST_WINDOW, 1), (SECOND_WINDOW, 2)], ["t3", "t5"]),
        (300_000, [(FIRST_WINDOW, 1), (FIRST_WINDOW, 2), (SECOND_WINDOW, 2)], ["t5"]),
    ],
)
def test_late_events_are_corrected_or_sent_sideways(
    tmp_path: Path,
    allowed_lateness_ms: int,
    expected_results: list[tuple[tuple[int, int], int]],
    expected_late: list[str],
) -> None:
    if not FLINK_PYTHON.exists():
        pytest.skip("The Flink environment is missing; run scripts/setup_flink_env.sh")

    input_topic = f"test-lateness-{allowed_lateness_ms}-{uuid.uuid4().hex[:8]}"
    create_topic(BOOTSTRAP_SERVERS, input_topic)
    job = FlinkJob(
        input_topic=input_topic,
        watermark_bound_ms=WATERMARK_BOUND_MS,
        allowed_lateness_ms=allowed_lateness_ms,
        log_dir=tmp_path / "flink",
    )
    try:
        job.start()
        job.wait_until_reading()
        publish_slowly(input_topic, MESSAGES)
        wait_for_output(job, (len(expected_results), len(expected_late)))
        job.stop()
        results = [
            json.loads(value)
            for value in read_topic_to_end(BOOTSTRAP_SERVERS, job.results_topic)
        ]
        late = [
            json.loads(value)["event_id"]
            for value in read_topic_to_end(BOOTSTRAP_SERVERS, job.late_topic)
        ]
    finally:
        job.stop()
        for topic in (input_topic, *job.output_topics):
            delete_topic(BOOTSTRAP_SERVERS, topic)

    published = [
        (result["window_start_ms"], result["window_end_ms"], result["pickup_count"])
        for result in results
    ]
    assert published == [
        (start, end, count) for (start, end), count in expected_results
    ]
    assert late == expected_late
    # The first window is published when t2 arrives, before the control message.
    t2_watermark_ms = DAY_START_MS + 31 * MINUTE_MS - WATERMARK_BOUND_MS - 1
    assert results[0]["watermark_ms"] == t2_watermark_ms
    # Every result carries the count of late events the window has accepted so
    # far, so the last one holds the final count. With allowed lateness t3 finds
    # the first window published and is counted; without it Flink leaves t3 and
    # t5 out before they reach a window. t3's correction is published as it
    # arrives, before the second window closes.
    assert results[-1]["late_events_absorbed_total"] == 0
    expected_late_inside = 1 if allowed_lateness_ms else 0
    assert results[-1]["late_events_published_total"] == expected_late_inside
    assert [result["caused_by_late_event"] for result in results] == (
        [0, 1, 0] if allowed_lateness_ms else [0, 0]
    )
