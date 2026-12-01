"""Delivery metrics collection for a single Kafka replay."""

from __future__ import annotations

import csv
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Mapping, TextIO

METRIC_COLUMNS = (
    "event_id",
    "replay_sequence",
    "pickup_location_id",
    "artificial_delay_ms",
    "scheduled_arrival_offset_ms",
    "scheduled_arrival_time_utc",
    "producer_send_time_utc",
    "delivery_ack_time_utc",
    "kafka_timestamp_type",
    "kafka_timestamp_utc",
    "partition",
    "offset",
    "delivery_status",
    "delivery_error",
)

LOG_APPEND_TIME_CODE = 2

TIMESTAMP_TYPES = {
    0: "NOT_AVAILABLE",
    1: "CREATE_TIME",
    2: "LOG_APPEND_TIME",
}


def format_utc(value: datetime) -> str:
    """Format a datetime as an ISO-8601 UTC value ending in Z."""
    return value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace(
        "+00:00", "Z"
    )


@dataclass(slots=True)
class DeliveryStats:
    """Mutable totals populated by librdkafka delivery callbacks."""

    delivered: int = 0
    failed: int = 0
    timestamp_types: set[int] = field(default_factory=set)
    partition_offsets: list[tuple[int, int]] = field(default_factory=list)

    def has_contiguous_single_partition_offsets(self, expected_count: int) -> bool:
        """Return whether acknowledgements cover offsets 0..N-1 in partition 0."""
        if len(self.partition_offsets) != expected_count:
            return False
        if any(partition != 0 for partition, _ in self.partition_offsets):
            return False
        offsets = sorted(offset for _, offset in self.partition_offsets)
        return offsets == list(range(expected_count))

    @property
    def timestamp_type_names(self) -> list[str]:
        return [
            TIMESTAMP_TYPES.get(code, f"UNKNOWN_{code}")
            for code in sorted(self.timestamp_types)
        ]


class DeliveryRecorder:
    """Write delivery callback results to a CSV and maintain run counters.

    Confluent Kafka invokes callbacks when the application calls ``poll`` or
    ``flush``. The producer loop invokes those methods on one thread, so this
    recorder does not need its own thread or a concurrent CSV writer.
    """

    def __init__(self, file: TextIO) -> None:
        self._writer = csv.DictWriter(file, fieldnames=METRIC_COLUMNS)
        self._writer.writeheader()
        self.stats = DeliveryStats()

    def on_delivery(
        self,
        error: Any,
        message: Any,
        *,
        context: Mapping[str, Any],
    ) -> None:
        """Record one message's broker acknowledgement or delivery error."""
        timestamp_type_name = ""
        timestamp_utc = ""
        partition: int | str = ""
        offset: int | str = ""

        if message is not None:
            timestamp_type, timestamp_ms = message.timestamp()
            self.stats.timestamp_types.add(timestamp_type)
            timestamp_type_name = TIMESTAMP_TYPES.get(
                timestamp_type, f"UNKNOWN_{timestamp_type}"
            )
            if timestamp_ms is not None and timestamp_ms >= 0:
                broker_time = datetime.fromtimestamp(
                    timestamp_ms / 1000, tz=timezone.utc
                )
                timestamp_utc = format_utc(broker_time)
            partition = message.partition()
            offset = message.offset()
            self.stats.partition_offsets.append((partition, offset))

        if error is None:
            delivery_status = "delivered"
            delivery_error = ""
            self.stats.delivered += 1
        else:
            delivery_status = "failed"
            delivery_error = str(error)
            self.stats.failed += 1

        self._writer.writerow(
            {
                **context,
                "delivery_ack_time_utc": format_utc(datetime.now(timezone.utc)),
                "kafka_timestamp_type": timestamp_type_name,
                "kafka_timestamp_utc": timestamp_utc,
                "partition": partition,
                "offset": offset,
                "delivery_status": delivery_status,
                "delivery_error": delivery_error,
            }
        )
