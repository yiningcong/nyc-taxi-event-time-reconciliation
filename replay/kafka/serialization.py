"""Serialization of replay-plan rows into Kafka event messages."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from typing import Any, Mapping


def utc_isoformat(value: datetime) -> str:
    """Format a datetime as an ISO-8601 UTC value ending in ``Z``."""
    return (
        value.astimezone(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def _timestamp_isoformat(value: Any) -> str:
    timestamp = value.to_pydatetime() if hasattr(value, "to_pydatetime") else value
    if not isinstance(timestamp, datetime):
        raise TypeError("event_time_utc must be a datetime-like value")
    if timestamp.tzinfo is None:
        raise ValueError("event_time_utc must be timezone-aware")
    return timestamp.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def build_event_payload(
    row: Mapping[str, Any],
    manifest: Mapping[str, Any],
    *,
    replay_start_utc: datetime,
    producer_send_time_utc: datetime,
) -> dict[str, Any]:
    """Create the versioned event envelope without changing event time."""
    offset_ms = int(row["scheduled_arrival_offset_ms"])
    speedup = float(manifest["replay_speedup_factor"])
    if speedup <= 0:
        raise ValueError("Manifest replay_speedup_factor must be positive")

    scheduled_arrival_time = replay_start_utc + timedelta(
        seconds=offset_ms / 1000.0 / speedup
    )
    event_timestamp = row["event_time_utc"]
    event_time_ns = int(event_timestamp.value)

    return {
        "schema_version": 1,
        "schedule_id": str(manifest["schedule_id"]),
        "scenario": str(manifest["scenario"]),
        "repetition": int(manifest["repetition"]),
        "event_id": str(row["event_id"]),
        "source_row_number": int(row["source_row_number"]),
        "pickup_location_id": int(row["pickup_location_id"]),
        "event_time_utc": _timestamp_isoformat(event_timestamp),
        "event_time_ms": event_time_ns // 1_000_000,
        "artificial_delay_ms": int(row["artificial_delay_ms"]),
        "scheduled_arrival_offset_ms": offset_ms,
        "scheduled_arrival_time_utc": utc_isoformat(scheduled_arrival_time),
        "producer_send_time_utc": utc_isoformat(producer_send_time_utc),
        "replay_sequence": int(row["replay_sequence"]),
    }


def serialize_event(
    payload: Mapping[str, Any],
) -> tuple[bytes, bytes]:
    """Return the Kafka key and compact JSON value for one taxi pickup."""
    zone_id = int(payload["pickup_location_id"])
    key = str(zone_id).encode("utf-8")
    value = json.dumps(
        payload,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    return key, value
