"""Terminal control event that advances the Flink watermark past the last window."""

from __future__ import annotations

import argparse
import json
import logging
from typing import Any, Sequence

LOGGER = logging.getLogger(__name__)

CONTROL_RECORD_TYPE = "control"
CONTROL_EVENT_ID = "control:advance-watermark"


def build_control_event(event_time_ms: int) -> dict[str, Any]:
    """Create the message Flink uses only to advance its watermark."""
    if event_time_ms < 0:
        raise ValueError("event_time_ms must not be negative")
    return {
        "schema_version": 1,
        "record_type": CONTROL_RECORD_TYPE,
        "event_id": CONTROL_EVENT_ID,
        "event_time_ms": int(event_time_ms),
    }


def publish_control_event(
    bootstrap_servers: str,
    topic: str,
    event_time_ms: int,
) -> dict[str, Any]:
    """Publish one control event and wait until the broker acknowledges it."""
    try:
        from confluent_kafka import Producer
    except ImportError as exc:  # pragma: no cover - depends on environment
        raise RuntimeError(
            "Kafka support is not installed. Run `poetry install --with kafka`."
        ) from exc

    payload = build_control_event(event_time_ms)
    value = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode(
        "utf-8"
    )
    producer = Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "client.id": "taxi-replay-control",
            "acks": "all",
            "linger.ms": 0,
        }
    )
    outcome: dict[str, Any] = {}

    def on_delivery(error: Any, message: Any) -> None:
        outcome["error"] = None if error is None else str(error)
        if message is not None:
            outcome["partition"] = message.partition()
            outcome["offset"] = message.offset()

    producer.produce(topic=topic, partition=0, value=value, callback=on_delivery)
    pending = int(producer.flush(120))
    if pending != 0 or outcome.get("error"):
        raise RuntimeError(f"Control event was not acknowledged by Kafka: {outcome}")

    LOGGER.info("Control event acknowledged: %s", outcome)
    return {**payload, "topic": topic, **outcome}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Publish the terminal control event that closes all Flink windows."
    )
    parser.add_argument("--topic", required=True)
    parser.add_argument(
        "--event-time-ms",
        type=int,
        required=True,
        help=(
            "Event time of the control event. Choose it later than the last window "
            "end plus the watermark bound and the allowed lateness."
        ),
    )
    parser.add_argument(
        "--bootstrap-servers",
        default="127.0.0.1:9092",
        help="Kafka bootstrap address (default: %(default)s).",
    )
    parser.add_argument(
        "--log-level",
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        default="INFO",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    receipt = publish_control_event(
        args.bootstrap_servers, args.topic, args.event_time_ms
    )
    print(json.dumps(receipt, indent=2))
