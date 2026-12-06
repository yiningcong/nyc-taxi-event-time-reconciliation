"""Reading a topic back from its beginning, and measuring how far it reaches."""

from __future__ import annotations

import logging
import time
import uuid
from typing import Any

LOGGER = logging.getLogger(__name__)


def _consumer(bootstrap_servers: str) -> Any:
    try:
        from confluent_kafka import Consumer
    except ImportError as exc:  # pragma: no cover - depends on environment
        raise RuntimeError(
            "Kafka support is not installed. Run `poetry install --with kafka`."
        ) from exc
    return Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": f"taxi-reader-{uuid.uuid4().hex[:8]}",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
        }
    )


def read_topic_to_end(
    bootstrap_servers: str,
    topic: str,
    *,
    idle_timeout_seconds: float = 5.0,
    max_timeout_seconds: float = 60.0,
) -> list[bytes]:
    """Return every message value in a one-partition topic, oldest first.

    Reading stops at the end of the partition. If that end is never reported,
    for example because the topic does not exist, reading stops after
    ``idle_timeout_seconds`` without a message and returns what was read.
    """
    from confluent_kafka import OFFSET_BEGINNING, KafkaError, TopicPartition

    consumer = _consumer(bootstrap_servers)
    values: list[bytes] = []
    started = time.monotonic()
    last_message = started
    try:
        # Reading the only partition directly avoids waiting for a consumer group.
        consumer.assign([TopicPartition(topic, 0, OFFSET_BEGINNING)])
        while time.monotonic() - started < max_timeout_seconds:
            message = consumer.poll(1.0)
            now = time.monotonic()
            if message is None:
                if now - last_message > idle_timeout_seconds:
                    break
                continue
            if message.error() is not None:
                if message.error().code() == KafkaError._PARTITION_EOF:
                    break
                LOGGER.warning("Consumer reported: %s", message.error())
                continue
            values.append(message.value())
            last_message = now
    finally:
        consumer.close()
    return values


def topic_size(
    bootstrap_servers: str, topic: str, *, timeout_seconds: float = 10.0
) -> int:
    """Return the number of messages in a one-partition topic; 0 if it is missing."""
    from confluent_kafka import TopicPartition

    consumer = _consumer(bootstrap_servers)
    try:
        low, high = consumer.get_watermark_offsets(
            TopicPartition(topic, 0), timeout=timeout_seconds
        )
    finally:
        consumer.close()
    return 0 if low < 0 or high < 0 else high - low
