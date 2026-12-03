"""Reading a topic back from its beginning until the end is reached."""

from __future__ import annotations

import logging
import time
import uuid

LOGGER = logging.getLogger(__name__)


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
    try:
        from confluent_kafka import (
            OFFSET_BEGINNING,
            Consumer,
            KafkaError,
            TopicPartition,
        )
    except ImportError as exc:  # pragma: no cover - depends on environment
        raise RuntimeError(
            "Kafka support is not installed. Run `poetry install --with kafka`."
        ) from exc

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": f"taxi-reader-{uuid.uuid4().hex[:8]}",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
        }
    )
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
