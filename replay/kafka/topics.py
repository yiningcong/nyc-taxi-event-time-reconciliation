"""Creation and removal of the Kafka topics a replay needs."""

from __future__ import annotations

import logging
from typing import Any

LOGGER = logging.getLogger(__name__)

LOG_APPEND_TIME = "LogAppendTime"


def _admin_client(bootstrap_servers: str) -> Any:
    try:
        from confluent_kafka.admin import AdminClient
    except ImportError as exc:  # pragma: no cover - depends on environment
        raise RuntimeError(
            "Kafka support is not installed. Run `poetry install --with kafka`."
        ) from exc
    return AdminClient({"bootstrap.servers": bootstrap_servers})


def create_topic(
    bootstrap_servers: str, topic: str, *, timeout_seconds: float = 30.0
) -> None:
    """Create a one-partition topic that the broker stamps with its own clock."""
    try:
        from confluent_kafka.admin import NewTopic
    except ImportError as exc:  # pragma: no cover - depends on environment
        raise RuntimeError(
            "Kafka support is not installed. Run `poetry install --with kafka`."
        ) from exc

    new_topic = NewTopic(
        topic,
        num_partitions=1,
        replication_factor=1,
        config={"message.timestamp.type": LOG_APPEND_TIME},
    )
    # The client must stay alive until its request has completed.
    admin = _admin_client(bootstrap_servers)
    future = admin.create_topics([new_topic])[topic]
    future.result(timeout_seconds)
    LOGGER.info("Created topic %s", topic)


def delete_topic(
    bootstrap_servers: str, topic: str, *, timeout_seconds: float = 30.0
) -> None:
    """Delete a topic. A topic that does not exist is not an error."""
    from confluent_kafka import KafkaError, KafkaException

    # The client must stay alive until its request has completed.
    admin = _admin_client(bootstrap_servers)
    future = admin.delete_topics([topic], request_timeout=timeout_seconds)[topic]
    try:
        future.result(timeout_seconds)
    except KafkaException as exc:
        if exc.args[0].code() != KafkaError.UNKNOWN_TOPIC_OR_PARTITION:
            raise
        LOGGER.info("Topic %s does not exist; nothing to delete", topic)
