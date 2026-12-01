"""Kafka preflight checks used before a replay starts."""

from __future__ import annotations

import logging

LOGGER = logging.getLogger(__name__)


class KafkaPreflightError(RuntimeError):
    """Raised when Kafka is unavailable or a replay topic is unsafe to reuse."""


def check_topic_is_ready(
    bootstrap_servers: str,
    topic: str,
    *,
    expected_partitions: int = 1,
    timeout_seconds: float = 10.0,
) -> dict[str, str]:
    """Check broker connectivity, advertised addresses and an empty topic.

    The current research protocol requires one partition and a fresh topic per
    replay. A topic with non-zero offsets is rejected to avoid mixing runs.
    """
    try:
        from confluent_kafka import Consumer, TopicPartition
        from confluent_kafka.admin import AdminClient
    except ImportError as exc:  # pragma: no cover - depends on environment
        raise RuntimeError(
            "Kafka support is not installed. Run `poetry install --with kafka`."
        ) from exc

    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    try:
        metadata = admin.list_topics(topic=topic, timeout=timeout_seconds)
    except Exception as exc:
        raise KafkaPreflightError(
            f"Could not connect to Kafka at {bootstrap_servers}: {exc}"
        ) from exc

    brokers = {
        str(broker_id): f"{broker.host}:{broker.port}"
        for broker_id, broker in metadata.brokers.items()
    }
    if not brokers:
        raise KafkaPreflightError("Kafka returned no broker metadata.")

    topic_metadata = metadata.topics.get(topic)
    if topic_metadata is None:
        raise KafkaPreflightError(f"Kafka topic does not exist: {topic}")
    if topic_metadata.error is not None:
        raise KafkaPreflightError(
            f"Kafka returned an error for topic {topic}: {topic_metadata.error}"
        )

    partition_count = len(topic_metadata.partitions)
    if partition_count != expected_partitions:
        raise KafkaPreflightError(
            f"Topic {topic} must have {expected_partitions} partition(s); "
            f"found {partition_count}."
        )

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": f"taxi-replay-preflight-{topic}",
            "enable.auto.commit": False,
            "enable.partition.eof": False,
        }
    )
    try:
        low, high = consumer.get_watermark_offsets(
            TopicPartition(topic, 0), timeout=timeout_seconds
        )
    except Exception as exc:
        raise KafkaPreflightError(
            f"Could not read offsets for topic {topic}: {exc}"
        ) from exc
    finally:
        consumer.close()

    if low < 0 or high < 0:
        raise KafkaPreflightError(
            f"Offsets for topic {topic} were not available within "
            f"{timeout_seconds}s; retry once the topic metadata is ready."
        )
    if low != 0 or high != 0:
        raise KafkaPreflightError(
            f"Topic {topic} is not empty (low={low}, high={high}). "
            "Use a fresh topic for this replay."
        )

    LOGGER.info("Kafka is reachable; broker metadata: %s", brokers)
    LOGGER.info(
        "Topic %s exists, has %d partition and is empty",
        topic,
        partition_count,
    )
    return brokers
