"""Orchestration for publishing a validated replay plan to Kafka."""

from __future__ import annotations

import logging
import time
from datetime import datetime, timezone
from functools import partial
from pathlib import Path
from typing import Any

import pandas as pd

from replay.common.files import write_json_atomic
from replay.kafka.admin import check_topic_is_ready
from replay.kafka.config import ReplayConfig
from replay.kafka.metrics import LOG_APPEND_TIME_CODE, DeliveryRecorder
from replay.kafka.plan import LoadedReplayPlan, load_replay_plan
from replay.kafka.scheduler import ReplayClock
from replay.kafka.serialization import build_event_payload, serialize_event

LOGGER = logging.getLogger(__name__)


def _output_paths(config: ReplayConfig, schedule_id: str) -> tuple[Path, Path]:
    """Return unique metrics and run-manifest paths for the requested topic."""
    config.metrics_dir.mkdir(parents=True, exist_ok=True)
    metrics_path = config.metrics_dir / f"{schedule_id}_{config.topic}_delivery.csv"
    manifest_path = metrics_path.with_suffix(".json")
    if metrics_path.exists() or manifest_path.exists():
        raise FileExistsError(
            "Replay output already exists. Use a fresh topic or metrics directory: "
            f"{metrics_path}"
        )
    return metrics_path, manifest_path


def _create_producer(bootstrap_servers: str, schedule_id: str) -> Any:
    """Construct the Confluent producer with reliable delivery defaults."""
    try:
        from confluent_kafka import Producer
    except ImportError as exc:  # pragma: no cover - depends on environment
        raise RuntimeError(
            "Kafka support is not installed. Run `poetry install --with kafka`."
        ) from exc

    return Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "client.id": f"taxi-replay-{schedule_id}",
            "acks": "all",
            "enable.idempotence": True,
            "max.in.flight.requests.per.connection": 5,
            "linger.ms": 0,
            "message.timeout.ms": 120_000,
        }
    )


def _event_context(
    payload: dict[str, Any],
) -> dict[str, Any]:
    """Select fields persisted alongside a Kafka delivery report."""
    fields = (
        "event_id",
        "replay_sequence",
        "pickup_location_id",
        "artificial_delay_ms",
        "scheduled_arrival_offset_ms",
        "scheduled_arrival_time_utc",
        "producer_send_time_utc",
    )
    return {field: payload[field] for field in fields}


def _enqueue_message(
    producer: Any,
    *,
    topic: str,
    key: bytes,
    value: bytes,
    callback: Any,
    poll_interval_seconds: float,
) -> None:
    """Queue a message, polling to free space when the local queue is full."""
    while True:
        try:
            producer.produce(
                topic=topic,
                partition=0,
                key=key,
                value=value,
                callback=callback,
            )
            return
        except BufferError:
            producer.poll(poll_interval_seconds)


def _publish_events(
    plan: pd.DataFrame,
    manifest: dict[str, Any],
    config: ReplayConfig,
    producer: Any,
    recorder: DeliveryRecorder,
    *,
    replay_start_utc: datetime,
    replay_start_monotonic: float,
) -> int:
    """Publish events in schedule order and return pending count after flush."""
    speedup = float(manifest["replay_speedup_factor"])
    clock = ReplayClock(
        speedup_factor=speedup,
        no_wait=config.no_wait,
        poll_interval_seconds=config.poll_interval_seconds,
        start_monotonic=replay_start_monotonic,
    )

    total = len(plan)
    for sent_count, row in enumerate(plan.itertuples(index=False), start=1):
        offset_ms = int(row.scheduled_arrival_offset_ms)
        clock.wait_for_offset(offset_ms, producer.poll)

        send_time = datetime.now(timezone.utc)
        payload = build_event_payload(
            row._asdict(),
            manifest,
            replay_start_utc=replay_start_utc,
            producer_send_time_utc=send_time,
        )
        key, value = serialize_event(payload)
        callback = partial(
            recorder.on_delivery,
            context=_event_context(payload),
        )
        _enqueue_message(
            producer,
            topic=config.topic,
            key=key,
            value=value,
            callback=callback,
            poll_interval_seconds=config.poll_interval_seconds,
        )
        producer.poll(0)

        if sent_count % config.progress_interval == 0 or sent_count == total:
            LOGGER.info(
                "Queued %s/%s events; delivery confirmations=%s",
                sent_count,
                total,
                recorder.stats.delivered,
            )

    pending = producer.flush(config.flush_timeout_seconds)
    return int(pending)


def _build_run_manifest(
    *,
    loaded_plan: LoadedReplayPlan,
    config: ReplayConfig,
    metrics_path: Path,
    replay_start_utc: datetime,
    replay_end_utc: datetime,
    elapsed_wall_seconds: float,
    pending: int,
    recorder: DeliveryRecorder,
    selected_event_count: int,
    selected_duration_ms: int,
    broker_metadata: dict[str, str],
) -> dict[str, Any]:
    """Create a self-describing run manifest after the producer is flushed."""
    stats = recorder.stats
    timestamp_codes = sorted(stats.timestamp_types)
    all_delivered = (
        pending == 0
        and stats.failed == 0
        and stats.delivered == selected_event_count
    )
    broker_timestamps_valid = timestamp_codes == [LOG_APPEND_TIME_CODE]
    partition_offsets_valid = stats.has_contiguous_single_partition_offsets(
        selected_event_count
    )
    status = (
        "completed"
        if all_delivered and broker_timestamps_valid and partition_offsets_valid
        else "failed_validation"
    )

    full_duration_ms = int(loaded_plan.manifest["scheduled_duration_simulated_ms"])
    speedup = float(loaded_plan.manifest["replay_speedup_factor"])
    full_schedule_wall_seconds = full_duration_ms / 1000 / speedup
    selected_schedule_wall_seconds = selected_duration_ms / 1000 / speedup

    return {
        "schema_version": 2,
        "status": status,
        "schedule_id": loaded_plan.manifest["schedule_id"],
        "schedule_schema_version": loaded_plan.manifest["schema_version"],
        "scenario": loaded_plan.manifest["scenario"],
        "repetition": loaded_plan.manifest["repetition"],
        "topic": config.topic,
        "bootstrap_servers": config.bootstrap_servers,
        "broker_metadata": broker_metadata,
        "replay_speedup_factor": speedup,
        "timing_mode": "no_wait_smoke_test" if config.no_wait else "scheduled_replay",
        "partial_run": selected_event_count < int(loaded_plan.manifest["event_count"]),
        "planned_event_count": selected_event_count,
        "delivered_count": stats.delivered,
        "failed_count": stats.failed,
        "pending_after_flush": pending,
        "kafka_timestamp_type_codes": timestamp_codes,
        "kafka_timestamp_types": stats.timestamp_type_names,
        "partition_offsets_valid": partition_offsets_valid,
        "full_schedule_duration_simulated_ms": full_duration_ms,
        "selected_schedule_duration_simulated_ms": selected_duration_ms,
        "full_schedule_expected_wall_seconds": full_schedule_wall_seconds,
        "selected_schedule_expected_wall_seconds": selected_schedule_wall_seconds,
        "replay_start_utc": replay_start_utc.isoformat(),
        "replay_end_utc": replay_end_utc.isoformat(),
        "elapsed_wall_seconds": elapsed_wall_seconds,
        "schedule_sha256": loaded_plan.sha256,
        "metrics_file": str(metrics_path),
    }


def run_replay(config: ReplayConfig) -> dict[str, Any]:
    """Validate, publish, record metrics and return the replay run manifest."""
    loaded_plan = load_replay_plan(config.schedule_path, config.manifest_path)
    events = loaded_plan.events
    if config.limit is not None:
        events = events.head(config.limit).copy()
    if events.empty:
        raise ValueError("No events selected for publication.")

    broker_metadata = check_topic_is_ready(config.bootstrap_servers, config.topic)
    metrics_path, run_manifest_path = _output_paths(
        config, str(loaded_plan.manifest["schedule_id"])
    )
    producer = _create_producer(
        config.bootstrap_servers, str(loaded_plan.manifest["schedule_id"])
    )

    # Capture wall and monotonic clocks together. Wall time is used for logs;
    # monotonic time controls the schedule and elapsed-duration measurement.
    replay_start_utc = datetime.now(timezone.utc)
    replay_start_monotonic = time.monotonic()
    replay_end_utc = replay_start_utc
    elapsed_wall_seconds = 0.0
    pending = 0
    execution_error: BaseException | None = None

    with metrics_path.open("w", newline="", encoding="utf-8") as metrics_file:
        recorder = DeliveryRecorder(metrics_file)
        try:
            pending = _publish_events(
                events,
                loaded_plan.manifest,
                config,
                producer,
                recorder,
                replay_start_utc=replay_start_utc,
                replay_start_monotonic=replay_start_monotonic,
            )
        except BaseException as exc:
            execution_error = exc
            LOGGER.exception("Replay interrupted; attempting to drain queued messages")
            try:
                pending = int(producer.flush(config.flush_timeout_seconds))
            except Exception:
                LOGGER.exception("Could not fully drain the Kafka producer")
            metrics_file.flush()
        finally:
            replay_end_utc = datetime.now(timezone.utc)
            elapsed_wall_seconds = time.monotonic() - replay_start_monotonic
            metrics_file.flush()

    run_manifest = _build_run_manifest(
        loaded_plan=loaded_plan,
        config=config,
        metrics_path=metrics_path,
        replay_start_utc=replay_start_utc,
        replay_end_utc=replay_end_utc,
        elapsed_wall_seconds=elapsed_wall_seconds,
        pending=pending,
        recorder=recorder,
        selected_event_count=len(events),
        selected_duration_ms=int(events["scheduled_arrival_offset_ms"].max()),
        broker_metadata=broker_metadata,
    )
    if execution_error is not None:
        run_manifest["status"] = "interrupted"
        run_manifest["execution_error"] = (
            f"{type(execution_error).__name__}: {execution_error}"
        )
    write_json_atomic(run_manifest_path, run_manifest)
    LOGGER.info("Replay status: %s", run_manifest["status"])
    LOGGER.info("Delivery metrics: %s", metrics_path)

    if execution_error is not None:
        raise RuntimeError(
            f"Replay was interrupted. Inspect {run_manifest_path} and {metrics_path}."
        ) from execution_error
    if run_manifest["status"] != "completed":
        raise RuntimeError(
            "Replay did not pass delivery validation. Inspect "
            f"{run_manifest_path} and {metrics_path}."
        )
    return run_manifest
