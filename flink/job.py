"""Flink job: 15-minute event-time pickup counts per taxi zone.

Reads replayed pickup events from a Kafka topic, counts them per zone and
15-minute event-time window, publishes every window result to a second topic
and sends events that arrive too late to a third. The job runs until it is
stopped with Ctrl-C or SIGTERM, or until the maximum run time has passed.

Run it with the PyFlink environment created by scripts/setup_flink_env.sh.
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import sys
import time
from pathlib import Path
from typing import Any, Iterator, Sequence

from pyflink.common import (
    Configuration,
    Duration,
    Row,
    Time,
    TypeInformation,
    Types,
    WatermarkStrategy,
)
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import RuntimeExecutionMode, StreamExecutionEnvironment
from pyflink.datastream.connectors.base import DeliveryGuarantee
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetsInitializer,
    KafkaRecordSerializationSchema,
    KafkaSink,
    KafkaSource,
)
from pyflink.datastream.functions import ProcessFunction, ProcessWindowFunction
from pyflink.datastream.output_tag import OutputTag
from pyflink.datastream.window import TumblingEventTimeWindows

WINDOW_MINUTES = 15
# A control message exists only to advance the watermark and is dropped afterwards.
CONTROL_ZONE = -1

ZONE, EVENT_TIME_MS, EVENT_ID, DELAY_MS, ARRIVAL_OFFSET_MS, SEQUENCE = range(6)


def pickup_row_type() -> TypeInformation:
    """Build the type of a pickup row as a new object each time."""
    return Types.ROW_NAMED(
        field_names=[
            "pickup_location_id",
            "event_time_ms",
            "event_id",
            "artificial_delay_ms",
            "scheduled_arrival_offset_ms",
            "replay_sequence",
        ],
        field_types=[
            Types.INT(),
            Types.LONG(),
            Types.STRING(),
            Types.INT(),
            Types.LONG(),
            Types.LONG(),
        ],
    )


PICKUP_TYPE = pickup_row_type()

RESULT_TYPE: TypeInformation = Types.ROW_NAMED(
    field_names=[
        "pickup_location_id",
        "window_start_ms",
        "window_end_ms",
        "pickup_count",
        "emitted_at_ms",
        "watermark_ms",
    ],
    field_types=[
        Types.INT(),
        Types.LONG(),
        Types.LONG(),
        Types.LONG(),
        Types.LONG(),
        Types.LONG(),
    ],
)


class PickupEventTime(TimestampAssigner):
    """Read the event time out of a pickup row."""

    def extract_timestamp(self, value: Any, record_timestamp: int) -> int:
        return value[EVENT_TIME_MS]


class ParsePickup(ProcessFunction):
    """Turn one JSON message into a pickup row.

    A control message is emitted with zone -1 so that its event time reaches
    the watermark logic.
    """

    def process_element(self, value: str, ctx: Any) -> Iterator[Row]:
        message = json.loads(value)
        is_control = message.get("record_type") == "control"
        yield Row(
            CONTROL_ZONE if is_control else int(message["pickup_location_id"]),
            int(message["event_time_ms"]),
            str(message["event_id"]),
            0 if is_control else int(message["artificial_delay_ms"]),
            0 if is_control else int(message["scheduled_arrival_offset_ms"]),
            -1 if is_control else int(message["replay_sequence"]),
        )


class CountPickups(ProcessWindowFunction):
    """Emit one result each time a zone-window is evaluated."""

    def process(self, key: int, context: Any, elements: Any) -> list[Row]:
        window = context.window()
        return [
            Row(
                key,
                window.start,
                window.end,
                sum(1 for _ in elements),
                context.current_processing_time(),
                context.current_watermark(),
            )
        ]


def result_to_json(row: Sequence[Any]) -> str:
    return json.dumps(
        {
            "pickup_location_id": row[0],
            "window_start_ms": row[1],
            "window_end_ms": row[2],
            "pickup_count": row[3],
            "emitted_at_ms": row[4],
            "watermark_ms": row[5],
        },
        separators=(",", ":"),
    )


def pickup_to_json(row: Sequence[Any]) -> str:
    return json.dumps(
        {
            "pickup_location_id": row[ZONE],
            "event_time_ms": row[EVENT_TIME_MS],
            "event_id": row[EVENT_ID],
            "artificial_delay_ms": row[DELAY_MS],
            "scheduled_arrival_offset_ms": row[ARRIVAL_OFFSET_MS],
            "replay_sequence": row[SEQUENCE],
        },
        separators=(",", ":"),
    )


def build_kafka_sink(bootstrap_servers: str, topic: str) -> KafkaSink:
    serializer = (
        KafkaRecordSerializationSchema.builder()
        .set_topic(topic)
        .set_value_serialization_schema(SimpleStringSchema())
        .build()
    )
    return (
        KafkaSink.builder()
        .set_bootstrap_servers(bootstrap_servers)
        .set_record_serializer(serializer)
        .set_delivery_guarantee(DeliveryGuarantee.NONE)
        .build()
    )


def build_job(args: argparse.Namespace) -> StreamExecutionEnvironment:
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_runtime_mode(RuntimeExecutionMode.STREAMING)
    env.set_parallelism(1)
    # Flink starts its Python workers with a command named "python", which
    # does not exist on macOS, so point it at the interpreter running this job.
    env.set_python_executable(sys.executable)
    # At a 60x replay the watermark interval is how long an event can arrive
    # late without Flink noticing.
    env.get_config().set_auto_watermark_interval(args.watermark_interval_ms)

    config = Configuration()
    # Python steps pass records on in batches; a short wait keeps events
    # close to the arrival times of the replay.
    config.set_string("python.fn-execution.bundle.time", str(args.bundle_time_ms))
    config.set_string("python.fn-execution.bundle.size", str(args.bundle_size))
    env.configure(config)

    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(args.bootstrap_servers)
        .set_topics(args.input_topic)
        .set_group_id(args.group_id)
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )
    strategy = WatermarkStrategy.for_bounded_out_of_orderness(
        Duration.of_millis(args.watermark_bound_ms)
    ).with_timestamp_assigner(PickupEventTime())
    # The tag is serialized to the workers, and a type already handed to Flink's
    # Java side holds references that cannot be serialized.
    late_tag = OutputTag("late-pickups", pickup_row_type())

    results = (
        env.from_source(source, WatermarkStrategy.no_watermarks(), "replayed-pickups")
        .process(ParsePickup(), output_type=PICKUP_TYPE)
        .name("parse-pickups")
        .assign_timestamps_and_watermarks(strategy)
        .filter(lambda row: row[ZONE] != CONTROL_ZONE)
        .key_by(lambda row: row[ZONE], Types.INT())
        .window(TumblingEventTimeWindows.of(Time.minutes(WINDOW_MINUTES)))
        .allowed_lateness(args.allowed_lateness_ms)
        .side_output_late_data(late_tag)
        .process(CountPickups(), output_type=RESULT_TYPE)
    )

    results.map(result_to_json, output_type=Types.STRING()).sink_to(
        build_kafka_sink(args.bootstrap_servers, args.results_topic)
    )
    results.get_side_output(late_tag).map(
        pickup_to_json, output_type=Types.STRING()
    ).sink_to(build_kafka_sink(args.bootstrap_servers, args.late_topic))
    return env


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-topic", required=True)
    parser.add_argument(
        "--results-topic",
        help="Topic for window results (default: <input-topic>-results).",
    )
    parser.add_argument(
        "--late-topic",
        help="Topic for events that arrived too late (default: <input-topic>-late).",
    )
    parser.add_argument("--bootstrap-servers", default="127.0.0.1:9092")
    parser.add_argument(
        "--group-id",
        help="Kafka consumer group; defaults to a name derived from the input topic.",
    )
    parser.add_argument("--watermark-bound-ms", type=int, required=True)
    parser.add_argument("--allowed-lateness-ms", type=int, default=0)
    parser.add_argument("--watermark-interval-ms", type=int, default=10)
    parser.add_argument("--bundle-time-ms", type=int, default=10)
    parser.add_argument("--bundle-size", type=int, default=100)
    parser.add_argument("--max-runtime-seconds", type=int, default=1800)
    parser.add_argument(
        "--run-for-seconds",
        type=int,
        help="Stop the job cleanly after this many seconds; meant for smoke tests.",
    )
    parser.add_argument(
        "--log-dir",
        type=Path,
        default=Path(__file__).resolve().parents[1] / "results" / "logs" / "flink",
        help="Where Flink writes its own log file (default: results/logs/flink).",
    )
    parser.add_argument(
        "--plan-only",
        action="store_true",
        help="Build the job, print its execution plan and exit without running it.",
    )
    args = parser.parse_args(argv)
    if args.results_topic is None:
        args.results_topic = f"{args.input_topic}-results"
    if args.late_topic is None:
        args.late_topic = f"{args.input_topic}-late"
    if args.group_id is None:
        args.group_id = f"flink-{args.input_topic}"
    return args


def run(args: argparse.Namespace) -> int:
    args.log_dir.mkdir(parents=True, exist_ok=True)
    # Flink's Java side writes its log file to this directory when it starts.
    os.environ["FLINK_LOG_DIR"] = str(args.log_dir.resolve())

    env = build_job(args)
    if args.plan_only:
        print(env.get_execution_plan())
        return 0

    job = env.execute_async("taxi-zone-window-counts")
    outcome = job.get_job_execution_result()
    print(
        f"Job {job.get_job_id()} submitted; Flink log directory: {args.log_dir}",
        flush=True,
    )

    stop_requested = False

    def request_stop(signum: int, frame: Any) -> None:
        nonlocal stop_requested
        stop_requested = True

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)

    run_for = args.run_for_seconds or args.max_runtime_seconds
    deadline = time.monotonic() + run_for
    exit_code = 0
    job_ended = False
    try:
        while not stop_requested and time.monotonic() < deadline:
            if outcome.done():
                # The job only ends on its own when it has failed.
                print("Job ended on its own. Start of the failure report:", flush=True)
                print(str(outcome.exception())[:1500], flush=True)
                job_ended = True
                exit_code = 1
                break
            time.sleep(0.5)
        else:
            if not stop_requested and args.run_for_seconds is None:
                print(
                    f"Maximum run time of {args.max_runtime_seconds}s reached",
                    flush=True,
                )
                exit_code = 1
    finally:
        # Also runs if the loop fails, so the job never outlives this process.
        if not job_ended:
            job.cancel().result()
        print("Job cancelled", flush=True)
    return exit_code


if __name__ == "__main__":
    sys.exit(run(parse_args()))
