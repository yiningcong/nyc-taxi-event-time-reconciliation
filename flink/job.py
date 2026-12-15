"""Flink job: 15-minute event-time pickup counts per taxi zone.

Reads replayed pickup events from a Kafka topic, counts them per zone and
15-minute event-time window, publishes every window result to a second topic,
and sends the events that arrive too late to a third. The window's own trigger
counts the late events Flink still accepts, and every result carries those
counts. The job runs until it is stopped with Ctrl-C or SIGTERM, or until the
maximum run time has passed.

Run it with the PyFlink environment created by scripts/setup_flink_env.sh.
"""

from __future__ import annotations

import argparse
import builtins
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
from pyflink.datastream import (
    KeyedStream,
    RuntimeExecutionMode,
    StreamExecutionEnvironment,
)
from pyflink.datastream.connectors.base import DeliveryGuarantee
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetsInitializer,
    KafkaRecordSerializationSchema,
    KafkaSink,
    KafkaSource,
)
from pyflink.datastream.functions import ProcessFunction, ProcessWindowFunction
from pyflink.datastream.output_tag import OutputTag
from pyflink.datastream.window import EventTimeTrigger, TumblingEventTimeWindows
from pyflink.java_gateway import get_gateway

WINDOW_MINUTES = 15
# A control message exists only to advance the watermark and is dropped afterwards.
CONTROL_ZONE = -1
TALLY_NAME = "taxi_late_event_tallies"

ZONE, EVENT_TIME_MS, EVENT_ID, DELAY_MS, ARRIVAL_OFFSET_MS, SEQUENCE = range(6)
# A stream row pairs a zone with its pickup row.
KEY, PICKUP = range(2)


def late_event_tallies() -> dict[str, int]:
    """The table in which the window's trigger counts the late events it sees.

    Flink hands the trigger and the window function to a worker process as
    separate objects, so the table is kept on the builtins of that process,
    where both find the same one. ``caused_by_late_event`` is 1 from the moment
    a late event makes the trigger fire until the window function has reported
    it in the result.
    """
    return builtins.__dict__.setdefault(
        TALLY_NAME,
        {
            "absorbed_in_open_window": 0,
            "found_window_published": 0,
            "caused_by_late_event": 0,
        },
    )


PICKUP_FIELD_NAMES = (
    "pickup_location_id",
    "event_time_ms",
    "event_id",
    "artificial_delay_ms",
    "scheduled_arrival_offset_ms",
    "replay_sequence",
)


def pickup_row_type() -> TypeInformation:
    """Build the type of a pickup row as a new object each time.

    Each type must be a new object: once it has been handed to Flink's Java
    side it holds references that cannot be serialized to the workers.
    """
    return Types.ROW_NAMED(
        field_names=list(PICKUP_FIELD_NAMES),
        field_types=[
            Types.INT(),
            Types.LONG(),
            Types.STRING(),
            Types.INT(),
            Types.LONG(),
            Types.LONG(),
        ],
    )


def keyed_pickup_row_type() -> TypeInformation:
    """Build the type of a stream row: the zone, then the pickup row."""
    return Types.ROW([Types.INT(), pickup_row_type()])


RESULT_TYPE: TypeInformation = Types.ROW_NAMED(
    field_names=[
        "pickup_location_id",
        "window_start_ms",
        "window_end_ms",
        "pickup_count",
        "emitted_at_ms",
        "watermark_ms",
        "late_events_absorbed_total",
        "late_events_published_total",
        "caused_by_late_event",
    ],
    field_types=[
        Types.INT(),
        Types.LONG(),
        Types.LONG(),
        Types.LONG(),
        Types.LONG(),
        Types.LONG(),
        Types.LONG(),
        Types.LONG(),
        Types.LONG(),
    ],
)


class PickupEventTime(TimestampAssigner):
    """Read the event time out of a stream row."""

    def extract_timestamp(self, value: Any, record_timestamp: int) -> int:
        return value[PICKUP][EVENT_TIME_MS]


class ParsePickup(ProcessFunction):
    """Turn one JSON message into a row that pairs a zone with a pickup row.

    The zone leads the row so that Flink's Java side can key the stream by it
    (see build_job). A control message becomes a row with zone -1 so that its
    event time reaches the watermark logic; it belongs to no window that ever
    closes.
    """

    def process_element(self, value: str, ctx: Any) -> Iterator[Row]:
        message = json.loads(value)
        is_control = message.get("record_type") == "control"
        zone = CONTROL_ZONE if is_control else int(message["pickup_location_id"])
        yield Row(
            zone,
            Row(
                zone,
                int(message["event_time_ms"]),
                str(message["event_id"]),
                0 if is_control else int(message["artificial_delay_ms"]),
                0 if is_control else int(message["scheduled_arrival_offset_ms"]),
                -1 if is_control else int(message["replay_sequence"]),
            ),
        )


class CountLateEvents(EventTimeTrigger):
    """Flink's event-time trigger, which also counts the late events it lets pass.

    Flink calls the trigger of a window for every event it accepts, with the
    watermark it applies to that event, so this is the one place where a late
    event is known for certain. An event is late when its timestamp is behind
    that watermark: it either finds its window still open or already published.
    """

    def on_element(
        self, element: Any, timestamp: int, window: Any, ctx: Any
    ) -> Any:
        watermark = ctx.get_current_watermark()
        tallies = late_event_tallies()
        if timestamp < watermark:
            if watermark >= window.max_timestamp():
                tallies["found_window_published"] += 1
                tallies["caused_by_late_event"] = 1
            else:
                tallies["absorbed_in_open_window"] += 1
        return super().on_element(element, timestamp, window, ctx)


class CountPickups(ProcessWindowFunction):
    """Emit one result each time a zone-window is evaluated.

    Each result carries the trigger's counts of late events so far and says
    whether a late event caused this evaluation.
    """

    def process(self, key: int, context: Any, elements: Any) -> list[Row]:
        window = context.window()
        tallies = late_event_tallies()
        result = Row(
            key,
            window.start,
            window.end,
            sum(1 for _ in elements),
            context.current_processing_time(),
            context.current_watermark(),
            tallies["absorbed_in_open_window"],
            tallies["found_window_published"],
            tallies["caused_by_late_event"],
        )
        tallies["caused_by_late_event"] = 0
        return [result]


def result_to_json(row: Sequence[Any]) -> str:
    return json.dumps(
        {
            "pickup_location_id": row[0],
            "window_start_ms": row[1],
            "window_end_ms": row[2],
            "pickup_count": row[3],
            "emitted_at_ms": row[4],
            "watermark_ms": row[5],
            "late_events_absorbed_total": row[6],
            "late_events_published_total": row[7],
            "caused_by_late_event": row[8],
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

    events = (
        env.from_source(source, WatermarkStrategy.no_watermarks(), "replayed-pickups")
        .process(ParsePickup(), output_type=keyed_pickup_row_type())
        .name("parse-pickups")
        .assign_timestamps_and_watermarks(strategy)
    )

    # key_by would add a Python step here. The stream is keyed the way key_by
    # does it after its own Python step instead: by Flink's Java side, on the
    # zone that leads each row. Only Java steps remain between the watermark
    # logic and the windows.
    keyed = KeyedStream(
        events._j_data_stream.keyBy(
            get_gateway().jvm.KeyByKeySelector(),
            Types.ROW([Types.INT()]).get_java_type_info(),
        ),
        pickup_row_type(),
        events,
    )
    results = (
        keyed.window(TumblingEventTimeWindows.of(Time.minutes(WINDOW_MINUTES)))
        .trigger(CountLateEvents())
        .allowed_lateness(args.allowed_lateness_ms)
        .side_output_late_data(late_tag)
        .process(CountPickups(), output_type=RESULT_TYPE)
    )

    # Every Python step costs a round trip per batch of events. Both output
    # steps run in their own thread, so neither can delay the window step.
    json_results = results.map(result_to_json, output_type=Types.STRING())
    json_results.start_new_chain().sink_to(
        build_kafka_sink(args.bootstrap_servers, args.results_topic)
    )
    late_results = results.get_side_output(late_tag)
    json_late = late_results.map(pickup_to_json, output_type=Types.STRING())
    json_late.start_new_chain().sink_to(
        build_kafka_sink(args.bootstrap_servers, args.late_topic)
    )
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
