"""Run one experiment: replay, Flink job, reconciliation and metrics."""

from __future__ import annotations

import argparse
import json
import logging
import shutil
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Sequence

from experiments.collect_metrics import collect_metrics
from experiments.flink_job import FlinkJob
from reconciliation.db import connect, create_schema, finish_run, register_run
from reconciliation.loader import load_flink_outputs
from reconciliation.reconcile import reconcile_run
from replay.kafka.consumer import read_topic_to_end, topic_size
from replay.kafka.control_event import publish_control_event
from replay.kafka.topics import create_topic, delete_topic

LOGGER = logging.getLogger(__name__)

LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s: %(message)s"
PROJECT_ROOT = Path(__file__).resolve().parents[1]
PLANS_DIR = PROJECT_ROOT / "data" / "replay-plans"
RESULTS_DIR = PROJECT_ROOT / "results" / "runs"
BOOTSTRAP_SERVERS = "127.0.0.1:9092"

SCENARIOS = ("S1", "S2", "S3")
REPETITIONS = (1, 2, 3)
WATERMARK_BOUNDS_MS = {"30s": 30_000, "2m": 120_000, "5m": 300_000}
ALLOWED_LATENESS_MS = {"0s": 0, "5m": 300_000}
# The control message is sent when the replay ends and is timed one simulated
# second after whatever moment closes the last window.
CONTROL_MARGIN_MS = 1_000
WINDOW_MS = 900_000


@dataclass(frozen=True)
class RunSpec:
    """One cell of the experimental design."""

    scenario: str
    repetition: int
    watermark_bound: str
    allowed_lateness: str

    def __post_init__(self) -> None:
        if self.scenario not in SCENARIOS:
            raise ValueError(f"Unknown scenario: {self.scenario}")
        if self.repetition not in REPETITIONS:
            raise ValueError(f"Unknown repetition: {self.repetition}")
        if self.watermark_bound not in WATERMARK_BOUNDS_MS:
            raise ValueError(f"Unknown watermark bound: {self.watermark_bound}")
        if self.allowed_lateness not in ALLOWED_LATENESS_MS:
            raise ValueError(f"Unknown allowed lateness: {self.allowed_lateness}")

    @property
    def run_id(self) -> str:
        return (
            f"{self.scenario.lower()}_rep{self.repetition:02d}"
            f"_b{self.watermark_bound}_l{self.allowed_lateness}"
        )

    @property
    def watermark_bound_ms(self) -> int:
        return WATERMARK_BOUNDS_MS[self.watermark_bound]

    @property
    def allowed_lateness_ms(self) -> int:
        return ALLOWED_LATENESS_MS[self.allowed_lateness]


def _epoch_ms(iso_timestamp: str) -> int:
    return round(datetime.fromisoformat(iso_timestamp).timestamp() * 1000)


def control_event_time_ms(
    plan_manifest: dict,
    replay_manifest: dict,
    watermark_bound_ms: int,
    allowed_lateness_ms: int,
) -> int:
    """Time the control message just late enough to close every open window.

    The message is sent when the replay ends. Its event time is that moment,
    or later if the last window of the data needs a later event to close.
    """
    origin_ms = _epoch_ms(plan_manifest["schedule_origin_utc"])
    replay_end_ms = origin_ms + int(
        replay_manifest["selected_schedule_duration_simulated_ms"]
    )
    last_event_ms = _epoch_ms(plan_manifest["last_event_time_utc"])
    last_window_end_ms = -(-last_event_ms // WINDOW_MS) * WINDOW_MS
    closing_ms = last_window_end_ms + watermark_bound_ms + allowed_lateness_ms
    return max(replay_end_ms, closing_ms) + CONTROL_MARGIN_MS


def replay(
    schedule_path: Path,
    plan_manifest_path: Path,
    topic: str,
    run_dir: Path,
    limit: int | None,
) -> dict[str, Any]:
    """Publish the replay plan on schedule and return the producer's manifest."""
    command = [
        sys.executable,
        "replay/publish_to_kafka.py",
        "--schedule",
        str(schedule_path),
        "--manifest",
        str(plan_manifest_path),
        "--topic",
        topic,
        "--bootstrap-servers",
        BOOTSTRAP_SERVERS,
        "--metrics-dir",
        str(run_dir),
    ]
    if limit is not None:
        command += ["--limit", str(limit)]
    subprocess.run(command, check=True, cwd=PROJECT_ROOT)
    (manifest_path,) = run_dir.glob(f"*_{topic}_delivery.json")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if manifest["status"] != "completed":
        raise RuntimeError(f"The replay ended with status {manifest['status']}")
    return manifest


def wait_until_quiet(
    job: FlinkJob, *, quiet_seconds: float = 5.0, timeout_seconds: float = 180.0
) -> None:
    """Wait until neither output topic has received a message for a while."""
    started = time.monotonic()
    changed_at = started
    seen: tuple[int, ...] | None = None
    while time.monotonic() - started < timeout_seconds:
        sizes = (
            topic_size(BOOTSTRAP_SERVERS, job.results_topic),
            topic_size(BOOTSTRAP_SERVERS, job.late_topic),
        )
        if sizes != seen:
            seen, changed_at = sizes, time.monotonic()
        elif time.monotonic() - changed_at >= quiet_seconds:
            return
        time.sleep(1)
    raise TimeoutError("Flink's output kept changing; the job did not settle")


def _write_lines(path: Path, values: Sequence[bytes]) -> None:
    with path.open("wb") as output:
        for value in values:
            output.write(value + b"\n")


def run(
    spec: RunSpec,
    *,
    limit: int | None = None,
    skip_reconciliation: bool = False,
    overwrite: bool = False,
) -> dict[str, Any]:
    """Carry out one experiment run, from the replay to its metrics."""
    run_id = spec.run_id if limit is None else f"{spec.run_id}-first{limit}"
    run_dir = RESULTS_DIR / run_id
    if run_dir.exists():
        if not overwrite:
            raise FileExistsError(
                f"Results of run {run_id} exist; pass overwrite to replace them"
            )
        shutil.rmtree(run_dir)
    schedule_id = f"{spec.scenario.lower()}_rep{spec.repetition:02d}"
    schedule_path = PLANS_DIR / f"{schedule_id}.parquet"
    plan_manifest_path = PLANS_DIR / f"{schedule_id}.json"
    if not schedule_path.exists():
        raise FileNotFoundError(
            f"Replay plan {schedule_path} is missing;"
            " build it with replay/build_replay_plan.py"
        )

    run_dir.mkdir(parents=True)
    logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)
    log_handler = logging.FileHandler(run_dir / "runner.log", encoding="utf-8")
    log_handler.setFormatter(logging.Formatter(LOG_FORMAT))
    logging.getLogger().addHandler(log_handler)
    plan_manifest = json.loads(plan_manifest_path.read_text(encoding="utf-8"))

    input_topic = f"taxi-{run_id}"
    job = FlinkJob(
        input_topic=input_topic,
        watermark_bound_ms=spec.watermark_bound_ms,
        allowed_lateness_ms=spec.allowed_lateness_ms,
        log_dir=run_dir / "flink-log",
    )
    topics = (input_topic, job.results_topic, job.late_topic)
    LOGGER.info("Run %s started", run_id)
    try:
        with connect() as conn:
            create_schema(conn)
            register_run(
                conn,
                run_id=run_id,
                scenario=spec.scenario,
                repetition=spec.repetition,
                watermark_bound_ms=spec.watermark_bound_ms,
                allowed_lateness_ms=spec.allowed_lateness_ms,
                input_topic=input_topic,
                event_limit=limit,
            )
            try:
                for topic in topics:
                    create_topic(BOOTSTRAP_SERVERS, topic)
                job.start()
                job.wait_until_reading()
                replay_manifest = replay(
                    schedule_path, plan_manifest_path, input_topic, run_dir, limit
                )
                publish_control_event(
                    BOOTSTRAP_SERVERS,
                    input_topic,
                    control_event_time_ms(
                        plan_manifest,
                        replay_manifest,
                        spec.watermark_bound_ms,
                        spec.allowed_lateness_ms,
                    ),
                )
                wait_until_quiet(job)
                job.stop()
                results = read_topic_to_end(BOOTSTRAP_SERVERS, job.results_topic)
                late = read_topic_to_end(BOOTSTRAP_SERVERS, job.late_topic)
                _write_lines(run_dir / "window_results.jsonl", results)
                _write_lines(run_dir / "late_events.jsonl", late)
                load_flink_outputs(conn, run_id, results, late)
                if not skip_reconciliation:
                    reconcile_run(conn, run_id, work_dir=run_dir / "reconciliation")
                metrics = collect_metrics(conn, run_id, run_dir=run_dir)
                finish_run(
                    conn,
                    run_id,
                    status="completed",
                    replay_start_utc=datetime.fromisoformat(
                        replay_manifest["replay_start_utc"]
                    ),
                    schedule_sha256=replay_manifest["schedule_sha256"],
                )
                return metrics
            except BaseException as error:
                finish_run(
                    conn,
                    run_id,
                    status="failed",
                    error=f"{type(error).__name__}: {error}",
                )
                raise
            finally:
                job.stop()
                for topic in topics:
                    delete_topic(BOOTSTRAP_SERVERS, topic)
    finally:
        logging.getLogger().removeHandler(log_handler)
        log_handler.close()


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Run one experiment.")
    parser.add_argument("--scenario", choices=SCENARIOS, required=True)
    parser.add_argument("--repetition", type=int, choices=REPETITIONS, required=True)
    parser.add_argument(
        "--watermark-bound", choices=tuple(WATERMARK_BOUNDS_MS), required=True
    )
    parser.add_argument(
        "--allowed-lateness", choices=tuple(ALLOWED_LATENESS_MS), required=True
    )
    parser.add_argument(
        "--limit",
        type=int,
        help="Replay only the first N events, on schedule. Meant for smoke tests.",
    )
    parser.add_argument("--skip-reconciliation", action="store_true")
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Replace the results folder of an earlier attempt.",
    )
    args = parser.parse_args(argv)
    spec = RunSpec(
        args.scenario, args.repetition, args.watermark_bound, args.allowed_lateness
    )
    metrics = run(
        spec,
        limit=args.limit,
        skip_reconciliation=args.skip_reconciliation,
        overwrite=args.overwrite,
    )
    print(json.dumps(metrics, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
