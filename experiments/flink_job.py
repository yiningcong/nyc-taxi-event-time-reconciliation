"""Running the Flink window job as a separate local process."""

from __future__ import annotations

import logging
import subprocess
import time
from pathlib import Path
from typing import Any

LOGGER = logging.getLogger(__name__)

REPO_ROOT = Path(__file__).resolve().parents[1]
FLINK_PYTHON = REPO_ROOT / ".venv-flink" / "bin" / "python"
JOB_SCRIPT = REPO_ROOT / "flink" / "job.py"
# Flink writes this to its log once the job has started reading its input topic.
READING_MARKER = "Assigning splits to readers"
# Flink starts its Python workers shortly after it starts reading.
WORKER_START_SECONDS = 2.0
# Timing settings of every run; they are recorded with each run's results.
WATERMARK_INTERVAL_MS = 10
BUNDLE_TIME_MS = 10
# Every batch costs a round trip to the Python worker (about 5 ms), so batches
# of a single event let Flink fall behind the replay in the busy hours.
BUNDLE_SIZE = 100


class FlinkJob:
    """The Flink window job, running as a local process until it is stopped."""

    def __init__(
        self,
        *,
        input_topic: str,
        watermark_bound_ms: int,
        log_dir: Path,
        allowed_lateness_ms: int = 0,
        bootstrap_servers: str = "127.0.0.1:9092",
    ) -> None:
        self.input_topic = input_topic
        self.watermark_bound_ms = watermark_bound_ms
        self.allowed_lateness_ms = allowed_lateness_ms
        self.bootstrap_servers = bootstrap_servers
        self.log_dir = log_dir
        self._process: subprocess.Popen[bytes] | None = None

    @property
    def results_topic(self) -> str:
        return f"{self.input_topic}-results"

    @property
    def late_topic(self) -> str:
        return f"{self.input_topic}-late"

    @property
    def output_topics(self) -> tuple[str, str]:
        """The topics the job writes to."""
        return self.results_topic, self.late_topic

    def start(self) -> None:
        """Start the job. It keeps running until :meth:`stop` is called."""
        self.log_dir.mkdir(parents=True, exist_ok=True)
        command = [
            str(FLINK_PYTHON),
            str(JOB_SCRIPT),
            "--input-topic",
            self.input_topic,
            "--bootstrap-servers",
            self.bootstrap_servers,
            "--watermark-bound-ms",
            str(self.watermark_bound_ms),
            "--allowed-lateness-ms",
            str(self.allowed_lateness_ms),
            "--watermark-interval-ms",
            str(WATERMARK_INTERVAL_MS),
            "--bundle-time-ms",
            str(BUNDLE_TIME_MS),
            "--bundle-size",
            str(BUNDLE_SIZE),
            "--log-dir",
            str(self.log_dir),
        ]
        LOGGER.info("Starting the Flink job for topic %s", self.input_topic)
        self._process = subprocess.Popen(command, cwd=REPO_ROOT)

    def wait_until_reading(self, timeout_seconds: float = 90.0) -> None:
        """Wait until the job reads its input topic, or raise if it stopped."""
        if self._process is None:
            raise RuntimeError("The Flink job has not been started.")
        deadline = time.monotonic() + timeout_seconds
        while time.monotonic() < deadline:
            if self._process.poll() is not None:
                raise RuntimeError(
                    "The Flink job stopped early with exit code "
                    f"{self._process.returncode}; see {self.log_dir}"
                )
            if self._log_mentions(READING_MARKER):
                time.sleep(WORKER_START_SECONDS)
                LOGGER.info("The Flink job is reading %s", self.input_topic)
                return
            time.sleep(0.5)
        raise TimeoutError(
            f"The Flink job did not start reading within {timeout_seconds:.0f}s"
        )

    def stop(self, timeout_seconds: float = 60.0) -> None:
        """Ask the job to cancel itself and wait until it has exited."""
        process = self._process
        if process is None or process.poll() is not None:
            return
        process.terminate()
        process.wait(timeout_seconds)
        LOGGER.info("The Flink job stopped with exit code %d", process.returncode)

    def _log_mentions(self, marker: str) -> bool:
        return any(
            marker in path.read_text(encoding="utf-8", errors="replace")
            for path in self.log_dir.glob("*.log")
        )

    def __enter__(self) -> "FlinkJob":
        self.start()
        return self

    def __exit__(self, *exc_info: Any) -> None:
        self.stop()
