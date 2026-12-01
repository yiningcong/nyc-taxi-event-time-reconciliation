"""Validated configuration for a Kafka replay run."""

from __future__ import annotations

import math
import re
from dataclasses import dataclass
from pathlib import Path

_TOPIC_PATTERN = re.compile(r"^[a-zA-Z0-9._-]{1,249}$")


@dataclass(frozen=True, slots=True)
class ReplayConfig:
    """Runtime configuration passed from the CLI to the replay service."""

    schedule_path: Path
    manifest_path: Path
    topic: str
    bootstrap_servers: str = "127.0.0.1:9092"
    metrics_dir: Path = Path("data/replay-metrics")
    limit: int | None = None
    no_wait: bool = False
    flush_timeout_seconds: float = 120.0
    poll_interval_seconds: float = 0.1
    progress_interval: int = 5_000

    def __post_init__(self) -> None:
        if self.topic in {".", ".."} or not _TOPIC_PATTERN.fullmatch(self.topic):
            raise ValueError(
                "topic must be 1-249 characters using letters, digits, '.', '_' or '-'."
            )
        if not self.bootstrap_servers.strip():
            raise ValueError("bootstrap_servers must not be empty")
        if self.limit is not None and self.limit <= 0:
            raise ValueError("limit must be greater than zero")
        if self.no_wait and (self.limit is None or self.limit > 1_000):
            raise ValueError(
                "--no-wait is restricted to smoke tests with --limit <= 1000"
            )
        if (
            not math.isfinite(self.flush_timeout_seconds)
            or self.flush_timeout_seconds <= 0
        ):
            raise ValueError(
                "flush_timeout_seconds must be finite and greater than zero"
            )
        if (
            not math.isfinite(self.poll_interval_seconds)
            or self.poll_interval_seconds <= 0
        ):
            raise ValueError(
                "poll_interval_seconds must be finite and greater than zero"
            )
        if self.progress_interval <= 0:
            raise ValueError("progress_interval must be greater than zero")
