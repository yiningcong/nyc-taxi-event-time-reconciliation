"""Monotonic-clock scheduling for accelerated event replay."""

from __future__ import annotations

import math
import time
from dataclasses import dataclass, field
from typing import Any, Callable


@dataclass(slots=True)
class ReplayClock:
    """Map simulated millisecond offsets onto a monotonic wall clock."""

    speedup_factor: float
    no_wait: bool = False
    poll_interval_seconds: float = 0.1
    start_monotonic: float | None = None
    _start_monotonic: float = field(init=False, repr=False)

    def __post_init__(self) -> None:
        if not math.isfinite(self.speedup_factor) or self.speedup_factor <= 0:
            raise ValueError("speedup_factor must be finite and positive")
        if (
            not math.isfinite(self.poll_interval_seconds)
            or self.poll_interval_seconds <= 0
        ):
            raise ValueError("poll_interval_seconds must be finite and positive")
        self._start_monotonic = (
            time.monotonic() if self.start_monotonic is None else self.start_monotonic
        )
        if not math.isfinite(self._start_monotonic):
            raise ValueError("start_monotonic must be finite")

    def wall_offset_seconds(self, simulated_offset_ms: int) -> float:
        """Convert a simulated offset in milliseconds to wall-clock seconds."""
        if simulated_offset_ms < 0:
            raise ValueError("simulated_offset_ms cannot be negative")
        return simulated_offset_ms / 1000.0 / self.speedup_factor

    def wait_for_offset(
        self, simulated_offset_ms: int, poll: Callable[[float], Any]
    ) -> None:
        """Wait until an offset is due while servicing producer callbacks."""
        wall_offset = self.wall_offset_seconds(simulated_offset_ms)
        if self.no_wait:
            return

        target = self._start_monotonic + wall_offset
        while True:
            remaining = target - time.monotonic()
            if remaining <= 0:
                return
            poll(min(remaining, self.poll_interval_seconds))
