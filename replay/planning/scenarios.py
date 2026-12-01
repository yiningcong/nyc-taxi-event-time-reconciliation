"""Scenario definitions for synthetic event-arrival disorder."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Scenario:
    """Immutable configuration for one event-disorder scenario."""

    name: str
    delayed_fraction: float
    min_delay_ms: int
    max_delay_ms: int
    description: str
    concentrated_zone_fraction: float = 0.0

    def __post_init__(self) -> None:
        if not 0.0 <= self.delayed_fraction <= 1.0:
            raise ValueError("delayed_fraction must be between 0 and 1")
        if self.min_delay_ms < 0 or self.max_delay_ms < self.min_delay_ms:
            raise ValueError("Invalid artificial delay range")
        if not 0.0 <= self.concentrated_zone_fraction <= 1.0:
            raise ValueError("concentrated_zone_fraction must be between 0 and 1")


SCENARIOS: dict[str, Scenario] = {
    "S1": Scenario(
        name="S1",
        delayed_fraction=0.05,
        min_delay_ms=10_000,
        max_delay_ms=120_000,
        description="5% delayed, distributed across all zones",
    ),
    "S2": Scenario(
        name="S2",
        delayed_fraction=0.30,
        min_delay_ms=30_000,
        max_delay_ms=600_000,
        description="30% delayed, distributed across all zones",
    ),
    "S3": Scenario(
        name="S3",
        delayed_fraction=0.30,
        min_delay_ms=30_000,
        max_delay_ms=600_000,
        description="30% delayed, restricted to the busiest 20% of zones",
        concentrated_zone_fraction=0.20,
    ),
}

BASE_SEED = 20240123
REPLAY_SPEEDUP = 60.0
REPLAY_PLAN_SCHEMA_VERSION = 2
TIME_UNIT = "milliseconds"


def get_scenario(name: str) -> Scenario:
    """Return a scenario by name, raising a useful error for unknown names."""
    try:
        return SCENARIOS[name]
    except KeyError as exc:
        supported = ", ".join(sorted(SCENARIOS))
        raise ValueError(
            f"Unknown scenario {name!r}. Expected one of: {supported}."
        ) from exc
