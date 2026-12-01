"""Load and validate a persisted replay plan before sending any messages."""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd

from replay.common.files import sha256_file
from replay.planning.scenarios import REPLAY_PLAN_SCHEMA_VERSION, TIME_UNIT

REQUIRED_COLUMNS = (
    "replay_sequence",
    "event_id",
    "source_row_number",
    "event_time_utc",
    "pickup_location_id",
    "artificial_delay_ms",
    "scheduled_arrival_offset_ms",
)
INTEGER_COLUMNS = (
    "replay_sequence",
    "source_row_number",
    "pickup_location_id",
    "artificial_delay_ms",
    "scheduled_arrival_offset_ms",
)


@dataclass(frozen=True, slots=True)
class LoadedReplayPlan:
    """Validated replay records and their immutable generation manifest."""

    events: pd.DataFrame
    manifest: dict[str, Any]
    sha256: str


def validate_replay_plan_frame(
    plan: pd.DataFrame,
    manifest: dict[str, Any],
) -> pd.DataFrame:
    """Validate schedule schema, ordering, counts and explicit time units."""
    schema_version = manifest.get("schema_version")
    if schema_version != REPLAY_PLAN_SCHEMA_VERSION:
        raise ValueError(
            "Unsupported replay-plan schema version "
            f"{schema_version!r}; expected {REPLAY_PLAN_SCHEMA_VERSION}. "
            "Regenerate the schedule with replay/build_replay_plan.py."
        )
    if manifest.get("schedule_time_unit") != TIME_UNIT:
        raise ValueError(
            f"Replay schedule must declare schedule_time_unit={TIME_UNIT!r}."
        )
    try:
        speedup = float(manifest.get("replay_speedup_factor", 0))
    except (TypeError, ValueError) as exc:
        raise ValueError("Manifest replay_speedup_factor must be numeric.") from exc
    if not math.isfinite(speedup) or speedup <= 0:
        raise ValueError("Manifest replay_speedup_factor must be finite and positive.")

    missing = set(REQUIRED_COLUMNS).difference(plan.columns)
    if missing:
        raise ValueError(
            "Replay schedule is missing columns: " + ", ".join(sorted(missing))
        )
    if plan.empty:
        raise ValueError("Replay schedule contains no events.")
    if plan[list(REQUIRED_COLUMNS)].isna().any().any():
        raise ValueError("Replay schedule contains null required values.")

    validated = plan.loc[:, list(REQUIRED_COLUMNS)].copy()
    validated["event_id"] = validated["event_id"].astype(str)
    if validated["event_id"].duplicated().any():
        raise ValueError("Replay schedule contains duplicate event IDs.")

    for column in INTEGER_COLUMNS:
        numeric = pd.to_numeric(validated[column], errors="raise")
        if (numeric % 1 != 0).any():
            raise ValueError(f"Replay schedule column {column} must contain integers.")
        validated[column] = numeric.astype("int64")

    validated["event_time_utc"] = pd.to_datetime(
        validated["event_time_utc"], utc=True, errors="raise"
    )

    expected_sequence = range(1, len(validated) + 1)
    if validated["replay_sequence"].tolist() != list(expected_sequence):
        raise ValueError("replay_sequence must be consecutive, starting at 1.")
    if not validated["scheduled_arrival_offset_ms"].is_monotonic_increasing:
        raise ValueError("Replay schedule must be sorted by arrival offset.")
    if int(validated["scheduled_arrival_offset_ms"].iloc[0]) != 0:
        raise ValueError("The first scheduled arrival offset must be zero.")
    if (validated["artificial_delay_ms"] < 0).any():
        raise ValueError("Artificial delays cannot be negative.")
    if (validated["scheduled_arrival_offset_ms"] < 0).any():
        raise ValueError("Scheduled arrival offsets cannot be negative.")
    if (validated["source_row_number"] <= 0).any():
        raise ValueError("source_row_number values must be positive.")
    if validated["source_row_number"].duplicated().any():
        raise ValueError("source_row_number values must be unique.")
    if (validated["pickup_location_id"] <= 0).any():
        raise ValueError("pickup_location_id values must be positive.")

    expected_count = manifest.get("event_count")
    if len(validated) != expected_count:
        raise ValueError(
            f"Replay schedule has {len(validated)} events; manifest declares "
            f"{expected_count!r}."
        )

    expected_duration = manifest.get("scheduled_duration_simulated_ms")
    actual_duration = int(validated["scheduled_arrival_offset_ms"].max())
    if actual_duration != expected_duration:
        raise ValueError(
            "Replay schedule duration does not match the manifest: "
            f"actual={actual_duration}, declared={expected_duration}."
        )

    expected_delayed_count = manifest.get("delayed_event_count")
    actual_delayed_count = int(validated["artificial_delay_ms"].gt(0).sum())
    if actual_delayed_count != expected_delayed_count:
        raise ValueError(
            "Delayed-event count does not match the manifest: "
            f"actual={actual_delayed_count}, declared={expected_delayed_count}."
        )
    if actual_delayed_count:
        delayed_values = validated.loc[
            validated["artificial_delay_ms"] > 0, "artificial_delay_ms"
        ]
        actual_min_delay = int(delayed_values.min())
        actual_max_delay = int(delayed_values.max())
        if actual_min_delay != manifest.get("delay_min_ms"):
            raise ValueError("Minimum artificial delay does not match the manifest.")
        if actual_max_delay != manifest.get("delay_max_ms"):
            raise ValueError("Maximum artificial delay does not match the manifest.")
        configured_min = manifest.get("configured_delay_min_ms")
        configured_max = manifest.get("configured_delay_max_ms")
        if configured_min is None or configured_max is None:
            raise ValueError("Replay manifest is missing configured delay bounds.")
        if actual_min_delay < configured_min or actual_max_delay > configured_max:
            raise ValueError(
                "Artificial delays fall outside configured scenario bounds."
            )

    return validated


def load_replay_plan(
    schedule_path: Path,
    manifest_path: Path,
) -> LoadedReplayPlan:
    """Load a Parquet schedule and verify it against its JSON manifest."""
    if not schedule_path.is_file():
        raise FileNotFoundError(f"Replay schedule not found: {schedule_path}")
    if not manifest_path.is_file():
        raise FileNotFoundError(f"Replay manifest not found: {manifest_path}")

    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ValueError(f"Replay manifest is not valid JSON: {manifest_path}") from exc

    actual_hash = sha256_file(schedule_path)
    if actual_hash != manifest.get("schedule_sha256"):
        raise ValueError("Replay schedule SHA-256 does not match its manifest.")

    plan = pd.read_parquet(schedule_path)
    validated = validate_replay_plan_frame(plan, manifest)
    return LoadedReplayPlan(events=validated, manifest=manifest, sha256=actual_hash)
