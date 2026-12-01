"""Build deterministic synthetic arrival schedules from prepared taxi events."""

from __future__ import annotations

import math
import os
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from replay.common.files import sha256_file, write_json_atomic
from replay.planning.scenarios import (
    REPLAY_PLAN_SCHEMA_VERSION,
    REPLAY_SPEEDUP,
    TIME_UNIT,
    Scenario,
    get_scenario,
)

REQUIRED_EVENT_COLUMNS = (
    "event_id",
    "source_row_number",
    "event_time_utc",
    "pickup_location_id",
)


def load_events(path: Path) -> pd.DataFrame:
    """Load and validate the event columns required by the replay planner."""
    if not path.is_file():
        raise FileNotFoundError(f"Prepared dataset not found: {path}")

    events = pd.read_parquet(path, columns=list(REQUIRED_EVENT_COLUMNS))
    if events.empty:
        raise ValueError("The prepared dataset contains no events.")

    missing_columns = set(REQUIRED_EVENT_COLUMNS).difference(events.columns)
    if missing_columns:
        raise ValueError(
            "Prepared dataset is missing required columns: "
            + ", ".join(sorted(missing_columns))
        )

    if events[list(REQUIRED_EVENT_COLUMNS)].isna().any().any():
        raise ValueError("Required event fields contain null values.")

    events = events.copy()
    events["event_id"] = events["event_id"].astype(str)
    events["source_row_number"] = pd.to_numeric(
        events["source_row_number"], errors="raise"
    ).astype("int64")
    events["pickup_location_id"] = pd.to_numeric(
        events["pickup_location_id"], errors="raise"
    ).astype("int64")
    events["event_time_utc"] = pd.to_datetime(
        events["event_time_utc"], utc=True, errors="raise"
    )

    if events["event_id"].duplicated().any():
        raise ValueError("event_id must be unique in the prepared dataset.")
    if (events["source_row_number"] <= 0).any():
        raise ValueError("source_row_number values must be positive.")

    return events.reset_index(drop=True)


def _select_eligible_rows(
    events: pd.DataFrame,
    scenario: Scenario,
) -> tuple[np.ndarray, list[int]]:
    """Return eligible row positions and any zone restriction for the scenario."""
    if scenario.concentrated_zone_fraction == 0:
        return np.arange(len(events), dtype=np.int64), []

    zone_counts = events.groupby("pickup_location_id").size()
    # groupby orders zone IDs; stable sorting therefore resolves equal-count ties
    # by ascending pickup_location_id, making the target set reproducible.
    zone_counts = zone_counts.sort_values(ascending=False, kind="stable")
    zone_count = math.ceil(len(zone_counts) * scenario.concentrated_zone_fraction)
    target_zones = [int(zone_id) for zone_id in zone_counts.head(zone_count).index]

    eligible = np.flatnonzero(
        events["pickup_location_id"].isin(target_zones).to_numpy()
    )
    return eligible, target_zones


def assign_delays(
    events: pd.DataFrame,
    scenario_name: str,
    seed: int,
) -> tuple[np.ndarray, list[int]]:
    """Assign deterministic artificial delays in milliseconds to selected rows."""
    if events.empty:
        raise ValueError("Cannot assign delays to an empty event dataset.")
    if not isinstance(seed, int) or seed < 0:
        raise ValueError("seed must be a non-negative integer")

    scenario = get_scenario(scenario_name)
    delayed_count = int(round(len(events) * scenario.delayed_fraction))
    eligible, target_zones = _select_eligible_rows(events, scenario)

    if len(eligible) < delayed_count:
        raise ValueError(
            f"{scenario_name} requires {delayed_count:,} delayed events, but "
            f"only {len(eligible):,} events are eligible in its target zones."
        )

    # Draw values first so S2 and S3 share identical delays for the same seed.
    rng = np.random.default_rng(seed)
    selected_rows = rng.choice(len(events), size=delayed_count, replace=False)
    delay_values = rng.integers(
        scenario.min_delay_ms,
        scenario.max_delay_ms + 1,
        size=delayed_count,
        dtype=np.int64,
    )
    if target_zones:
        selected_rows = rng.choice(eligible, size=delayed_count, replace=False)
        delay_values = np.sort(delay_values)

    delays_ms = np.zeros(len(events), dtype=np.int64)
    delays_ms[selected_rows] = delay_values

    return delays_ms, target_zones


def _validate_repetition(repetition: int) -> None:
    if not isinstance(repetition, int) or repetition not in (1, 2, 3):
        raise ValueError("repetition must be 1, 2, or 3")


def _event_epoch_milliseconds(events: pd.Series) -> np.ndarray:
    """Convert UTC event timestamps to epoch milliseconds explicitly.

    Pandas/Arrow may represent timestamps at microsecond precision. Calling
    ``astype('int64')`` without normalising the unit makes the result depend on
    the dtype unit. ``as_unit('ms')`` makes the schedule's unit unambiguous.
    """
    timestamps = pd.to_datetime(events, utc=True, errors="raise")
    return timestamps.dt.as_unit("ms").astype("int64").to_numpy()


def build_plan(
    events: pd.DataFrame,
    scenario_name: str,
    repetition: int,
    seed: int,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Build an arrival-ordered replay plan and its reproducibility manifest."""
    if events.empty:
        raise ValueError("Cannot build a replay plan from an empty dataset.")
    missing = set(REQUIRED_EVENT_COLUMNS).difference(events.columns)
    if missing:
        raise ValueError(
            "Event data is missing required columns: " + ", ".join(sorted(missing))
        )
    if events[list(REQUIRED_EVENT_COLUMNS)].isna().any().any():
        raise ValueError("Required event fields contain null values.")
    if events["event_id"].astype(str).duplicated().any():
        raise ValueError("event_id must be unique in the prepared dataset.")

    _validate_repetition(repetition)
    scenario = get_scenario(scenario_name)

    plan = events.copy()
    plan["event_time_utc"] = pd.to_datetime(
        plan["event_time_utc"], utc=True, errors="raise"
    )
    plan["source_row_number"] = pd.to_numeric(
        plan["source_row_number"], errors="raise"
    ).astype("int64")
    plan["pickup_location_id"] = pd.to_numeric(
        plan["pickup_location_id"], errors="raise"
    ).astype("int64")
    if (plan["source_row_number"] <= 0).any():
        raise ValueError("source_row_number values must be positive.")
    if plan["source_row_number"].duplicated().any():
        raise ValueError("source_row_number must be unique in the prepared dataset.")
    if (plan["pickup_location_id"] <= 0).any():
        raise ValueError("pickup_location_id values must be positive.")

    delays_ms, target_zones = assign_delays(plan, scenario_name, seed)
    plan["artificial_delay_ms"] = delays_ms

    event_time_ms = _event_epoch_milliseconds(plan["event_time_utc"])
    planned_arrival_ms = event_time_ms + delays_ms
    origin_ms = int(planned_arrival_ms.min())
    offsets_ms = planned_arrival_ms - origin_ms
    plan["scheduled_arrival_offset_ms"] = offsets_ms.astype("int64")

    plan = plan.sort_values(
        ["scheduled_arrival_offset_ms", "event_time_utc", "source_row_number"],
        kind="mergesort",
    ).reset_index(drop=True)
    plan.insert(
        0,
        "replay_sequence",
        np.arange(1, len(plan) + 1, dtype=np.int64),
    )

    if not plan["scheduled_arrival_offset_ms"].is_monotonic_increasing:
        raise AssertionError("Replay schedule is not in arrival order.")
    if int(plan["scheduled_arrival_offset_ms"].iloc[0]) != 0:
        raise AssertionError("Replay schedule must start at offset zero.")

    delayed_mask = plan["artificial_delay_ms"].gt(0)
    delayed_count = int(delayed_mask.sum())

    if scenario_name == "S3":
        delayed_zones = set(
            plan.loc[delayed_mask, "pickup_location_id"].astype(int).unique()
        )
        if not delayed_zones.issubset(target_zones):
            raise AssertionError("S3 contains delayed events outside target zones.")

    duration_ms = int(plan["scheduled_arrival_offset_ms"].max())
    origin_utc = pd.to_datetime(origin_ms, unit="ms", utc=True)
    schedule_id = f"{scenario_name.lower()}_rep{repetition:02d}"

    manifest: dict[str, Any] = {
        "schema_version": REPLAY_PLAN_SCHEMA_VERSION,
        "schedule_id": schedule_id,
        "scenario": scenario_name,
        "scenario_description": scenario.description,
        "repetition": repetition,
        "random_seed": seed,
        "event_count": int(len(plan)),
        "delayed_event_count": delayed_count,
        "delayed_event_fraction": delayed_count / len(plan),
        "delay_min_ms": (
            int(plan.loc[delayed_mask, "artificial_delay_ms"].min())
            if delayed_count
            else None
        ),
        "delay_max_ms": (
            int(plan.loc[delayed_mask, "artificial_delay_ms"].max())
            if delayed_count
            else None
        ),
        "configured_delay_min_ms": scenario.min_delay_ms,
        "configured_delay_max_ms": scenario.max_delay_ms,
        "delay_distribution": "uniform_integer_inclusive",
        "delay_selection_method": "numpy.default_rng.choice_without_replacement",
        "target_zone_ids": target_zones,
        "target_zone_count": len(target_zones),
        "target_zone_pickup_share": (
            float(events["pickup_location_id"].isin(target_zones).mean())
            if target_zones
            else None
        ),
        "replay_speedup_factor": REPLAY_SPEEDUP,
        "schedule_time_unit": TIME_UNIT,
        "schedule_origin_utc": origin_utc.isoformat(),
        "scheduled_duration_simulated_ms": duration_ms,
        "expected_duration_wall_seconds": duration_ms / 1000 / REPLAY_SPEEDUP,
        "first_event_time_utc": pd.Timestamp(
            events["event_time_utc"].min()
        ).isoformat(),
        "last_event_time_utc": pd.Timestamp(events["event_time_utc"].max()).isoformat(),
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    return plan, manifest


def save_plan(
    plan: pd.DataFrame,
    manifest: dict[str, Any],
    *,
    source_path: Path,
    output_dir: Path,
    overwrite: bool = False,
) -> tuple[Path, Path]:
    """Write a Parquet schedule and its manifest using atomic replacement."""
    output_dir.mkdir(parents=True, exist_ok=True)
    schedule_id = str(manifest["schedule_id"])
    parquet_path = output_dir / f"{schedule_id}.parquet"
    manifest_path = output_dir / f"{schedule_id}.json"
    if not overwrite and (parquet_path.exists() or manifest_path.exists()):
        raise FileExistsError(
            f"Replay plan already exists for {schedule_id}. "
            "Pass overwrite=True only when intentionally replacing it."
        )

    file_descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{schedule_id}.",
        suffix=".tmp.parquet",
        dir=output_dir,
    )
    os.close(file_descriptor)
    temporary_path = Path(temporary_name)
    try:
        plan.to_parquet(temporary_path, index=False)
        temporary_path.replace(parquet_path)
    finally:
        temporary_path.unlink(missing_ok=True)

    final_manifest = {
        **manifest,
        "source_sha256": sha256_file(source_path),
        "schedule_sha256": sha256_file(parquet_path),
        "source_path": str(source_path),
        "schedule_path": str(parquet_path),
    }
    write_json_atomic(manifest_path, final_manifest)
    return parquet_path, manifest_path
