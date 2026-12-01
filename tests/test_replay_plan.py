from __future__ import annotations

import pandas as pd
import pytest

from replay.planning.builder import assign_delays, build_plan


def make_events(
    count: int = 20,
    *,
    start: str = "2024-01-23T05:00:00Z",
    end: str = "2024-01-24T04:59:56Z",
) -> pd.DataFrame:
    timestamps = pd.Series(
        pd.date_range(start=start, end=end, periods=count, tz="UTC")
    ).dt.as_unit("us")
    return pd.DataFrame(
        {
            "event_id": [f"taxi:{index}" for index in range(count)],
            "source_row_number": range(1, count + 1),
            "event_time_utc": timestamps,
            "pickup_location_id": [101 + (index % 4) for index in range(count)],
        }
    )


def test_assign_delays_is_deterministic_for_same_seed() -> None:
    events = make_events()

    delays_a, zones_a = assign_delays(events, "S1", seed=20240123)
    delays_b, zones_b = assign_delays(events, "S1", seed=20240123)

    assert (delays_a == delays_b).all()
    assert zones_a == zones_b == []
    assert int((delays_a > 0).sum()) == round(len(events) * 0.05)
    assert delays_a.min() >= 0
    assert delays_a.max() <= 120_000


def test_plan_uses_milliseconds_not_pandas_internal_timestamp_units() -> None:
    events = make_events()
    plan, manifest = build_plan(
        events,
        scenario_name="S1",
        repetition=1,
        seed=20240123,
    )

    duration_ms = manifest["scheduled_duration_simulated_ms"]
    expected_wall_seconds = manifest["expected_duration_wall_seconds"]

    # The input event-time span is 86,396 seconds, i.e. 86,396,000 ms.
    # Artificial delays may shift the endpoints by at most two minutes.
    assert 86_276_000 <= duration_ms <= 86_516_000
    assert 1_437 <= expected_wall_seconds <= 1_442
    assert duration_ms < 100_000_000  # catches the previous 1,000x unit error
    assert manifest["schedule_time_unit"] == "milliseconds"
    assert plan["scheduled_arrival_offset_ms"].is_monotonic_increasing
    assert int(plan["scheduled_arrival_offset_ms"].iloc[0]) == 0


def test_plan_is_reproducible_for_same_scenario_and_seed() -> None:
    events = make_events()
    first, first_manifest = build_plan(events, "S1", 1, 20240123)
    second, second_manifest = build_plan(events, "S1", 1, 20240123)

    pd.testing.assert_frame_equal(first, second)
    assert first_manifest["random_seed"] == second_manifest["random_seed"]
    assert first_manifest["scheduled_duration_simulated_ms"] == (
        second_manifest["scheduled_duration_simulated_ms"]
    )


def test_s3_delays_are_confined_to_busiest_twenty_percent_of_zones() -> None:
    zones = [101] * 60 + [102] * 20 + [103] * 20
    events = pd.DataFrame(
        {
            "event_id": [f"taxi:{index}" for index in range(100)],
            "source_row_number": range(1, 101),
            "event_time_utc": pd.date_range(
                "2024-01-23T05:00:00Z", periods=100, freq="s"
            ),
            "pickup_location_id": zones,
        }
    )

    delays, target_zones = assign_delays(events, "S3", seed=20240123)
    delayed_rows = delays > 0

    assert target_zones == [101]
    assert int(delayed_rows.sum()) == 30
    assert set(events.loc[delayed_rows, "pickup_location_id"]) == {101}
    assert delays[delayed_rows].min() >= 30_000
    assert delays[delayed_rows].max() <= 600_000


def test_s3_fails_when_target_zones_cannot_supply_required_delays() -> None:
    events = make_events(count=10)
    # For 10 events, 30% requires 3 delayed records. The busiest 20% zone
    # holds only 2 events in this fixture.
    events["pickup_location_id"] = [101, 101, 102, 102, 103, 103, 104, 104, 105, 105]

    with pytest.raises(ValueError, match="eligible"):
        assign_delays(events, "S3", seed=1)


def test_invalid_repetition_is_rejected() -> None:
    with pytest.raises(ValueError, match="repetition"):
        build_plan(make_events(), "S1", 4, 20240123)


def test_s3_reuses_the_delay_values_drawn_for_s2() -> None:
    zones = [101] * 60 + [102] * 20 + [103] * 20
    events = pd.DataFrame(
        {
            "event_id": [f"taxi:{index}" for index in range(100)],
            "source_row_number": range(1, 101),
            "event_time_utc": pd.date_range(
                "2024-01-23T05:00:00Z", periods=100, freq="s"
            ),
            "pickup_location_id": zones,
        }
    )

    delays_s2, _ = assign_delays(events, "S2", seed=20240123)
    delays_s3, _ = assign_delays(events, "S3", seed=20240123)

    s2_values = sorted(delays_s2[delays_s2 > 0].tolist())
    s3_values = sorted(delays_s3[delays_s3 > 0].tolist())
    assert len(s2_values) == len(s3_values) == 30
    assert s2_values == s3_values
