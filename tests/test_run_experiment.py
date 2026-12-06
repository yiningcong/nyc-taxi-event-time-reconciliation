from __future__ import annotations

import pytest

from experiments.run_experiment import RunSpec, control_event_time_ms


def test_run_id_names_every_factor_level() -> None:
    spec = RunSpec("S2", 3, "2m", "5m")

    assert spec.run_id == "s2_rep03_b2m_l5m"
    assert spec.watermark_bound_ms == 120_000
    assert spec.allowed_lateness_ms == 300_000


@pytest.mark.parametrize(
    ("scenario", "repetition", "bound", "lateness"),
    [
        ("S4", 1, "30s", "0s"),
        ("S1", 4, "30s", "0s"),
        ("S1", 1, "1m", "0s"),
        ("S1", 1, "30s", "1m"),
    ],
)
def test_run_spec_rejects_levels_outside_the_design(
    scenario: str, repetition: int, bound: str, lateness: str
) -> None:
    with pytest.raises(ValueError):
        RunSpec(scenario, repetition, bound, lateness)


PLAN_MANIFEST = {
    "schedule_origin_utc": "2024-01-23T05:00:00+00:00",
    "last_event_time_utc": "2024-01-24T04:59:56+00:00",
}
COMPLETE_REPLAY = {"selected_schedule_duration_simulated_ms": 86_478_774}


def test_control_message_is_timed_at_the_end_of_a_complete_replay() -> None:
    # The last window ends at 05:00:00, and a 30 s bound closes it by then.
    control_ms = control_event_time_ms(PLAN_MANIFEST, COMPLETE_REPLAY, 30_000, 0)

    assert control_ms == 1_706_072_479_774


def test_control_message_waits_for_a_bound_the_replay_does_not_reach() -> None:
    # A 5 min bound needs an event at or after 05:05:00; the replay ends earlier.
    control_ms = control_event_time_ms(PLAN_MANIFEST, COMPLETE_REPLAY, 300_000, 0)

    assert control_ms == 1_706_072_701_000
