from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

from experiments.collect_metrics import (
    _delivery_file,
    compute_metrics,
    pipeline_overhead_wall_ms,
)

UTC = timezone.utc
ORIGIN = datetime(2024, 1, 23, 5, 0, tzinfo=UTC)
ORIGIN_MS = 1_705_986_000_000
REPLAY_START = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)


def window_start(minutes: int) -> datetime:
    return ORIGIN + timedelta(minutes=minutes)


# The first window runs from 05:00 to 05:15, the second from 05:30 to 05:45.
FIRST_WINDOW = window_start(0)
SECOND_WINDOW = window_start(30)


def reference() -> pd.DataFrame:
    """Zone 7 has 4 and 10 pickups in the two windows; zone 8 has 2 in the first."""
    return pd.DataFrame(
        {
            "pickup_location_id": [7, 7, 8],
            "window_start_utc": [FIRST_WINDOW, SECOND_WINDOW, FIRST_WINDOW],
            "pickup_count": [4, 10, 2],
        }
    )


def emissions(
    second_watermark: datetime = ORIGIN + timedelta(minutes=45, seconds=30),
) -> pd.DataFrame:
    """The windows are first published 15.5 s and 45.25 s into the replay."""
    return pd.DataFrame(
        {
            "pickup_location_id": [7, 7],
            "window_start_utc": [FIRST_WINDOW, SECOND_WINDOW],
            "first_emitted_at_utc": [
                REPLAY_START + timedelta(seconds=15.5),
                REPLAY_START + timedelta(seconds=45.25),
            ],
            "first_watermark_utc": [
                ORIGIN + timedelta(minutes=15, seconds=30),
                second_watermark,
            ],
            "emission_count": [2, 1],
        }
    )


def stream_counts() -> pd.DataFrame:
    """Flink published zone 7 twice for the first window and once for the second."""
    return pd.DataFrame(
        {
            "pickup_location_id": [7, 7],
            "window_start_utc": [FIRST_WINDOW, SECOND_WINDOW],
            "pickup_count": [2, 10],
            "flink_pickup_count": [2, 10],
            "emission_count": [2, 1],
            "writer": ["flink", "flink"],
        }
    )


def reconciled_counts() -> pd.DataFrame:
    """Reconciliation corrected the first window and added zone 8 and zone 9."""
    return pd.DataFrame(
        {
            "pickup_location_id": [7, 7, 8, 9],
            "window_start_utc": [
                FIRST_WINDOW,
                SECOND_WINDOW,
                FIRST_WINDOW,
                FIRST_WINDOW,
            ],
            "pickup_count": [4, 10, 2, 1],
            "flink_pickup_count": [2, 10, None, None],
            "emission_count": [2, 1, 0, 0],
            "writer": ["reconciliation", "flink", "reconciliation", "reconciliation"],
        }
    )


FIRST_WINDOW_MS = 1_705_986_000_000


def window_results(*tallies: tuple[int, int, int, int]) -> pd.DataFrame:
    """Zone 7's first window in publication order; each row carries the trigger's tallies.

    Each tuple gives the zone, the late events absorbed so far, the late events
    that found their window published so far, and whether a late event caused
    the result.
    """
    return pd.DataFrame(
        [
            {
                "pickup_location_id": zone,
                "window_start_ms": FIRST_WINDOW_MS,
                "late_events_absorbed_total": absorbed,
                "late_events_published_total": published,
                "caused_by_late_event": caused,
            }
            for zone, absorbed, published, caused in tallies
        ]
    )


def compute(
    counts: pd.DataFrame,
    emissions_frame: pd.DataFrame | None = None,
    **overrides: Any,
) -> tuple[dict[str, Any], pd.DataFrame]:
    settings: dict[str, Any] = {
        "late_event_count": 4,
        "schedule_origin_utc": ORIGIN,
        "replay_start_utc": REPLAY_START,
        "speedup": 60.0,
    }
    settings.update(overrides)
    return compute_metrics(
        counts,
        emissions() if emissions_frame is None else emissions_frame,
        reference(),
        **settings,
    )


def test_stream_counts_miss_exactly_the_events_flink_left_out() -> None:
    metrics, _ = compute(stream_counts())

    assert metrics["reference_pair_count"] == 3
    assert metrics["published_pair_count"] == 2
    assert metrics["events_counted_by_flink"] == 12
    assert metrics["emission_count"] == 3
    assert metrics["additional_publications"] == 1
    assert metrics["zone_windows_revised"] == 1
    assert metrics["late_event_count"] == 4
    assert metrics["late_events_by_watermark"] is None
    assert metrics["native_correction_rate"] is None
    assert metrics["delayed_record_count"] is None
    assert metrics["delayed_record_share_handled_by_flink"] is None
    assert metrics["windows_first_published_by_late_event"] is None
    assert metrics["results_caused_by_late_events"] == 0
    assert metrics["events_missing_before"] == 4
    assert metrics["mae_stream"] == pytest.approx(4 / 3)
    assert metrics["exact_pair_count_stream"] == 1
    assert metrics["missing_pair_count_stream"] == 1


def test_delayed_records_publications_and_revised_windows_are_kept_apart() -> None:
    # Ten records were delayed and four of them went to recovery. Zone 7's first
    # window was published twice: one publication on top of the first one.
    metrics, _ = compute(
        stream_counts(), late_event_count=4, delayed_record_count=10
    )

    assert metrics["delayed_record_count"] == 10
    assert metrics["delayed_records_sent_to_recovery"] == 4
    assert metrics["delayed_record_share_handled_by_flink"] == pytest.approx(0.6)
    assert metrics["additional_publications"] == 1
    assert metrics["zone_windows_revised"] == 1


def test_correction_rate_counts_every_event_the_windows_saw_as_late() -> None:
    # Zone 7's first window absorbed three late events before it was published
    # and took a fourth after that. Zone 8's first window was still empty when
    # it closed; its first late event published it. Two more were left out.
    results = window_results((7, 3, 0, 0), (7, 3, 1, 1), (8, 3, 2, 1))

    metrics, _ = compute(
        stream_counts(), late_event_count=2, window_results=results
    )

    assert metrics["late_events_by_watermark"] == {
        "count": 7,
        "accepted": 5,
        "absorbed_in_open_window": 3,
        "found_window_published": 4,
        "after_allowed_lateness": 2,
    }
    assert metrics["native_correction_rate"] == pytest.approx(5 / 7)
    assert metrics["results_caused_by_late_events"] == 2
    assert metrics["windows_first_published_by_late_event"] == 1


def test_without_allowed_lateness_only_open_windows_still_accept_events() -> None:
    results = window_results((7, 3, 0, 0))

    metrics, _ = compute(stream_counts(), late_event_count=2, window_results=results)

    by_watermark = metrics["late_events_by_watermark"]
    assert by_watermark["accepted"] == by_watermark["absorbed_in_open_window"] == 3
    assert by_watermark["after_allowed_lateness"] == 2
    assert metrics["native_correction_rate"] == pytest.approx(0.6)
    assert metrics["windows_first_published_by_late_event"] == 0


def test_reconciled_counts_are_checked_against_the_reference() -> None:
    metrics, delays = compute(reconciled_counts())

    assert metrics["events_missing_after"] == 0
    assert metrics["mae_reconciled"] == 0
    assert metrics["mismatched_pair_count_reconciled"] == 0
    assert metrics["extra_pair_count"] == 1
    assert delays["publication_delay_sim_s"].tolist() == [30.0, 15.0]
    assert metrics["publication_delay_sim_s"] == {
        "pair_count": 2,
        "min": 15.0,
        "mean": pytest.approx(22.5),
        "std": pytest.approx(112.5 ** 0.5),
        "median": pytest.approx(22.5),
        "p95": pytest.approx(29.25),
        "max": 30.0,
    }


def test_windows_published_by_the_control_message_are_timed_separately() -> None:
    # The data ends at 05:50, so no event can push the watermark past 05:49:29.999.
    control_watermark = ORIGIN + timedelta(hours=1, minutes=30)
    metrics, delays = compute(
        stream_counts(),
        emissions_frame=emissions(control_watermark),
        last_event_time_utc=ORIGIN + timedelta(minutes=50),
        watermark_bound_ms=30_000,
    )

    assert delays["published_by_control_event"].tolist() == [False, True]
    assert metrics["publication_delay_sim_s"]["pair_count"] == 1
    assert metrics["publication_delay_sim_s"]["mean"] == 30.0
    assert metrics["publication_delay_sim_s"]["std"] is None
    assert metrics["publication_delay_sim_s_control_event"] == {
        "pair_count": 1,
        "min": 15.0,
        "mean": 15.0,
        "std": None,
        "median": 15.0,
        "p95": 15.0,
        "max": 15.0,
    }


def test_a_cut_short_replay_is_judged_only_on_windows_that_had_settled() -> None:
    # Zone 7 also has 5 pickups in 05:45-06:00, which the short replay never reached.
    later = pd.DataFrame(
        {
            "pickup_location_id": [7],
            "window_start_utc": [window_start(45)],
            "pickup_count": [5],
        }
    )
    reference_with_later = pd.concat([reference(), later], ignore_index=True)
    settled_until = ORIGIN + timedelta(minutes=45)

    unfiltered, _ = compute_metrics(
        stream_counts(),
        emissions(),
        reference_with_later,
        late_event_count=4,
        schedule_origin_utc=ORIGIN,
        replay_start_utc=REPLAY_START,
        speedup=60.0,
    )
    settled, _ = compute_metrics(
        stream_counts(),
        emissions(),
        reference_with_later,
        late_event_count=4,
        schedule_origin_utc=ORIGIN,
        replay_start_utc=REPLAY_START,
        speedup=60.0,
        settled_until_utc=settled_until,
    )

    assert unfiltered["reference_pair_count"] == 4
    assert unfiltered["events_missing_before"] == 9
    assert settled["reference_pair_count"] == 3
    assert settled["events_missing_before"] == 4


def test_a_run_without_any_output_still_gives_numbers() -> None:
    empty_counts = pd.DataFrame(
        {
            "pickup_location_id": pd.Series([], dtype="int64"),
            "window_start_utc": pd.Series([], dtype="datetime64[ns, UTC]"),
            "pickup_count": pd.Series([], dtype="int64"),
            "flink_pickup_count": pd.Series([], dtype="float64"),
            "emission_count": pd.Series([], dtype="int64"),
            "writer": pd.Series([], dtype="object"),
        }
    )
    no_emissions = pd.DataFrame(
        {
            "pickup_location_id": pd.Series([], dtype="int64"),
            "window_start_utc": pd.Series([], dtype="datetime64[ns, UTC]"),
            "first_emitted_at_utc": pd.Series([], dtype="datetime64[ns, UTC]"),
            "first_watermark_utc": pd.Series([], dtype="datetime64[ns, UTC]"),
            "emission_count": pd.Series([], dtype="int64"),
        }
    )

    metrics, delays = compute_metrics(
        empty_counts,
        no_emissions,
        reference(),
        late_event_count=0,
        schedule_origin_utc=ORIGIN,
        replay_start_utc=REPLAY_START,
        speedup=60.0,
    )

    assert metrics["published_pair_count"] == 0
    assert metrics["events_missing_before"] == 16
    assert metrics["mae_stream"] == pytest.approx(16 / 3)
    assert metrics["native_correction_rate"] is None
    no_delays = {
        "pair_count": 0,
        "min": None,
        "mean": None,
        "std": None,
        "median": None,
        "p95": None,
        "max": None,
    }
    assert metrics["publication_delay_sim_s"] == no_delays
    assert metrics["publication_delay_sim_s_control_event"] == no_delays
    assert delays.empty


def test_pipeline_overhead_is_measured_from_the_earliest_possible_moment() -> None:
    # At 60x the two events arrive one and two seconds into the replay and
    # carry the event times 05:01 and 05:02. With a bound of 30 s the first
    # window, which ends at 05:01, can close as the second event arrives; the
    # second one, which ends at 05:02:30, can never close.
    deliveries = pd.DataFrame(
        {
            "arrival_wall_ms": [1000, 2000],
            "event_time_ms": [ORIGIN_MS + 60_000, ORIGIN_MS + 120_000],
        }
    )
    first_results = pd.DataFrame(
        {
            "window_end_ms": [ORIGIN_MS + 60_000, ORIGIN_MS + 150_000],
            "first_result_wall_ms": [2150, 3000],
        }
    )

    assert pipeline_overhead_wall_ms(deliveries, first_results, bound_ms=30_000) == {
        "window_count": 1,
        "median": 150.0,
        "max": 150.0,
    }


def test_delivery_file_falls_back_to_compressed_copy_in_run_dir(tmp_path: Path) -> None:
    compressed = tmp_path / "s1_rep01_delivery.csv.gz"
    compressed.write_bytes(b"")
    manifest = {"metrics_file": "/some/other/machine/s1_rep01_delivery.csv"}

    assert _delivery_file(manifest, tmp_path) == compressed
