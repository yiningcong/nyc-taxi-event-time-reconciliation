from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pandas as pd
import pytest

from experiments.collect_metrics import compute_metrics

UTC = timezone.utc
ORIGIN = datetime(2024, 1, 23, 5, 0, tzinfo=UTC)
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


def emissions() -> pd.DataFrame:
    """The windows are first published 15.5 s and 45.25 s into the replay."""
    return pd.DataFrame(
        {
            "pickup_location_id": [7, 7],
            "window_start_utc": [FIRST_WINDOW, SECOND_WINDOW],
            "first_emitted_at_utc": [
                REPLAY_START + timedelta(seconds=15.5),
                REPLAY_START + timedelta(seconds=45.25),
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


def test_stream_counts_miss_exactly_the_events_flink_left_out() -> None:
    metrics, _ = compute_metrics(
        stream_counts(),
        emissions(),
        reference(),
        late_event_count=4,
        schedule_origin_utc=ORIGIN,
        replay_start_utc=REPLAY_START,
        speedup=60.0,
    )

    assert metrics["reference_pair_count"] == 3
    assert metrics["published_pair_count"] == 2
    assert metrics["events_counted_by_flink"] == 12
    assert metrics["emission_count"] == 3
    assert metrics["native_correction_count"] == 1
    assert metrics["late_event_total"] == 5
    assert metrics["native_correction_rate"] == pytest.approx(0.2)
    assert metrics["events_missing_before"] == 4
    assert metrics["mae_stream"] == pytest.approx(4 / 3)
    assert metrics["exact_pair_count_stream"] == 1
    assert metrics["missing_pair_count_stream"] == 1


def test_reconciled_counts_are_checked_against_the_reference() -> None:
    metrics, delays = compute_metrics(
        reconciled_counts(),
        emissions(),
        reference(),
        late_event_count=4,
        schedule_origin_utc=ORIGIN,
        replay_start_utc=REPLAY_START,
        speedup=60.0,
    )

    assert metrics["events_missing_after"] == 0
    assert metrics["mae_reconciled"] == 0
    assert metrics["mismatched_pair_count_reconciled"] == 0
    assert metrics["extra_pair_count"] == 1
    assert delays["publication_delay_sim_s"].tolist() == [30.0, 15.0]
    assert metrics["publication_delay_sim_s"] == {
        "pair_count": 2,
        "mean": pytest.approx(22.5),
        "median": pytest.approx(22.5),
        "p95": pytest.approx(29.25),
        "max": 30.0,
    }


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
    assert metrics["publication_delay_sim_s"] == {
        "pair_count": 0,
        "mean": None,
        "median": None,
        "p95": None,
        "max": None,
    }
    assert delays.empty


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


def test_the_delay_of_the_last_window_of_the_data_is_summarised_apart() -> None:
    metrics, _ = compute_metrics(
        stream_counts(),
        emissions(),
        reference(),
        late_event_count=4,
        schedule_origin_utc=ORIGIN,
        replay_start_utc=REPLAY_START,
        speedup=60.0,
        last_window_start_utc=SECOND_WINDOW,
    )

    assert metrics["publication_delay_sim_s"]["pair_count"] == 2
    assert metrics["publication_delay_sim_s_closing"] == {
        "pair_count": 1,
        "mean": 30.0,
        "median": 30.0,
        "p95": 30.0,
        "max": 30.0,
    }
