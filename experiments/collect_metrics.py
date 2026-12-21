"""Metrics of one run: accuracy, publication delay and the cost of reconciliation."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pandas as pd

from experiments.flink_job import BUNDLE_SIZE, BUNDLE_TIME_MS, WATERMARK_INTERVAL_MS

if TYPE_CHECKING:
    from psycopg import Connection

LOGGER = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parents[1]
REFERENCE_PATH = (
    PROJECT_ROOT / "data" / "reference" / "reference_aggregates_2024_01_23.parquet"
)
PLANS_DIR = PROJECT_ROOT / "data" / "replay-plans"
WINDOW_MS = 900_000
WINDOW_SECONDS = 900

KEYS = ["pickup_location_id", "window_start_utc"]
COUNTS_COLUMNS = KEYS + [
    "pickup_count",
    "flink_pickup_count",
    "emission_count",
    "writer",
]
EMISSIONS_COLUMNS = KEYS + [
    "first_emitted_at_utc",
    "first_watermark_utc",
    "emission_count",
]
RESULT_COLUMNS = [
    "pickup_location_id",
    "window_start_ms",
    "late_events_absorbed_total",
    "late_events_published_total",
    "caused_by_late_event",
]
RECONCILIATION_COLUMNS = [
    "wall_seconds",
    "cpu_seconds",
    "affected_pair_count",
    "recomputed_source_rows",
    "spark_start_seconds",
    "spark_recount_seconds",
]
RUN_COLUMNS = [
    "scenario",
    "repetition",
    "watermark_bound_ms",
    "allowed_lateness_ms",
    "event_limit",
]
DELIVERY_COLUMNS = ["artificial_delay_ms", "scheduled_arrival_time_utc"]
# Half of a run's windows taking longer than this, counted from the moment the
# replay schedule allowed their publication, means Flink fell behind.
PIPELINE_OVERHEAD_LIMIT_MS = 1000

VERIFY_RUN = """
INSERT INTO verifications (run_id, checked_at_utc, reference_pair_count,
                            mismatched_pair_count, extra_pair_count)
VALUES (%s, %s, %s, %s, %s)
ON CONFLICT (run_id) DO UPDATE SET
    checked_at_utc = EXCLUDED.checked_at_utc,
    reference_pair_count = EXCLUDED.reference_pair_count,
    mismatched_pair_count = EXCLUDED.mismatched_pair_count,
    extra_pair_count = EXCLUDED.extra_pair_count
"""


def delay_summary(values: pd.Series) -> dict[str, Any]:
    """Describe a set of publication delays in simulated seconds.

    The smallest delay shows how much time the pipeline itself adds on top of
    the watermark bound.
    """
    summary: dict[str, Any] = {"pair_count": int(values.size)}
    if values.empty:
        summary.update(
            {
                "min": None,
                "mean": None,
                "std": None,
                "median": None,
                "p95": None,
                "max": None,
            }
        )
    else:
        summary.update(
            {
                "min": float(values.min()),
                "mean": float(values.mean()),
                "std": float(values.std()) if values.size > 1 else None,
                "median": float(values.median()),
                "p95": float(values.quantile(0.95)),
                "max": float(values.max()),
            }
        )
    return summary


def _normalised(frame: pd.DataFrame) -> pd.DataFrame:
    """Give the zone and window columns the types used for comparing."""
    frame = frame.copy()
    frame["pickup_location_id"] = frame["pickup_location_id"].astype("int64")
    frame["window_start_utc"] = pd.to_datetime(frame["window_start_utc"], utc=True)
    return frame


def _settled(frame: pd.DataFrame, settled_until: pd.Timestamp) -> pd.DataFrame:
    """Keep only the windows that had ended by the given simulated time."""
    window_end = frame["window_start_utc"] + pd.Timedelta(seconds=WINDOW_SECONDS)
    return frame[window_end <= settled_until]


EPOCH = pd.Timestamp("1970-01-01", tz="UTC")


def _epoch_ms(values: pd.Series) -> pd.Series:
    """Epoch milliseconds, whatever precision pandas stores the datetimes at."""
    elapsed = pd.to_datetime(values, utc=True) - EPOCH
    return elapsed // pd.Timedelta(milliseconds=1)


def summarize_late_events(
    accepted_late_events: dict[str, int] | None, left_out: int
) -> dict[str, int] | None:
    """Count what each late event found when it reached its window.

    An event is late when its timestamp is behind the watermark the window
    applies to it. The windows' trigger counts the ones Flink accepted, in
    ``accepted_late_events``: those that found their window still open
    (``absorbed_in_open_window``) and those that found it published in time to
    be counted (``found_window_published``). The remaining ``left_out`` events
    found it gone, beyond the allowed lateness, and went to the side output.
    """
    if accepted_late_events is None:
        return None
    absorbed = accepted_late_events["absorbed_in_open_window"]
    published = accepted_late_events["found_window_published"]
    return {
        "count": absorbed + published + left_out,
        "accepted": absorbed + published,
        "absorbed_in_open_window": absorbed,
        "found_window_published": published + left_out,
        "after_allowed_lateness": left_out,
    }


def late_events_reported_by_windows(
    results: pd.DataFrame,
) -> dict[str, int] | None:
    """The late events the windows' trigger counted, read from their results.

    Every result carries the counts as they stood when it was published, so
    the largest value is the final one.
    """
    if results is None or results.empty:
        return None
    return {
        "absorbed_in_open_window": int(results["late_events_absorbed_total"].max()),
        "found_window_published": int(results["late_events_published_total"].max()),
    }


def count_windows_first_published_by_a_late_event(results: pd.DataFrame) -> int:
    """Count the zone-windows that a late event published for the first time.

    Such a window was still empty when the watermark passed its end, so Flink
    had never published it when its first event arrived behind the watermark.
    ``results`` holds one row per result in the order Flink published them and
    says for each whether a late event caused it.
    """
    if results.empty:
        return 0
    first = results.drop_duplicates(
        ["pickup_location_id", "window_start_ms"], keep="first"
    )
    return int(first["caused_by_late_event"].sum())


def pipeline_overhead_wall_ms(
    deliveries: pd.DataFrame, first_results: pd.DataFrame, *, bound_ms: int
) -> dict[str, Any]:
    """Measure how long the pipeline took to publish each window.

    A window can be published once an event at least ``bound_ms`` newer than
    its end has arrived, so the scheduled arrival of the first such event is
    the earliest possible moment. Its distance to the window's first result is
    the time the pipeline itself took, in wall-clock milliseconds; a large
    value means Flink fell behind the replay. Windows that no event could
    close, which the control message published, are left out.

    ``deliveries`` holds each event's scheduled arrival in milliseconds after
    the replay started and its event time; ``first_results`` holds the end of
    each window and the arrival of its first result, counted the same way.
    """
    empty = {"window_count": 0, "median": None, "max": None}
    if deliveries.empty:
        return empty
    arrivals = deliveries.sort_values("arrival_wall_ms").reset_index(drop=True)
    newest_seen = arrivals["event_time_ms"].cummax()
    positions = newest_seen.searchsorted(first_results["window_end_ms"] + bound_ms)
    closable = positions < len(arrivals)
    overhead = (
        first_results["first_result_wall_ms"].to_numpy()[closable]
        - arrivals["arrival_wall_ms"].to_numpy()[positions[closable]]
    )
    if overhead.size == 0:
        return empty
    values = pd.Series(overhead)
    return {
        "window_count": int(values.size),
        "median": float(values.median()),
        "max": float(values.max()),
    }


def compute_metrics(
    counts: pd.DataFrame,
    emissions: pd.DataFrame,
    reference: pd.DataFrame,
    *,
    late_event_count: int,
    schedule_origin_utc: datetime,
    replay_start_utc: datetime,
    speedup: float,
    window_results: pd.DataFrame | None = None,
    delayed_record_count: int | None = None,
    last_event_time_utc: datetime | None = None,
    watermark_bound_ms: int = 0,
    settled_until_utc: datetime | None = None,
) -> tuple[dict[str, Any], pd.DataFrame]:
    """Compare a run's published counts with the reference and time publication.

    A zone-window Flink never published counts as zero. The returned table has
    one row per published zone-window with the delay of its first publication,
    in simulated seconds past the end of the window.

    An event is late when its timestamp is behind the watermark the window
    applies to it. The windows' trigger counts the late events Flink accepted,
    and every result carries those counts; ``window_results`` holds them, one
    row per result in publication order, each saying whether a late event
    caused it. Together with the events Flink left out they give the native
    correction rate: the share of late events that Flink still accepted. It is
    an event-level measure and says nothing about delayed records that were
    never late.

    Three further figures are kept apart because they are different things:
    delayed records are an input property, ``additional_publications`` and
    ``zone_windows_revised`` count window output. One late event that finds
    its window published causes exactly one additional publication, but one
    zone-window can be revised many times.

    The last window of a dataset cannot close on its own, because the data
    stops; the control message publishes it. Windows first published by that
    message are timed separately.

    A replay that was cut short leaves later windows without all their events,
    so with ``settled_until_utc`` only windows that had ended by then are
    judged.
    """
    counts = _normalised(counts)
    counts["emission_count"] = counts["emission_count"].astype("int64")
    counted_by_flink = int(counts["flink_pickup_count"].fillna(0).sum())
    emissions = _normalised(emissions)

    expected = reference[KEYS + ["pickup_count"]].rename(
        columns={"pickup_count": "reference_pickup_count"}
    )
    expected = _normalised(expected)

    if settled_until_utc is not None:
        settled_until = pd.Timestamp(settled_until_utc)
        counts = _settled(counts, settled_until)
        emissions = _settled(emissions, settled_until)
        expected = _settled(expected, settled_until)

    compared = expected.merge(
        counts[KEYS + ["pickup_count", "flink_pickup_count"]],
        on=KEYS,
        how="left",
        validate="one_to_one",
    )
    in_reference = int(compared["pickup_count"].notna().sum())
    compared = compared.fillna({"pickup_count": 0, "flink_pickup_count": 0})
    compared[["pickup_count", "flink_pickup_count"]] = compared[
        ["pickup_count", "flink_pickup_count"]
    ].astype("int64")
    missing_before = compared["reference_pickup_count"] - compared["flink_pickup_count"]
    missing_after = compared["reference_pickup_count"] - compared["pickup_count"]

    published_by_flink = counts["emission_count"] > 0
    additional_publications = int(
        (counts.loc[published_by_flink, "emission_count"] - 1).sum()
    )
    zone_windows_revised = int((counts["emission_count"] > 1).sum())
    # A delayed record that Flink did not send to recovery never needed the
    # batch job, whether or not it arrived late.
    delayed_share_handled = (
        None
        if not delayed_record_count
        else (delayed_record_count - late_event_count) / delayed_record_count
    )
    by_watermark = summarize_late_events(
        late_events_reported_by_windows(window_results), late_event_count
    )
    correction_rate = (
        by_watermark["accepted"] / by_watermark["count"]
        if by_watermark and by_watermark["count"]
        else None
    )
    if window_results is None:
        first_publications = None
    else:
        first_publications = count_windows_first_published_by_a_late_event(
            window_results
        )
    late_event_results = (
        0
        if window_results is None
        else int(window_results["caused_by_late_event"].sum())
    )

    delays = emissions[
        [
            "pickup_location_id",
            "window_start_utc",
            "first_emitted_at_utc",
            "first_watermark_utc",
        ]
    ].copy()
    delays["first_emitted_at_utc"] = pd.to_datetime(
        delays["first_emitted_at_utc"], utc=True
    )
    delays["first_watermark_utc"] = pd.to_datetime(
        delays["first_watermark_utc"], utc=True
    )
    window_end = delays["window_start_utc"] + pd.Timedelta(seconds=WINDOW_SECONDS)
    wall_seconds_after_start = (
        delays["first_emitted_at_utc"] - pd.Timestamp(replay_start_utc)
    ).dt.total_seconds()
    window_end_after_origin = (
        window_end - pd.Timestamp(schedule_origin_utc)
    ).dt.total_seconds()
    delays["publication_delay_sim_s"] = (
        wall_seconds_after_start * speedup - window_end_after_origin
    )

    if last_event_time_utc is None:
        by_control = pd.Series(False, index=delays.index)
    else:
        # Only the control message can carry the watermark past the last event.
        last_watermark = pd.Timestamp(last_event_time_utc) - pd.Timedelta(
            milliseconds=watermark_bound_ms + 1
        )
        by_control = delays["first_watermark_utc"] > last_watermark
    delays["published_by_control_event"] = by_control

    values = delays["publication_delay_sim_s"]
    metrics: dict[str, Any] = {
        "reference_pair_count": int(len(expected)),
        "published_pair_count": int(len(counts)),
        "events_counted_by_flink": counted_by_flink,
        "emission_count": int(counts["emission_count"].sum()),
        "additional_publications": additional_publications,
        "zone_windows_revised": zone_windows_revised,
        "delayed_record_count": delayed_record_count,
        "delayed_records_sent_to_recovery": int(late_event_count),
        "delayed_record_share_handled_by_flink": delayed_share_handled,
        "late_event_count": int(late_event_count),
        "late_events_by_watermark": by_watermark,
        "native_correction_rate": correction_rate,
        "windows_first_published_by_late_event": first_publications,
        "results_caused_by_late_events": late_event_results,
        "events_missing_before": int(missing_before.sum()),
        "events_missing_after": int(missing_after.sum()),
        "mae_stream": float(missing_before.abs().mean()),
        "mae_reconciled": float(missing_after.abs().mean()),
        "exact_pair_count_stream": int((missing_before == 0).sum()),
        "missing_pair_count_stream": int((compared["flink_pickup_count"] == 0).sum()),
        "mismatched_pair_count_reconciled": int((missing_after != 0).sum()),
        "extra_pair_count": int(len(counts) - in_reference),
        "publication_delay_sim_s": delay_summary(values[~by_control]),
        "publication_delay_sim_s_control_event": delay_summary(values[by_control]),
    }
    return metrics, delays


def _load_replay_manifest(run_dir: Path) -> dict[str, Any]:
    """Return the manifest the producer wrote into a run's results folder."""
    (manifest_path,) = run_dir.glob("*_delivery.json")
    return json.loads(manifest_path.read_text(encoding="utf-8"))


def _read_window_results(run_dir: Path) -> pd.DataFrame:
    """Return the window results of a run in publication order."""
    lines = (run_dir / "window_results.jsonl").read_text(encoding="utf-8").splitlines()
    records = [json.loads(line) for line in lines]
    return pd.DataFrame(records, columns=RESULT_COLUMNS)


def _ms_after(values: pd.Series, start: datetime) -> pd.Series:
    """Milliseconds between a start instant and a set of later instants."""
    return _epoch_ms(values) - int(_epoch_ms(pd.Series([start]))[0])


def _delivery_file(manifest: dict[str, Any], run_dir: Path | None = None) -> Path:
    """Return the replay's delivery file, compressed or not.

    The repository keeps only the compressed copy, and the manifest records the
    path from the machine that ran the replay, so the run directory is also
    checked when the results have been moved.
    """
    original = Path(manifest["metrics_file"])
    candidates = [original, original.with_name(original.name + ".gz")]
    if run_dir is not None:
        candidates.extend([run_dir / original.name, run_dir / f"{original.name}.gz"])
    for path in candidates:
        if path.exists():
            return path
    return candidates[-1]


def _deliveries(
    recorded: pd.DataFrame, origin: datetime, replay_start: datetime, speedup: float
) -> pd.DataFrame:
    """Each delivered event's scheduled arrival and event time, in milliseconds.

    Arrivals are counted from the start of the replay. An event arrives
    ``speedup`` times later than its event time, by its artificial delay.
    ``recorded`` holds the replay's delivery file.
    """
    arrival_wall_ms = _ms_after(recorded["scheduled_arrival_time_utc"], replay_start)
    return pd.DataFrame(
        {
            "arrival_wall_ms": arrival_wall_ms.to_numpy(),
            "event_time_ms": (
                int(_epoch_ms(pd.Series([origin]))[0])
                + arrival_wall_ms * speedup
                - recorded["artificial_delay_ms"]
            ).to_numpy(),
        }
    )


def _first_results_by_window(
    emissions: pd.DataFrame, replay_start: datetime
) -> pd.DataFrame:
    """The end of each window and when its first result arrived, in milliseconds.

    Arrival is counted from the start of the replay.
    """
    published = pd.DataFrame(
        {
            "window_start_utc": pd.to_datetime(emissions["window_start_utc"], utc=True),
            "first_result_wall_ms": _ms_after(
                emissions["first_emitted_at_utc"], replay_start
            ),
        }
    )
    first = published.groupby("window_start_utc")["first_result_wall_ms"].min()
    return pd.DataFrame(
        {
            "window_end_ms": (_epoch_ms(pd.Series(first.index)) + WINDOW_MS).to_numpy(),
            "first_result_wall_ms": first.to_numpy(),
        }
    )


def collect_metrics(
    conn: Connection,
    run_id: str,
    *,
    run_dir: Path,
    reference_path: Path = REFERENCE_PATH,
) -> dict[str, Any]:
    """Compute the metrics of a finished run, store them and verify the result.

    Every delivered event must be either counted by Flink or listed as late.
    The windows count the late events they accept and mark every result that a
    late event causes; the two must agree. For a complete run the counts Flink
    published must miss exactly the events it left out, each late event that
    found its window published must have led to a result, and after
    reconciliation the counts must match the reference. A run also fails when
    Flink fell behind the replay, because its backlog would be reported as
    publication delay.
    """
    with conn.cursor() as cursor:
        cursor.execute(
            "SELECT scenario, repetition, watermark_bound_ms, allowed_lateness_ms,"
            " event_limit FROM runs WHERE run_id = %s",
            (run_id,),
        )
        row = cursor.fetchone()
        if row is None:
            raise ValueError(f"Run {run_id} is not registered")
        settings = dict(zip(RUN_COLUMNS, row))
        cursor.execute(
            """
            SELECT pickup_location_id, window_start_utc, pickup_count,
                   flink_pickup_count, emission_count, writer
            FROM zone_window_counts WHERE run_id = %s
            """,
            (run_id,),
        )
        counts = pd.DataFrame(cursor.fetchall(), columns=COUNTS_COLUMNS)
        cursor.execute(
            """
            SELECT pickup_location_id, window_start_utc,
                   MIN(emitted_at_utc) AS first_emitted_at_utc,
                   (array_agg(watermark_utc ORDER BY kafka_offset))[1]
                       AS first_watermark_utc,
                   COUNT(*) AS emission_count
            FROM window_emissions WHERE run_id = %s
            GROUP BY pickup_location_id, window_start_utc
            """,
            (run_id,),
        )
        emissions = pd.DataFrame(cursor.fetchall(), columns=EMISSIONS_COLUMNS)
        cursor.execute("SELECT COUNT(*) FROM late_events WHERE run_id = %s", (run_id,))
        late_event_count = int(cursor.fetchone()[0])
        cursor.execute(
            """
            SELECT wall_seconds, cpu_seconds, affected_pair_count,
                   recomputed_source_rows, spark_start_seconds,
                   spark_recount_seconds
            FROM reconciliation_runs WHERE run_id = %s
            """,
            (run_id,),
        )
        reconciliation_row = cursor.fetchone()

    replay_manifest = _load_replay_manifest(run_dir)
    plan_path = PLANS_DIR / f"{replay_manifest['schedule_id']}.json"
    plan_manifest = json.loads(plan_path.read_text(encoding="utf-8"))
    origin = datetime.fromisoformat(plan_manifest["schedule_origin_utc"])
    replayed_ms = int(replay_manifest["selected_schedule_duration_simulated_ms"])
    event_limit = settings.pop("event_limit")
    if event_limit is None:
        settled_until = None
    else:
        # A cut-short replay stops while the latest windows may still be
        # waiting for delayed events, so those windows are not judged.
        settled_until = origin + timedelta(
            milliseconds=replayed_ms - int(plan_manifest["configured_delay_max_ms"])
        )
    last_event_time = datetime.fromisoformat(plan_manifest["last_event_time_utc"])
    replay_start = datetime.fromisoformat(replay_manifest["replay_start_utc"])
    speedup = float(replay_manifest["replay_speedup_factor"])
    # The replay's delivery file lists every event it sent with its delay.
    recorded = pd.read_csv(
        _delivery_file(replay_manifest, run_dir), usecols=DELIVERY_COLUMNS
    )
    metrics, delays = compute_metrics(
        counts,
        emissions,
        pd.read_parquet(reference_path),
        late_event_count=late_event_count,
        schedule_origin_utc=origin,
        replay_start_utc=replay_start,
        speedup=speedup,
        window_results=_read_window_results(run_dir),
        delayed_record_count=int((recorded["artificial_delay_ms"] > 0).sum()),
        last_event_time_utc=last_event_time,
        watermark_bound_ms=int(settings["watermark_bound_ms"]),
        settled_until_utc=settled_until,
    )

    reconciliation = (
        None
        if reconciliation_row is None
        else dict(zip(RECONCILIATION_COLUMNS, reconciliation_row))
    )
    metrics.update(
        {
            "run_id": run_id,
            **settings,
            "partial": event_limit is not None,
            "event_limit": event_limit,
            "replay": {
                "planned_event_count": replay_manifest["planned_event_count"],
                "delivered_event_count": replay_manifest["delivered_count"],
                "replay_start_utc": replay_manifest["replay_start_utc"],
                "elapsed_wall_seconds": replay_manifest["elapsed_wall_seconds"],
                "schedule_sha256": replay_manifest["schedule_sha256"],
            },
            "flink_settings": {
                "watermark_interval_ms": WATERMARK_INTERVAL_MS,
                "bundle_time_ms": BUNDLE_TIME_MS,
                "bundle_size": BUNDLE_SIZE,
            },
            "reconciliation": reconciliation,
            "pipeline_overhead_wall_ms": pipeline_overhead_wall_ms(
                _deliveries(recorded, origin, replay_start, speedup),
                _first_results_by_window(emissions, replay_start),
                bound_ms=int(settings["watermark_bound_ms"]),
            ),
        }
    )

    delivered = int(replay_manifest["delivered_count"])
    if metrics["events_counted_by_flink"] + late_event_count != delivered:
        raise RuntimeError(
            f"Flink counted {metrics['events_counted_by_flink']} events and left "
            f"out {late_event_count}, but the replay delivered {delivered}"
        )
    wrong_pairs = (
        metrics["mismatched_pair_count_reconciled"] + metrics["extra_pair_count"]
    )
    if reconciliation is not None and wrong_pairs:
        raise RuntimeError("The reconciled counts do not match the reference")

    by_watermark = metrics["late_events_by_watermark"]
    counted_in_time = by_watermark["found_window_published"] - late_event_count
    # Every late event that finds its window published makes Flink publish the
    # window, either again or, if the window was still empty, for the first time.
    if metrics["results_caused_by_late_events"] != counted_in_time:
        raise RuntimeError(
            f"the windows counted {counted_in_time} late events that found their "
            f"window published, but {metrics['results_caused_by_late_events']} results "
            "say a late event caused them"
        )
    if event_limit is None:
        if metrics["events_missing_before"] != late_event_count:
            raise RuntimeError(
                f"Flink's counts miss {metrics['events_missing_before']} events "
                f"but it left out {late_event_count}"
            )
        # One late event finding its window published causes one publication:
        # a further one for a window already published, the first one for a
        # window that was still empty.
        results_of_late_events = (
            metrics["additional_publications"]
            + metrics["windows_first_published_by_late_event"]
        )
        if counted_in_time != results_of_late_events:
            raise RuntimeError(
                f"{counted_in_time} late events found their window published in "
                f"time, but they account for only {results_of_late_events} results"
            )
    # Publication delays are only meaningful while Flink keeps up with the
    # replay; a pipeline that lags would report its own backlog as delay.
    overhead = metrics["pipeline_overhead_wall_ms"]["median"]
    if overhead is not None and overhead > PIPELINE_OVERHEAD_LIMIT_MS:
        raise RuntimeError(
            "Flink fell behind the replay: half of the windows were first "
            f"published more than {overhead:.0f} ms after the replay schedule "
            "allowed it"
        )

    if not delays.empty:
        delays.to_parquet(run_dir / "publication_delays.parquet", index=False)
    (run_dir / "metrics.json").write_text(
        json.dumps(metrics, indent=2, sort_keys=True), encoding="utf-8"
    )
    with conn.cursor() as cursor:
        cursor.execute(
            VERIFY_RUN,
            (
                run_id,
                datetime.now(timezone.utc),
                metrics["reference_pair_count"],
                metrics["mismatched_pair_count_reconciled"],
                metrics["extra_pair_count"],
            ),
        )
    LOGGER.info("Metrics of run %s written to %s", run_id, run_dir / "metrics.json")
    return metrics
