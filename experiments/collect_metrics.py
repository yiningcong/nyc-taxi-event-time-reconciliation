"""Metrics of one run: accuracy, publication delay and the cost of reconciliation."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pandas as pd

from experiments.flink_job import BUNDLE_SIZE, BUNDLE_TIME_MS, WATERMARK_INTERVAL_MS
from reconciliation.reconcile import window_start_ms

if TYPE_CHECKING:
    from psycopg import Connection

LOGGER = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parents[1]
REFERENCE_PATH = (
    PROJECT_ROOT / "data" / "reference" / "reference_aggregates_2024_01_23.parquet"
)
PLANS_DIR = PROJECT_ROOT / "data" / "replay-plans"
WINDOW_SECONDS = 900

KEYS = ["pickup_location_id", "window_start_utc"]
COUNTS_COLUMNS = KEYS + [
    "pickup_count",
    "flink_pickup_count",
    "emission_count",
    "writer",
]
EMISSIONS_COLUMNS = KEYS + ["first_emitted_at_utc", "emission_count"]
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
    """Describe a set of publication delays in simulated seconds."""
    summary: dict[str, Any] = {"pair_count": int(values.size)}
    if values.empty:
        summary.update({"mean": None, "median": None, "p95": None, "max": None})
    else:
        summary.update(
            {
                "mean": float(values.mean()),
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


def compute_metrics(
    counts: pd.DataFrame,
    emissions: pd.DataFrame,
    reference: pd.DataFrame,
    *,
    late_event_count: int,
    schedule_origin_utc: datetime,
    replay_start_utc: datetime,
    speedup: float,
    settled_until_utc: datetime | None = None,
    last_window_start_utc: datetime | None = None,
) -> tuple[dict[str, Any], pd.DataFrame]:
    """Compare a run's published counts with the reference and time publication.

    A zone-window Flink never published counts as zero. The returned table has
    one row per published zone-window with the delay of its first publication,
    in simulated seconds past the end of the window.

    A replay that was cut short leaves later windows without all their events,
    so with ``settled_until_utc`` only windows that had ended by then are
    judged. The dataset's last window cannot close on its own, because the
    data stops, so the delays are also summarised without it.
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
    native_corrections = int(
        (counts.loc[published_by_flink, "emission_count"] - 1).sum()
    )
    late_total = native_corrections + late_event_count
    correction_rate = native_corrections / late_total if late_total else None

    delays = emissions[
        ["pickup_location_id", "window_start_utc", "first_emitted_at_utc"]
    ].copy()
    delays["first_emitted_at_utc"] = pd.to_datetime(
        delays["first_emitted_at_utc"], utc=True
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

    values = delays["publication_delay_sim_s"]
    if last_window_start_utc is None:
        closing = values
    else:
        closing = values[
            delays["window_start_utc"] != pd.Timestamp(last_window_start_utc)
        ]

    metrics: dict[str, Any] = {
        "reference_pair_count": int(len(expected)),
        "published_pair_count": int(len(counts)),
        "events_counted_by_flink": counted_by_flink,
        "emission_count": int(counts["emission_count"].sum()),
        "native_correction_count": native_corrections,
        "late_event_count": int(late_event_count),
        "late_event_total": late_total,
        "native_correction_rate": correction_rate,
        "events_missing_before": int(missing_before.sum()),
        "events_missing_after": int(missing_after.sum()),
        "mae_stream": float(missing_before.abs().mean()),
        "mae_reconciled": float(missing_after.abs().mean()),
        "exact_pair_count_stream": int((missing_before == 0).sum()),
        "missing_pair_count_stream": int(
            (compared["flink_pickup_count"] == 0).sum()
        ),
        "mismatched_pair_count_reconciled": int((missing_after != 0).sum()),
        "extra_pair_count": int(len(counts) - in_reference),
        "publication_delay_sim_s": delay_summary(values),
        "publication_delay_sim_s_closing": delay_summary(closing),
    }
    return metrics, delays


def _load_replay_manifest(run_dir: Path) -> dict[str, Any]:
    """Return the manifest the producer wrote into a run's results folder."""
    (manifest_path,) = run_dir.glob("*_delivery.json")
    return json.loads(manifest_path.read_text(encoding="utf-8"))


def _epoch_ms(iso_timestamp: str) -> int:
    return round(datetime.fromisoformat(iso_timestamp).timestamp() * 1000)


def collect_metrics(
    conn: Connection,
    run_id: str,
    *,
    run_dir: Path,
    reference_path: Path = REFERENCE_PATH,
) -> dict[str, Any]:
    """Compute the metrics of a finished run, store them and verify the result.

    Every delivered event must be either counted by Flink or listed as late.
    For a complete run the counts Flink published must miss exactly the events
    it left out, and after reconciliation they must match the reference.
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
        last_event_ms = _epoch_ms(plan_manifest["last_event_time_utc"])
        last_window_start = datetime.fromtimestamp(
            window_start_ms(last_event_ms) / 1000, tz=timezone.utc
        )
    else:
        # A cut-short replay stops while the latest windows may still be
        # waiting for delayed events, so those windows are not judged.
        settled_until = origin + timedelta(
            milliseconds=replayed_ms - int(plan_manifest["configured_delay_max_ms"])
        )
        last_window_start = None
    metrics, delays = compute_metrics(
        counts,
        emissions,
        pd.read_parquet(reference_path),
        late_event_count=late_event_count,
        schedule_origin_utc=origin,
        replay_start_utc=datetime.fromisoformat(replay_manifest["replay_start_utc"]),
        speedup=float(replay_manifest["replay_speedup_factor"]),
        settled_until_utc=settled_until,
        last_window_start_utc=last_window_start,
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
        }
    )

    delivered = int(replay_manifest["delivered_count"])
    if metrics["events_counted_by_flink"] + late_event_count != delivered:
        raise RuntimeError(
            f"Flink counted {metrics['events_counted_by_flink']} events and left "
            f"out {late_event_count}, but the replay delivered {delivered}"
        )
    if event_limit is None and metrics["events_missing_before"] != late_event_count:
        raise RuntimeError(
            f"Flink's counts miss {metrics['events_missing_before']} events "
            f"but it left out {late_event_count}"
        )
    wrong_pairs = (
        metrics["mismatched_pair_count_reconciled"] + metrics["extra_pair_count"]
    )
    if reconciliation is not None and wrong_pairs:
        raise RuntimeError("The reconciled counts do not match the reference")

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
