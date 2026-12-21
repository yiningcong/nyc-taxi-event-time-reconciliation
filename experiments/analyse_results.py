"""Combine the metrics of all completed runs into summary tables.

Each finished run has its metrics in ``results/runs/<run_id>/metrics.json``.
This module copies them into ``results/summary/all_runs.csv`` and
``all_runs.json``, one row per run, and averages them per setting (scenario,
watermark bound, allowed lateness) into one table per research question.
"""

from __future__ import annotations

import csv
import json
import statistics
from pathlib import Path
from typing import Any, Callable

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RUNS_DIR = PROJECT_ROOT / "results" / "runs"
SUMMARY_DIR = PROJECT_ROOT / "results" / "summary"

Run = dict[str, Any]
Measure = tuple[str, Callable[[Run], Any]]


def read(run: Run, key: str) -> Any:
    """Read a possibly nested key of a run's metrics.

    For example ``reconciliation.wall_seconds``. A key that the run does not
    have gives None.
    """
    value: Any = run
    for part in key.split("."):
        if not isinstance(value, dict) or part not in value:
            return None
        value = value[part]
    return value


def of(key: str) -> Callable[[Run], Any]:
    """A measure that is a single key of a run's metrics."""
    return lambda run: read(run, key)


def late_events_after_firing(run: Run) -> Any:
    """Late events that found their window published, within allowed lateness.

    Every late event that found its window published is counted in one figure
    together with those that found it gone; the difference is the ones Flink
    still accepted.
    """
    found = read(run, "late_events_by_watermark.found_window_published")
    gone = read(run, "late_events_by_watermark.after_allowed_lateness")
    return None if found is None or gone is None else found - gone


def other_overhead(run: Run) -> Any:
    """Reconciliation time that is neither Spark's start-up nor its recount.

    It covers launching the process, reading the job's output and writing the
    corrections to PostgreSQL.
    """
    names = ("wall_seconds", "spark_start_seconds", "spark_recount_seconds")
    total, start, recount = (read(run, f"reconciliation.{name}") for name in names)
    if total is None or start is None or recount is None:
        return None
    return total - start - recount


PUBLICATION_LATENCY: list[Measure] = [
    ("zone_windows", of("publication_delay_sim_s.pair_count")),
    ("delay_mean_s", of("publication_delay_sim_s.mean")),
    ("delay_sd_s", of("publication_delay_sim_s.std")),
    ("delay_median_s", of("publication_delay_sim_s.median")),
    ("delay_p95_s", of("publication_delay_sim_s.p95")),
    ("delay_min_s", of("publication_delay_sim_s.min")),
    ("delay_max_s", of("publication_delay_sim_s.max")),
    ("control_event_zone_windows", of("publication_delay_sim_s_control_event.pair_count")),
    ("control_event_delay_mean_s", of("publication_delay_sim_s_control_event.mean")),
    ("control_event_delay_sd_s", of("publication_delay_sim_s_control_event.std")),
]

# A late event is one that arrived behind the watermark the window applied to
# it. The three late-event columns follow the event's arrival: before the
# window's first publication, after it but before the window is cleaned up,
# and after the clean-up, when Flink sends the event to recovery.
LATE_EVENT_HANDLING: list[Measure] = [
    ("delayed_input_records", of("delayed_record_count")),
    ("events_sent_to_recovery", of("late_events_by_watermark.after_allowed_lateness")),
    ("delayed_record_share_handled_by_flink", of("delayed_record_share_handled_by_flink")),
    ("late_events", of("late_events_by_watermark.count")),
    ("late_events_before_first_firing", of("late_events_by_watermark.absorbed_in_open_window")),
    ("late_events_after_firing_within_lateness", late_events_after_firing),
    ("late_event_acceptance_rate", of("native_correction_rate")),
    ("additional_window_publications", of("additional_publications")),
    ("zone_windows_revised", of("zone_windows_revised")),
    ("zone_windows_first_published_by_late_event", of("windows_first_published_by_late_event")),
]

ACCURACY: list[Measure] = [
    ("reference_zone_windows", of("reference_pair_count")),
    ("mae_before_reconciliation", of("mae_stream")),
    ("mae_after_reconciliation", of("mae_reconciled")),
    ("zone_windows_never_published", of("missing_pair_count_stream")),
    ("zone_windows_exact_before", of("exact_pair_count_stream")),
    ("events_missing_before", of("events_missing_before")),
    ("events_missing_after", of("events_missing_after")),
    ("zone_windows_mismatched_after", of("mismatched_pair_count_reconciled")),
]

RECONCILIATION_COST: list[Measure] = [
    ("reconciliation_zone_windows", of("reconciliation.affected_pair_count")),
    ("reconciliation_source_rows", of("reconciliation.recomputed_source_rows")),
    ("reconciliation_total_wall_s", of("reconciliation.wall_seconds")),
    ("reconciliation_cpu_s", of("reconciliation.cpu_seconds")),
    ("reconciliation_startup_s", of("reconciliation.spark_start_seconds")),
    ("reconciliation_recount_s", of("reconciliation.spark_recount_seconds")),
    ("reconciliation_other_overhead_s", other_overhead),
    ("stream_pipeline_delay_median_ms", of("pipeline_overhead_wall_ms.median")),
    ("stream_pipeline_delay_max_ms", of("pipeline_overhead_wall_ms.max")),
]

TABLES = {
    "publication_latency.csv": PUBLICATION_LATENCY,
    "accuracy.csv": ACCURACY,
    "late_event_handling.csv": LATE_EVENT_HANDLING,
    "reconciliation_cost.csv": RECONCILIATION_COST,
}


def flatten(record: dict[str, Any], prefix: str = "") -> dict[str, Any]:
    """Turn nested dictionaries into one level, joining the keys with a dot."""
    flat: dict[str, Any] = {}
    for key, value in record.items():
        name = f"{prefix}.{key}" if prefix else key
        if isinstance(value, dict):
            flat.update(flatten(value, name))
        else:
            flat[name] = value
    return flat


def order(run: Run) -> tuple[Any, ...]:
    """Sort runs by scenario, watermark bound, allowed lateness, repetition."""
    return (
        run["scenario"],
        run["watermark_bound_ms"],
        run["allowed_lateness_ms"],
        run["repetition"],
    )


def load_runs(runs_dir: Path = RUNS_DIR) -> list[Run]:
    """Return the metrics of every completed run, ordered by their settings."""
    runs = []
    for path in runs_dir.glob("*/metrics.json"):
        run = json.loads(path.read_text(encoding="utf-8"))
        # A cut-short replay, such as the smoke test, is not an experiment.
        if not run.get("partial"):
            runs.append(run)
    return sorted(runs, key=order)


def mean(values: list[Any]) -> float | None:
    """Mean of the numbers among ``values``; None when there is none."""
    numbers = [value for value in values if value is not None]
    return sum(numbers) / len(numbers) if numbers else None


def spread(values: list[Any]) -> float | None:
    """Standard deviation between repetitions; None with fewer than two."""
    numbers = [value for value in values if value is not None]
    return statistics.stdev(numbers) if len(numbers) > 1 else None


def summarise(runs: list[Run], measures: list[Measure]) -> list[dict[str, Any]]:
    """Average the repetitions of each setting.

    Each measure gives two columns: its mean over the repetitions and their
    standard deviation.
    """
    cells: dict[tuple[Any, ...], list[Run]] = {}
    for run in runs:
        cells.setdefault(order(run)[:3], []).append(run)
    rows: list[dict[str, Any]] = []
    for (scenario, bound_ms, lateness_ms), group in sorted(cells.items()):
        row: dict[str, Any] = {
            "scenario": scenario,
            "watermark_bound_s": bound_ms / 1000,
            "allowed_lateness_s": lateness_ms / 1000,
            "repetitions": len(group),
        }
        for column, measure in measures:
            values = [measure(run) for run in group]
            row[column] = mean(values)
            row[f"{column}_sd_between_repetitions"] = spread(values)
        rows.append(row)
    return rows


def write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    fieldnames = list(dict.fromkeys(key for row in rows for key in row))
    with path.open("w", encoding="utf-8", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def build_summary(runs: list[Run], summary_dir: Path = SUMMARY_DIR) -> list[Path]:
    """Write the table of all runs and one table per research question."""
    if not runs:
        raise ValueError("There is no completed run to summarise")
    summary_dir.mkdir(parents=True, exist_ok=True)
    all_runs = [flatten(run) for run in runs]
    csv_path = summary_dir / "all_runs.csv"
    json_path = summary_dir / "all_runs.json"
    write_csv(csv_path, all_runs)
    json_path.write_text(
        json.dumps(all_runs, indent=2, sort_keys=True), encoding="utf-8"
    )
    written = [csv_path, json_path]
    for name, measures in TABLES.items():
        path = summary_dir / name
        write_csv(path, summarise(runs, measures))
        written.append(path)
    return written


def main() -> None:
    written = build_summary(load_runs())
    print(f"Wrote {len(written)} files to {SUMMARY_DIR.relative_to(PROJECT_ROOT)}:")
    for path in written:
        print(f"  {path.name}")


if __name__ == "__main__":
    main()
