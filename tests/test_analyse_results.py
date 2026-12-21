from __future__ import annotations

import csv
import json
from pathlib import Path

import pytest

from experiments import analyse_results as analysis


def run(
    scenario: str, bound_ms: int, lateness_ms: int, repetition: int, **values
) -> dict:
    """A completed run with its settings and a few measurements."""
    return {
        "scenario": scenario,
        "watermark_bound_ms": bound_ms,
        "allowed_lateness_ms": lateness_ms,
        "repetition": repetition,
        "partial": False,
        **values,
    }


MEASURES = [
    ("wall_s", analysis.of("reconciliation.wall_seconds")),
    ("rate", analysis.of("native_correction_rate")),
]


def test_nested_keys_are_read_and_missing_ones_give_none() -> None:
    metrics = {"reconciliation": {"wall_seconds": 8.5}}

    assert analysis.read(metrics, "reconciliation.wall_seconds") == 8.5
    assert analysis.read(metrics, "reconciliation.cpu_seconds") is None
    assert analysis.read(metrics, "publication_delay_sim_s.mean") is None


def test_repetitions_are_averaged_and_their_spread_reported() -> None:
    # Two repetitions of one setting and one of another. The second
    # repetition has no acceptance rate, so it is left out of that average.
    runs = [
        run("S2", 30_000, 0, 1, reconciliation={"wall_seconds": 8.0}, rate=0.7),
        run("S2", 30_000, 0, 2, reconciliation={"wall_seconds": 10.0}, rate=None),
        run("S1", 30_000, 0, 1, reconciliation={"wall_seconds": 4.0}, rate=1.0),
    ]
    measures = [
        MEASURES[0],
        ("rate", lambda metrics: metrics["rate"]),
    ]

    rows = analysis.summarise(runs, measures)

    assert [(row["scenario"], row["repetitions"]) for row in rows] == [
        ("S1", 1),
        ("S2", 2),
    ]
    first, second = rows
    assert first["watermark_bound_s"] == 30 and first["allowed_lateness_s"] == 0
    assert first["wall_s"] == 4.0
    assert first["wall_s_sd_between_repetitions"] is None
    assert second["wall_s"] == 9.0
    assert second["wall_s_sd_between_repetitions"] == pytest.approx(2 ** 0.5)
    assert second["rate"] == 0.7


def test_late_events_are_split_by_when_they_arrive() -> None:
    def metrics(found: int, gone: int) -> dict:
        return {
            "late_events_by_watermark": {
                "found_window_published": found,
                "after_allowed_lateness": gone,
            }
        }

    # Without allowed lateness every late event that finds its window
    # published is left out; with it, most are still accepted.
    assert analysis.late_events_after_firing(metrics(found=9389, gone=9389)) == 0
    assert analysis.late_events_after_firing(metrics(found=9449, gone=2042)) == 7407
    assert analysis.late_events_after_firing({}) is None


def test_reconciliation_time_left_over_after_spark_is_reported() -> None:
    timing = {
        "reconciliation": {
            "wall_seconds": 8.5,
            "spark_start_seconds": 2.3,
            "spark_recount_seconds": 4.4,
        }
    }

    assert analysis.other_overhead(timing) == pytest.approx(1.8)
    assert analysis.other_overhead({"reconciliation": {"wall_seconds": 8.5}}) is None


def test_only_completed_runs_are_loaded_in_setting_order(tmp_path: Path) -> None:
    folder_metrics = {
        "s2_rep01": run("S2", 120_000, 0, 1),
        "s1_rep01": run("S1", 300_000, 300_000, 1),
        "s1_rep02": run("S1", 30_000, 0, 2),
        "smoke": run("S1", 30_000, 0, 1, partial=True),
    }
    for name, metrics in folder_metrics.items():
        folder = tmp_path / name
        folder.mkdir()
        (folder / "metrics.json").write_text(json.dumps(metrics), "utf-8")

    runs = analysis.load_runs(tmp_path)

    assert [metrics["repetition"] for metrics in runs] == [2, 1, 1]
    assert [metrics["scenario"] for metrics in runs] == ["S1", "S1", "S2"]


def test_summary_files_hold_every_run_and_one_row_per_setting(
    tmp_path: Path,
) -> None:
    runs = [
        run("S1", 30_000, 0, 1, mae_stream=0.03, mae_reconciled=0.0),
        run("S1", 30_000, 0, 2, mae_stream=0.01, mae_reconciled=0.0),
        run(
            "S2", 30_000, 0, 1,
            mae_stream=1.4, mae_reconciled=0.0, reconciliation=None,
        ),
    ]

    written = analysis.build_summary(runs, tmp_path)

    assert sorted(path.name for path in written) == [
        "accuracy.csv",
        "all_runs.csv",
        "all_runs.json",
        "late_event_handling.csv",
        "publication_latency.csv",
        "reconciliation_cost.csv",
    ]
    with (tmp_path / "all_runs.csv").open(newline="", encoding="utf-8") as source:
        all_rows = list(csv.DictReader(source))
    assert [row["repetition"] for row in all_rows] == ["1", "2", "1"]
    # A figure the run does not have stays empty.
    assert all_rows[0]["reconciliation"] == ""
    stored = json.loads((tmp_path / "all_runs.json").read_text("utf-8"))
    assert [record["mae_stream"] for record in stored] == [0.03, 0.01, 1.4]
    assert stored[2]["reconciliation"] is None
    with (tmp_path / "accuracy.csv").open(newline="", encoding="utf-8") as source:
        rows = list(csv.DictReader(source))
    assert [(row["scenario"], row["repetitions"]) for row in rows] == [
        ("S1", "2"),
        ("S2", "1"),
    ]
    assert rows[0]["mae_before_reconciliation"] == "0.02"
    assert rows[1]["mae_before_reconciliation"] == "1.4"


def test_no_completed_run_is_an_error(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        analysis.build_summary([], tmp_path)
