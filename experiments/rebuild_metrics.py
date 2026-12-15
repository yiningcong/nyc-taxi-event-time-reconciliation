"""Recompute the metrics of finished runs from what is stored, without running them.

The runs themselves stay untouched: Flink's results, the replay's delivery file
and the loaded tables are read again and the checks in collect_metrics run
again. Use it when the way a metric is calculated has changed.
"""

from __future__ import annotations

import logging
import sys
from contextlib import nullcontext
from pathlib import Path
from typing import Callable

from experiments.collect_metrics import collect_metrics
from reconciliation.db import connect

LOGGER = logging.getLogger(__name__)

LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s: %(message)s"
RESULTS_DIR = Path(__file__).resolve().parents[1] / "results" / "runs"


def rebuild(
    results_dir: Path,
    *,
    recompute: Callable = collect_metrics,
    connect_to_db: Callable | None = None,
) -> list[str]:
    """Recompute the metrics of every run that has results.

    Runs without a delivery file or without window results are skipped. The
    ids of the runs whose checks failed are returned.
    """
    open_connection = connect_to_db or connect
    failed: list[str] = []
    for run_dir in sorted(results_dir.iterdir()):
        if not list(run_dir.glob("*_delivery.json")):
            continue
        if not (run_dir / "window_results.jsonl").exists():
            continue
        try:
            with open_connection() as conn:
                recompute(conn, run_dir.name, run_dir=run_dir)
        except (RuntimeError, ValueError) as error:
            LOGGER.error("Run %s could not be rebuilt: %s", run_dir.name, error)
            failed.append(run_dir.name)
        else:
            LOGGER.info("Rebuilt the metrics of run %s", run_dir.name)
    return failed


def main() -> None:
    logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)
    failed = rebuild(RESULTS_DIR)
    if failed:
        print(f"{len(failed)} runs could not be rebuilt: {failed}")
        sys.exit(1)
    print("Every finished run was rebuilt and passed its checks")


if __name__ == "__main__":
    main()
