"""Run the whole experiment campaign in a fixed random order."""

from __future__ import annotations

import argparse
import json
import logging
import os
import random
import shutil
import subprocess
import sys
from typing import Sequence

from experiments.run_experiment import (
    ALLOWED_LATENESS_MS,
    LOG_FORMAT,
    REPETITIONS,
    RESULTS_DIR,
    SCENARIOS,
    WATERMARK_BOUNDS_MS,
    RunSpec,
    run,
)

LOGGER = logging.getLogger(__name__)

# Fixed, so that the order of the runs can be reported and reproduced.
CAMPAIGN_SEED = 20240123
CAMPAIGN_ORDER_PATH = RESULTS_DIR.parent / "campaign_order.json"


def campaign_order() -> list[RunSpec]:
    """All 54 runs, shuffled once with the campaign seed."""
    specs = [
        RunSpec(scenario, repetition, bound, lateness)
        for scenario in SCENARIOS
        for repetition in REPETITIONS
        for bound in WATERMARK_BOUNDS_MS
        for lateness in ALLOWED_LATENESS_MS
    ]
    random.Random(CAMPAIGN_SEED).shuffle(specs)
    return specs


def is_finished(spec: RunSpec) -> bool:
    """Return whether a run has produced its metrics."""
    return (RESULTS_DIR / spec.run_id / "metrics.json").exists()


def keep_awake() -> subprocess.Popen[bytes] | None:
    """Stop macOS from idle-sleeping while this process runs, where possible."""
    caffeinate = shutil.which("caffeinate")
    if caffeinate is None:
        return None
    return subprocess.Popen([caffeinate, "-i", "-w", str(os.getpid())])


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Run the campaign. Runs that already have metrics are skipped."
    )
    parser.add_argument("--max-runs", type=int, help="Stop after this many new runs.")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Only print the order of the runs and which are finished.",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)

    order = campaign_order()
    CAMPAIGN_ORDER_PATH.parent.mkdir(parents=True, exist_ok=True)
    CAMPAIGN_ORDER_PATH.write_text(
        json.dumps(
            {"seed": CAMPAIGN_SEED, "order": [spec.run_id for spec in order]},
            indent=2,
        ),
        encoding="utf-8",
    )
    if args.dry_run:
        for position, spec in enumerate(order, start=1):
            state = "finished" if is_finished(spec) else "-"
            print(f"{position:2d}. {spec.run_id:20s} {state}")
        return

    failed: list[str] = []
    attempted = 0
    sleep_guard = keep_awake()
    try:
        for spec in order:
            if is_finished(spec):
                continue
            if args.max_runs is not None and attempted >= args.max_runs:
                break
            attempted += 1
            try:
                # A folder without metrics belongs to an earlier failed attempt.
                run(spec, overwrite=True)
            except Exception:
                LOGGER.exception("Run %s failed; carrying on", spec.run_id)
                failed.append(spec.run_id)
    finally:
        if sleep_guard is not None:
            sleep_guard.terminate()
    finished = sum(1 for spec in order if is_finished(spec))
    print(
        f"{finished} of {len(order)} runs are finished;"
        f" failed this time: {failed or 'none'}"
    )
    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
