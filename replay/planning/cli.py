"""Command-line interface for replay-plan generation."""

from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path

from replay.planning.builder import build_plan, load_events, save_plan
from replay.planning.scenarios import BASE_SEED, SCENARIOS

LOGGER = logging.getLogger(__name__)
DEFAULT_INPUT = Path("data/prepared/yellow_taxi_2024_01_23.parquet")
DEFAULT_OUTPUT_DIR = Path("data/replay-plans")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Create a reproducible synthetic event-arrival schedule."
    )
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--scenario", choices=sorted(SCENARIOS), required=True)
    parser.add_argument("--repetition", type=int, choices=(1, 2, 3), required=True)
    parser.add_argument("--base-seed", type=int, default=BASE_SEED)
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Replace an existing schedule with the same scenario and repetition.",
    )
    return parser


def main(argv: list[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    args = build_parser().parse_args(argv)

    events = load_events(args.input)
    seed = args.base_seed + args.repetition - 1
    plan, manifest = build_plan(
        events=events,
        scenario_name=args.scenario,
        repetition=args.repetition,
        seed=seed,
    )
    schedule_path, manifest_path = save_plan(
        plan,
        manifest,
        source_path=args.input,
        output_dir=args.output_dir,
        overwrite=args.overwrite,
    )

    LOGGER.info("Created %s with %s events", schedule_path, len(plan))
    LOGGER.info("Manifest: %s", manifest_path)
    LOGGER.info("Expected replay duration at %.1fx: %.2f seconds",
                manifest["replay_speedup_factor"],
                manifest["expected_duration_wall_seconds"])
    print(json.dumps({**manifest, "schedule_path": str(schedule_path)}, indent=2))
