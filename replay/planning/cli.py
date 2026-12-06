"""Command-line interface for replay-plan generation."""

from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path
from typing import Any

from replay.planning.builder import build_plan, load_events, save_plan
from replay.planning.scenarios import BASE_SEED, SCENARIOS

LOGGER = logging.getLogger(__name__)
DEFAULT_INPUT = Path("data/prepared/yellow_taxi_2024_01_23.parquet")
DEFAULT_OUTPUT_DIR = Path("data/replay-plans")
REPETITIONS = (1, 2, 3)
SUMMARY_KEYS = (
    "schedule_id",
    "event_count",
    "delayed_event_count",
    "target_zone_pickup_share",
    "schedule_sha256",
)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Create a reproducible synthetic event-arrival schedule."
    )
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--scenario", choices=sorted(SCENARIOS))
    parser.add_argument("--repetition", type=int, choices=REPETITIONS)
    parser.add_argument("--base-seed", type=int, default=BASE_SEED)
    parser.add_argument(
        "--all",
        action="store_true",
        help="Build every scenario and repetition. Plans that exist are kept.",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Replace an existing schedule with the same scenario and repetition.",
    )
    return parser


def main(argv: list[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    parser = build_parser()
    args = parser.parse_args(argv)
    if not args.all and not (args.scenario and args.repetition):
        parser.error("pass --scenario and --repetition together, or --all")

    if args.all:
        requested = [
            (scenario, repetition)
            for scenario in sorted(SCENARIOS)
            for repetition in REPETITIONS
        ]
    else:
        requested = [(str(args.scenario), int(args.repetition))]

    events = load_events(args.input)
    saved: list[dict[str, Any]] = []
    for scenario, repetition in requested:
        schedule_id = f"{scenario.lower()}_rep{repetition:02d}"
        manifest_path = args.output_dir / f"{schedule_id}.json"
        if args.all and manifest_path.exists() and not args.overwrite:
            LOGGER.info("Replay plan %s already exists; kept", schedule_id)
        else:
            plan, manifest = build_plan(
                events=events,
                scenario_name=scenario,
                repetition=repetition,
                seed=args.base_seed + repetition - 1,
            )
            schedule_path, manifest_path = save_plan(
                plan,
                manifest,
                source_path=args.input,
                output_dir=args.output_dir,
                overwrite=args.overwrite,
            )
            LOGGER.info("Created %s with %s events", schedule_path, len(plan))
            LOGGER.info(
                "Expected replay duration at %.1fx: %.2f seconds",
                manifest["replay_speedup_factor"],
                manifest["expected_duration_wall_seconds"],
            )
        # The file on disk is the complete manifest, including both checksums.
        saved.append(json.loads(manifest_path.read_text(encoding="utf-8")))

    if args.all:
        summary = [{key: m[key] for key in SUMMARY_KEYS} for m in saved]
        print(json.dumps(summary, indent=2))
    else:
        print(json.dumps(saved[0], indent=2))
