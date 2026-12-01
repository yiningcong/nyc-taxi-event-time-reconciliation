"""Command-line interface for publishing a replay plan into Kafka."""

from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path
from typing import Sequence

from replay.kafka.config import ReplayConfig
from replay.kafka.producer import run_replay

LOGGER = logging.getLogger(__name__)
DEFAULT_SCHEDULE = Path("data/replay-plans/s1_rep01.parquet")
DEFAULT_MANIFEST = Path("data/replay-plans/s1_rep01.json")
DEFAULT_METRICS_DIR = Path("data/replay-metrics")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Replay a prepared taxi event schedule into Kafka."
    )
    parser.add_argument("--schedule", type=Path, default=DEFAULT_SCHEDULE)
    parser.add_argument("--manifest", type=Path, default=DEFAULT_MANIFEST)
    parser.add_argument("--topic", default="taxi-pickups-smoke")
    parser.add_argument(
        "--bootstrap-servers",
        default="127.0.0.1:9092",
        help="Kafka bootstrap address (default: %(default)s).",
    )
    parser.add_argument("--metrics-dir", type=Path, default=DEFAULT_METRICS_DIR)
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Publish only the first N events; intended for smoke tests.",
    )
    parser.add_argument(
        "--no-wait",
        action="store_true",
        help="Skip schedule waiting. Requires --limit; smoke tests only.",
    )
    parser.add_argument(
        "--log-level",
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        default="INFO",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    config = ReplayConfig(
        schedule_path=args.schedule,
        manifest_path=args.manifest,
        topic=args.topic,
        bootstrap_servers=args.bootstrap_servers,
        metrics_dir=args.metrics_dir,
        limit=args.limit,
        no_wait=args.no_wait,
    )
    run_manifest = run_replay(config)
    print(json.dumps(run_manifest, indent=2))
