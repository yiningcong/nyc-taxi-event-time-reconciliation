"""CLI entry point for the terminal Kafka control event."""

from __future__ import annotations

import sys
from pathlib import Path

if __package__ in {None, ""}:
    # Direct script execution places replay/ rather than the repository root
    # at sys.path[0]. The installed Poetry entry point needs no adjustment.
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


def main() -> None:
    """Delegate to the Kafka package's control-event CLI."""
    from replay.kafka.control_event import main as control_event_main

    control_event_main()


if __name__ == "__main__":
    main()
