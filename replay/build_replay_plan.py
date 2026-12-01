"""CLI entry point for deterministic replay-plan generation."""

from __future__ import annotations

import sys
from pathlib import Path

if __package__ in {None, ""}:
    # Direct script execution places replay/ rather than the repository root
    # at sys.path[0]. The installed Poetry entry point needs no adjustment.
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


def main() -> None:
    """Delegate to the planning package's CLI."""
    from replay.planning.cli import main as planning_main

    planning_main()


if __name__ == "__main__":
    main()
