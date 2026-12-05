"""A short run on real data that exercises the whole pipeline."""

from __future__ import annotations

import json

from experiments.run_experiment import RunSpec, run

# With a 30 s bound and no allowed lateness, the start of the S1 schedule has
# a few events that reach Flink too late, so reconciliation has work to do.
SMOKE_RUN = RunSpec("S1", 1, "30s", "0s")
# The first 3,000 events of the schedule replay in about two minutes at 60x.
SMOKE_EVENT_LIMIT = 3000


def main() -> None:
    metrics = run(SMOKE_RUN, limit=SMOKE_EVENT_LIMIT, overwrite=True)
    print(json.dumps(metrics, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
