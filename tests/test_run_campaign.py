from __future__ import annotations

from experiments.run_campaign import campaign_order
from experiments.run_experiment import RunSpec


def test_campaign_covers_the_whole_design_in_a_fixed_order() -> None:
    design_ids = {
        RunSpec(scenario, repetition, bound, lateness).run_id
        for scenario in ("S1", "S2", "S3")
        for repetition in (1, 2, 3)
        for bound in ("30s", "2m", "5m")
        for lateness in ("0s", "5m")
    }

    order = [spec.run_id for spec in campaign_order()]

    assert len(order) == len(set(order)) == len(design_ids) == 54
    assert set(order) == design_ids
    assert order == [spec.run_id for spec in campaign_order()]
    assert order != sorted(design_ids)
