from __future__ import annotations

from reconciliation.reconcile import window_start_ms


def test_window_start_rounds_down_to_fifteen_minutes() -> None:
    assert window_start_ms(1_705_986_900_000) == 1_705_986_900_000
    assert window_start_ms(1_705_986_960_000) == 1_705_986_900_000
    assert window_start_ms(1_705_987_799_999) == 1_705_986_900_000
    assert window_start_ms(1_705_987_800_000) == 1_705_987_800_000
