from __future__ import annotations

from contextlib import nullcontext
from pathlib import Path

import experiments.rebuild_metrics as rebuild_metrics

FINISHED = ("run_a_delivery.json", "window_results.jsonl")


def test_only_runs_with_results_are_rebuilt_and_failures_are_reported(
    tmp_path: Path, monkeypatch
) -> None:
    for name, files in {
        "s1_ok": FINISHED,
        "s2_bad": FINISHED,
        "s3_unfinished": ("run_delivery.json",),
    }.items():
        folder = tmp_path / name
        folder.mkdir()
        for file in files:
            (folder / file).write_text("{}", encoding="utf-8")
    rebuilt: list[str] = []

    def fake_collect(conn, run_id: str, *, run_dir: Path) -> dict:
        rebuilt.append(run_id)
        if run_id == "s2_bad":
            raise RuntimeError("the checks failed")
        return {}

    monkeypatch.setattr(rebuild_metrics, "connect", lambda: nullcontext())

    failed = rebuild_metrics.rebuild(tmp_path, recompute=fake_collect)

    assert failed == ["s2_bad"]
    assert rebuilt == ["s1_ok", "s2_bad"]
