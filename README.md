# Evaluating Post-Allowed-Lateness Batch Reconciliation for Event-Time Taxi-Zone Aggregation in Apache Flink

Experimental artefact repository for the MSc Computer Science project evaluating the trade-offs among publication freshness, aggregate accuracy, native late-event correction, and post-allowed-lateness batch reconciliation in a hybrid Apache Flink and PySpark pipeline.

## Repository Layout

| Path | Description |
|---|---|
| `replay/` | Dataset preparation (`prepare_dataset.py`), deterministic delay-plan generation (`planning/`), and scheduled Kafka replay (`kafka/`) |
| `reference/` | Independent DuckDB reference aggregation (`build_reference.py`) |
| `flink/` | PyFlink event-time tumbling-window job (`job.py`), sinks (`sinks.py`), and Flink unit tests (`flink/tests/`) |
| `database/` | PostgreSQL schema (`schema.sql`) |
| `reconciliation/` | PostgreSQL run bookkeeping (`db.py`), output loader (`loader.py`), PySpark batch recount (`spark_job.py`), and orchestration (`reconcile.py`) |
| `experiments/` | Single-run runner (`run_experiment.py`), 54-run campaign runner (`run_campaign.py`), metric calculation (`collect_metrics.py`), metric rebuild (`rebuild_metrics.py`), and summary-table generation (`analyse_results.py`) |
| `results/` | Complete outputs and summary tables for all 54 experimental runs — see [`results/README.md`](results/README.md) for full details |
| `data/` | Dataset and replay-plan manifests (`data/prepared/dataset_manifest.json`, `data/reference/reference_manifest.json`, `data/replay-plans/*.json`) |
| `tests/` | Automated unit tests (`pytest`) |
| `docs/` | Supplementary technical notes (`data-preparation.md`) |
| `docker-compose.yml` | Local single-broker Apache Kafka (`4.4.0`) and PostgreSQL (`17`) services |

## Quick Verification for Examiners

1. **Inspect Chapter 5 summary tables directly** in `results/summary/`:
   - `all_runs.csv` / `all_runs.json` (all 54 completed runs)
   - `publication_latency.csv`, `accuracy.csv`, `late_event_handling.csv`, `reconciliation_cost.csv` (18 factorial settings with means and between-repetition standard deviations)
2. **Reproduce the summary tables from the 54 run-level `metrics.json` files** (no Docker or database required):
   ```bash
   poetry install --with dev
   poetry run python -m experiments.analyse_results
   ```
3. **Run the unit test suite**:
   ```bash
   poetry run pytest
   ```
4. **Inspect individual run evidence** in `results/runs/<run_id>/` (see [`results/README.md`](results/README.md) for file definitions and verification invariants).

## Full End-to-End Reproduction

### Prerequisites
- Python `3.12` (managed via Poetry; see `pyproject.toml` and `poetry.lock`)
- Python `3.11` virtual environment for PyFlink (`requirements-flink.txt`, `apache-flink==2.0.2`)
- Docker Desktop (for Apache Kafka `4.4.0` and PostgreSQL `17`)
- Java 17 (for PyFlink and PySpark)

### Pipeline Stages

1. **Install dependencies and start infrastructure**:
   ```bash
   poetry install --with dev,kafka,spark
   docker compose up -d
   ```
2. **Prepare the frozen single-day dataset** (requires `data/raw/yellow_tripdata_2024-01.parquet` and `data/raw/taxi_zone_lookup.csv` from NYC TLC; SHA-256 checksum recorded in `data/prepared/dataset_manifest.json`):
   ```bash
   poetry run prepare-dataset
   ```
3. **Build independent DuckDB reference aggregates**:
   ```bash
   poetry run build-reference
   ```
4. **Generate deterministic replay schedules** (scenarios S1–S3 × 3 seeds):
   ```bash
   poetry run build-replay-plan
   ```
5. **Run a smoke test or the full 54-run campaign**:
   ```bash
   poetry run python -m experiments.smoke_run
   poetry run python -m experiments.run_campaign
   ```
6. **Recompute summary tables**:
   ```bash
   poetry run python -m experiments.analyse_results
   ```
