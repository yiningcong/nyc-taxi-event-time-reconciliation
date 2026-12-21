# Experimental results

This directory holds the outputs and summaries of the experimental campaign for
the MSc project *Evaluating Post-Allowed-Lateness Batch Reconciliation for
Event-Time Taxi-Zone Aggregation in Apache Flink*.

## Campaign

The campaign has 54 completed streaming runs:

- three arrival-delay scenarios: S1 (low disorder), S2 (high, spread over all
  zones) and S3 (high, concentrated in the busiest zones);
- three watermark bounds: 30 s, 2 min and 5 min;
- two allowed-lateness settings: 0 s and 5 min;
- three repetitions of each of the 18 settings.

The runs were executed in a randomised order, recorded in
`campaign_order.json` together with the seed that produced it.

## Layout

| Path | Content |
|---|---|
| `campaign_order.json` | The order in which the 54 runs were executed |
| `runs/<run_id>/` | The outputs of one run |
| `summary/all_runs.csv`, `summary/all_runs.json` | Every figure of every run, one row per run |
| `summary/publication_latency.csv` | Publication delay per setting |
| `summary/accuracy.csv` | Aggregate error before and after reconciliation per setting |
| `summary/late_event_handling.csv` | Delayed records, late events, publications and recovery per setting |
| `summary/reconciliation_cost.csv` | Time and volume of the batch reconciliation per setting |

A run is named `<scenario>_rep<repetition>_b<bound>_l<lateness>`, for example
`s2_rep01_b30s_l5m`: scenario S2, first repetition, 30 s bound, 5 min of
allowed lateness.

### Files in a run folder

The public Git repository tracks `metrics.json` for each of the 54 runs
(sufficient to reproduce all summary tables in `results/summary/`). The full
set of run-level files below is included in the university submission archive.

| File | Content |
|---|---|
| `metrics.json` | The run's settings and all figures calculated from the files below |
| `window_results.jsonl` | Every window result Flink published, in order, with the count, the time, the watermark and the window's running count of late events |
| `late_events.jsonl` | Every event Flink sent to the late-data side output, one per line |
| `publication_delays.parquet` | The publication delay of each zone-window |
| `<schedule>_taxi-<run_id>_delivery.json` | Replay summary: how many events were sent, replay start and end, replay speed and the schedule's checksum |
| `<schedule>_taxi-<run_id>_delivery.csv.gz` | Every event the replay sent, with its event ID, artificial delay, scheduled and actual send time; stored gzip-compressed |
| `reconciliation/affected_pairs.json` | The zone-windows the batch job recomputed |
| `reconciliation/recomputed_counts.json` | The counts the batch job produced |

Not kept in the repository: Flink's log (`flink-log/`), the runner's log
(`runner.log`), Spark's log (`reconciliation/spark.log`) and the folder of the
short smoke test (`*-first3000`). They can be produced again by
`poetry run python -m experiments.smoke_run`.

## Reproducing the summary tables

The summary tables are derived from the `metrics.json` files alone:

```
poetry run python -m experiments.analyse_results
```

A run's `metrics.json` can be recalculated from its other files with
`poetry run python -m experiments.rebuild_metrics`, which also repeats the
checks below. That command needs the run loaded in PostgreSQL.

Each `summary/*.csv` table other than `all_runs.csv` has one row per setting.
Each measure appears twice: the mean over the three repetitions, and a column
ending in `_sd_between_repetitions` with their standard deviation.

## Data and verification

The experiments use NYC Yellow Taxi trips of 23 January 2024: 99,891 pickups in
228 zones. The manifests are `data/prepared/dataset_manifest.json` and
`data/reference/reference_manifest.json`. The source dataset is not part of the
repository; its checksum is recorded in the manifests. The replay schedules are
described by the manifests in `data/replay-plans/`.

The reference aggregates were produced independently with DuckDB. Every run
was checked automatically before its metrics were accepted:

- every delivered event was either counted by Flink or sent to the side output;
- the late events the windows counted agree with the results the late events
  caused;
- after reconciliation the counts match the reference exactly;
- Flink kept up with the replay, so publication delays are not inflated by a
  backlog.
