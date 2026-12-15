-- PostgreSQL storage for the reconciliation experiments. Every run keeps its
-- own rows, separated by run_id, so runs do not need a database reset.

CREATE TABLE IF NOT EXISTS runs (
    run_id               text PRIMARY KEY,
    scenario             text NOT NULL,
    repetition           integer NOT NULL,
    watermark_bound_ms   integer NOT NULL,
    allowed_lateness_ms  integer NOT NULL,
    input_topic          text NOT NULL,
    event_limit          integer,
    status               text NOT NULL,
    started_at_utc       timestamptz NOT NULL,
    finished_at_utc      timestamptz,
    replay_start_utc     timestamptz,
    schedule_sha256      text,
    error                text,

    CONSTRAINT runs_scenario_check CHECK (scenario IN ('S1', 'S2', 'S3'))
);

-- Every window result Flink emitted, in the order it was emitted.
CREATE TABLE IF NOT EXISTS window_emissions (
    run_id               text NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
    kafka_offset         bigint NOT NULL,
    pickup_location_id   integer NOT NULL,
    window_start_utc     timestamptz NOT NULL,
    window_end_utc       timestamptz NOT NULL,
    pickup_count         bigint NOT NULL,
    emitted_at_utc       timestamptz NOT NULL,
    watermark_utc        timestamptz NOT NULL,

    PRIMARY KEY (run_id, kafka_offset)
);

-- Events Flink left out because they arrived after the allowed lateness.
CREATE TABLE IF NOT EXISTS late_events (
    run_id                       text NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
    kafka_offset                 bigint NOT NULL,
    event_id                     text NOT NULL,
    pickup_location_id           integer NOT NULL,
    event_time_utc               timestamptz NOT NULL,
    artificial_delay_ms          integer NOT NULL,
    scheduled_arrival_offset_ms  bigint NOT NULL,
    replay_sequence              bigint NOT NULL,

    PRIMARY KEY (run_id, kafka_offset)
);

-- Events that arrived behind the watermark. Flink counts most of them without
-- any sign, so the job reports them itself.
CREATE TABLE IF NOT EXISTS watermark_late_events (
    run_id                       text NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
    kafka_offset                 bigint NOT NULL,
    event_id                     text NOT NULL,
    pickup_location_id           integer NOT NULL,
    event_time_utc               timestamptz NOT NULL,
    watermark_utc                timestamptz NOT NULL,
    artificial_delay_ms          integer NOT NULL,
    scheduled_arrival_offset_ms  bigint NOT NULL,
    replay_sequence              bigint NOT NULL,

    PRIMARY KEY (run_id, kafka_offset)
);

-- What is published for readers: one row per zone and window.
CREATE TABLE IF NOT EXISTS zone_window_counts (
    run_id                text NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
    pickup_location_id    integer NOT NULL,
    window_start_utc      timestamptz NOT NULL,
    pickup_count          bigint NOT NULL,
    flink_pickup_count    bigint,
    emission_count        integer NOT NULL DEFAULT 0,
    first_emitted_at_utc  timestamptz,
    last_emitted_at_utc   timestamptz,
    writer                text NOT NULL,
    reconciled_at_utc     timestamptz,

    PRIMARY KEY (run_id, pickup_location_id, window_start_utc),

    CONSTRAINT zone_window_counts_writer_check
        CHECK (writer IN ('flink', 'reconciliation'))
);

-- Cost and outcome of each reconciliation. Starting Spark and recounting are
-- timed separately, because starting up dominates the cost of a small job.
CREATE TABLE IF NOT EXISTS reconciliation_runs (
    run_id                    text PRIMARY KEY REFERENCES runs(run_id) ON DELETE CASCADE,
    started_at_utc            timestamptz NOT NULL,
    finished_at_utc           timestamptz NOT NULL,
    wall_seconds              double precision NOT NULL,
    cpu_seconds               double precision NOT NULL,
    late_event_count          integer NOT NULL,
    affected_pair_count       integer NOT NULL,
    recomputed_source_rows    bigint NOT NULL,
    spark_master              text NOT NULL,
    spark_start_seconds       double precision NOT NULL,
    spark_recount_seconds     double precision NOT NULL
);

-- Check of the reconciled counts against the DuckDB reference.
CREATE TABLE IF NOT EXISTS verifications (
    run_id                   text PRIMARY KEY REFERENCES runs(run_id) ON DELETE CASCADE,
    checked_at_utc           timestamptz NOT NULL,
    reference_pair_count     integer NOT NULL,
    mismatched_pair_count    integer NOT NULL,
    extra_pair_count         integer NOT NULL
);
