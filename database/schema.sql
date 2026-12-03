-- Published 15-minute pickup counts per taxi zone. The stream job creates
-- rows; the reconciliation job overwrites the rows affected by dropped events.
CREATE TABLE zone_window_counts (
    pickup_location_id integer NOT NULL,
    window_start_utc   timestamptz NOT NULL,
    pickup_count       bigint NOT NULL,
    writer             text NOT NULL,

    PRIMARY KEY (pickup_location_id, window_start_utc),

    CONSTRAINT zone_window_counts_writer_check
        CHECK (writer IN ('flink', 'reconciliation'))
);
