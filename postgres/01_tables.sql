-- Sinks written by the Flink job. run_label separates experiment runs.
CREATE TABLE hourly_pm25 (
    run_label     TEXT,
    station_id    BIGINT,
    station       TEXT,
    country       TEXT,
    window_start  TIMESTAMP,
    pm25          DOUBLE PRECISION,
    n_events      BIGINT,           -- > 1 means duplicates arrived for this hour
    last_sent_at  BIGINT,           -- producer clock, epoch ms
    processed_at  TIMESTAMP         -- Flink clock when the result was emitted (UTC)
);

CREATE TABLE alerts (
    run_label     TEXT,
    station_id    BIGINT,
    station       TEXT,
    country       TEXT,
    window_start  TIMESTAMP,
    window_end    TIMESTAMP,
    pm25_24h      DOUBLE PRECISION,
    hours         BIGINT,
    last_sent_at  BIGINT,
    processed_at  TIMESTAMP
);
