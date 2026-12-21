-- G3 F3 Historian Schema for TimescaleDB (PostgreSQL 17 + TimescaleDB 2.x)
-- ADR-309: Hypertables, 1-minute Continuous Aggregates, Columnar Compression, and Retention Policies.

CREATE EXTENSION IF NOT EXISTS timescaledb;

-- 1. Raw telemetry hypertable (idempotent on tag_path, source_ts, seq)
CREATE TABLE IF NOT EXISTS samples (
    tag_path        TEXT            NOT NULL,
    source_ts       TIMESTAMPTZ     NOT NULL,
    server_ts       TIMESTAMPTZ     NOT NULL,
    seq             BIGINT          NOT NULL,
    value_num       DOUBLE PRECISION NULL,
    value_text      TEXT            NULL,
    quality         SMALLINT        NOT NULL, -- 0=Good, 1=Uncertain, 2=Bad
    unit            TEXT            NULL,
    g1_asset_code   TEXT            NULL,
    is_historical   BOOLEAN         NOT NULL DEFAULT FALSE,
    PRIMARY KEY (tag_path, source_ts, seq)
);

SELECT create_hypertable(
    'samples',
    by_range('source_ts', INTERVAL '1 day'),
    if_not_exists => TRUE
);

CREATE INDEX IF NOT EXISTS idx_samples_asset_ts ON samples (g1_asset_code, source_ts DESC)
    WHERE g1_asset_code IS NOT NULL;

-- 2. Columnar compression policy (segment by tag_path, order by source_ts DESC)
ALTER TABLE samples SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'tag_path',
    timescaledb.compress_orderby = 'source_ts DESC, seq DESC'
);

SELECT add_compression_policy('samples', INTERVAL '1 day', if_not_exists => TRUE);

-- 3. Retention policy: keep raw 1 Hz samples for 90 days (1m rollups kept for 2 years)
SELECT add_retention_policy('samples', INTERVAL '90 days', if_not_exists => TRUE);

-- 4. Continuous Aggregate at 1-minute resolution for sub-500ms 1-day x 500-tag queries
CREATE MATERIALIZED VIEW IF NOT EXISTS samples_1m
WITH (timescaledb.continuous) AS
SELECT
    tag_path,
    time_bucket(INTERVAL '1 minute', source_ts) AS bucket,
    AVG(value_num)                              AS avg_val,
    MIN(value_num)                              AS min_val,
    MAX(value_num)                              AS max_val,
    last(value_num, source_ts)                  AS last_val,
    COUNT(*)                                    AS sample_count
FROM samples
WHERE value_num IS NOT NULL AND quality <> 2
GROUP BY tag_path, bucket
WITH NO DATA;

-- Refresh policy covers a 7-day lookback window so late store-and-forward batches recalculate aggregates
SELECT add_continuous_aggregate_policy(
    'samples_1m',
    start_offset      => INTERVAL '7 days',
    end_offset        => INTERVAL '1 minute',
    schedule_interval => INTERVAL '1 minute',
    if_not_exists     => TRUE
);

SELECT add_retention_policy('samples_1m', INTERVAL '730 days', if_not_exists => TRUE);

-- 5. Machine state transitions hypertable for OEE and Six Big Losses
CREATE TABLE IF NOT EXISTS machine_state_events (
    machine_id      TEXT            NOT NULL,
    line_id         TEXT            NOT NULL,
    event_ts        TIMESTAMPTZ     NOT NULL,
    state           SMALLINT        NOT NULL, -- 0=Running, 1=Idle, 2=PlannedStop, 3=UnplannedStop, 4=Microstop
    reason          TEXT            NULL,
    PRIMARY KEY (machine_id, event_ts)
);

SELECT create_hypertable(
    'machine_state_events',
    by_range('event_ts', INTERVAL '7 days'),
    if_not_exists => TRUE
);

CREATE INDEX IF NOT EXISTS idx_machine_states_line_ts ON machine_state_events (line_id, event_ts DESC);
