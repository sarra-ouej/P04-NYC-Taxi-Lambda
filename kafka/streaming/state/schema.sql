-- P04 Streaming Engine - SQLite State Store schema
-- Gate 1 / Phase 1
-- Seven tables; run-scoped state; MR1/MR2 remain untouched.
-- Timestamp convention: ISO-8601 consistently formatted values; event timestamps
-- must use one timezone convention per run (do not mix naive/aware timestamps).
-- Decimal sums are stored as TEXT and validated/calculated in Python Decimal.

PRAGMA foreign_keys = ON;


CREATE TABLE IF NOT EXISTS replay_metadata (
    run_id              TEXT PRIMARY KEY,
    source_file         TEXT NOT NULL,
    dataset_period      TEXT NOT NULL,
    replay_mode         TEXT NOT NULL CHECK (replay_mode IN ('FAST', 'REAL_TIME', 'TEST')),
    status              TEXT NOT NULL CHECK (status IN ('CREATED', 'RUNNING', 'INTERRUPTED', 'COMPLETED', 'FAILED')),
    started_at          TEXT,
    ended_at            TEXT,
    expected_count      INTEGER CHECK (expected_count IS NULL OR expected_count >= 0),
    processed_count     INTEGER NOT NULL DEFAULT 0 CHECK (processed_count >= 0),
    rejected_count      INTEGER NOT NULL DEFAULT 0 CHECK (rejected_count >= 0),
    finalized_count     INTEGER NOT NULL DEFAULT 0 CHECK (finalized_count >= 0),
    created_at          TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at          TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);


CREATE TABLE IF NOT EXISTS streaming_state (
    run_id                  TEXT PRIMARY KEY REFERENCES replay_metadata(run_id) ON DELETE CASCADE,
    max_event_time           TEXT,
    global_watermark          TEXT,
    allowed_lateness_seconds  INTEGER NOT NULL DEFAULT 120 CHECK (allowed_lateness_seconds >= 0),
    engine_status            TEXT NOT NULL DEFAULT 'INITIALIZED'
                             CHECK (engine_status IN ('INITIALIZED', 'RUNNING', 'DRAINING', 'INTERRUPTED', 'COMPLETED', 'FAILED')),
    replay_mode              TEXT NOT NULL CHECK (replay_mode IN ('FAST', 'REAL_TIME', 'TEST')),
    last_checkpoint_at        TEXT,
    updated_at                TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);


CREATE TABLE IF NOT EXISTS active_windows (
    run_id              TEXT NOT NULL REFERENCES replay_metadata(run_id) ON DELETE CASCADE,
    pu_location_id      INTEGER NOT NULL CHECK (pu_location_id > 0),
    window_date         TEXT NOT NULL,
    window_hour         INTEGER NOT NULL CHECK (window_hour BETWEEN 0 AND 23),
    window_start        TEXT NOT NULL,
    window_end          TEXT NOT NULL,
    count               INTEGER NOT NULL DEFAULT 0 CHECK (count >= 0),
    sum_duration        TEXT NOT NULL DEFAULT '0',
    sum_distance        TEXT NOT NULL DEFAULT '0',
    min_event_time      TEXT,
    max_event_time      TEXT,
    updated_at          TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (run_id, pu_location_id, window_date, window_hour),
    CHECK (window_start < window_end)
);

CREATE INDEX IF NOT EXISTS idx_active_windows_end
    ON active_windows (run_id, window_end);


CREATE TABLE IF NOT EXISTS observations (
    observation_id      TEXT PRIMARY KEY,
    run_id              TEXT NOT NULL REFERENCES replay_metadata(run_id) ON DELETE CASCADE,
    pu_location_id      INTEGER NOT NULL CHECK (pu_location_id > 0),
    window_date         TEXT NOT NULL,
    day_of_week        TEXT NOT NULL CHECK (day_of_week IN ('Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday', 'Sunday')),
    window_hour         INTEGER NOT NULL CHECK (window_hour BETWEEN 0 AND 23),
    window_start        TEXT NOT NULL,
    window_end          TEXT NOT NULL,
    count               INTEGER NOT NULL CHECK (count > 0),
    sum_duration        TEXT NOT NULL,
    sum_distance        TEXT NOT NULL,
    min_event_time      TEXT,
    max_event_time      TEXT,
    finalized_at        TEXT NOT NULL,
    finalization_reason  TEXT NOT NULL CHECK (finalization_reason IN ('WATERMARK', 'END_OF_REPLAY')),
    UNIQUE (run_id, pu_location_id, window_date, window_hour),
    CHECK (window_start < window_end)
);
CREATE INDEX IF NOT EXISTS idx_observations_run_time
    ON observations (run_id, window_start);


CREATE TABLE IF NOT EXISTS alerts (
    observation_id      TEXT PRIMARY KEY REFERENCES observations(observation_id) ON DELETE CASCADE,
    status             TEXT NOT NULL CHECK (status IN ('NORMAL', 'HIGH DEMAND', 'INSUFFICIENT REFERENCE')),
    observed            TEXT NOT NULL,
    expected            TEXT,
    difference           TEXT,
    score_percent        TEXT,
    threshold_percent    TEXT NOT NULL,
    explanation          TEXT NOT NULL,
    created_at           TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_alerts_status
    ON alerts (status);


CREATE TABLE IF NOT EXISTS kafka_offsets (
    run_id              TEXT NOT NULL REFERENCES replay_metadata(run_id) ON DELETE CASCADE,
    topic               TEXT NOT NULL,
    partition_id         INTEGER NOT NULL CHECK (partition_id >= 0),
    next_offset          INTEGER NOT NULL CHECK (next_offset >= 0),
    updated_at           TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (run_id, topic, partition_id)
);


CREATE TABLE IF NOT EXISTS partition_state (
    run_id              TEXT NOT NULL REFERENCES replay_metadata(run_id) ON DELETE CASCADE,
    topic               TEXT NOT NULL,
    partition_id         INTEGER NOT NULL CHECK (partition_id >= 0),
    max_event_time      TEXT,
    local_watermark     TEXT,
    last_activity_at    TEXT,
    is_idle              INTEGER NOT NULL DEFAULT 0 CHECK (is_idle IN (0, 1)),
    updated_at           TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (run_id, topic, partition_id)
);


CREATE TABLE IF NOT EXISTS late_events (
    late_event_id       INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id              TEXT NOT NULL REFERENCES replay_metadata(run_id) ON DELETE CASCADE,
    topic               TEXT NOT NULL,
    partition_id         INTEGER NOT NULL CHECK (partition_id >= 0),
    kafka_offset         INTEGER NOT NULL CHECK (kafka_offset >= 0),
    event_id             TEXT,
    event_time           TEXT NOT NULL,
    pu_location_id      INTEGER NOT NULL CHECK (pu_location_id > 0),
    window_date         TEXT NOT NULL,
    window_hour         INTEGER NOT NULL CHECK (window_hour BETWEEN 0 AND 23),
    rejection_reason     TEXT NOT NULL,
    recorded_at          TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (run_id, topic, partition_id, kafka_offset)
);
CREATE INDEX IF NOT EXISTS idx_late_events_run_time
    ON late_events (run_id, event_time);


-- Recommended connection-level settings (apply in Python on each connection):
-- PRAGMA journal_mode = WAL;
-- PRAGMA synchronous = FULL;
-- PRAGMA busy_timeout = 5000;
-- PRAGMA foreign_keys = ON;
