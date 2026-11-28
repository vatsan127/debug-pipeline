CREATE DATABASE IF NOT EXISTS debug_pipeline;

CREATE USER IF NOT EXISTS user IDENTIFIED BY 'password';

GRANT SELECT, INSERT, ALTER UPDATE ON debug_pipeline.* TO user;

CREATE TABLE IF NOT EXISTS debug_pipeline.general_logs
(
    thread_name     String,
    application     LowCardinality(String),
    instance_name   LowCardinality(String),
    log_level       LowCardinality(String),
    timestamp       DateTime('Asia/Kolkata'),
    sequence_number UInt64,
    trace_id        String,
    commit_id       String DEFAULT '',
    branch          LowCardinality(String) DEFAULT '',
    log_details     String
)
ENGINE = MergeTree
PARTITION BY toDate(timestamp)
ORDER BY (trace_id, timestamp, sequence_number)
TTL toDateTime(timestamp) + INTERVAL 3 DAY;

CREATE TABLE IF NOT EXISTS debug_pipeline.error_logs
(
    thread_name     String,
    application     LowCardinality(String),
    instance_name   LowCardinality(String),
    log_level       LowCardinality(String),
    timestamp       DateTime('Asia/Kolkata'),
    sequence_number UInt64,
    trace_id        String,
    commit_id       String DEFAULT '',
    branch          LowCardinality(String) DEFAULT '',
    log_details     String,
    fingerprint     String DEFAULT '',
    retry_count     UInt8 DEFAULT 0,
    debug_status    LowCardinality(String) DEFAULT 'PENDING'
)
ENGINE = MergeTree
PARTITION BY toDate(timestamp)
ORDER BY (trace_id, timestamp, sequence_number)
TTL toDateTime(timestamp) + INTERVAL 14 DAY
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

CREATE TABLE IF NOT EXISTS debug_pipeline.error_rca
(
    fingerprint     String,
    application     LowCardinality(String),
    exception_class String,
    rca             String,
    jira_id         String DEFAULT '',
    created_at      DateTime('Asia/Kolkata'),
    updated_at      DateTime('Asia/Kolkata')
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY fingerprint;
