-- Bronze -> Silver -> Gold analytical schema for DataPulse-ETL (DuckDB)

CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id VARCHAR PRIMARY KEY,
    batch_name VARCHAR NOT NULL,
    started_at TIMESTAMP NOT NULL,
    duration_ms DOUBLE NOT NULL,
    bronze_rows INTEGER NOT NULL,
    valid_rows INTEGER NOT NULL,
    quarantined_rows INTEGER NOT NULL,
    duplicate_rows INTEGER NOT NULL,
    silver_upserted INTEGER NOT NULL,
    quality_score_pct DOUBLE NOT NULL,
    alerts_triggered INTEGER NOT NULL,
    status VARCHAR NOT NULL
);

CREATE TABLE IF NOT EXISTS bronze_raw_batches (
    batch_name VARCHAR NOT NULL,
    row_number INTEGER NOT NULL,
    ingested_at TIMESTAMP NOT NULL,
    raw_payload_json VARCHAR NOT NULL,
    PRIMARY KEY (batch_name, row_number)
);

CREATE TABLE IF NOT EXISTS quarantine_records (
    batch_name VARCHAR NOT NULL,
    row_number INTEGER NOT NULL,
    event_id VARCHAR,
    failure_reason VARCHAR NOT NULL,
    raw_payload_json VARCHAR NOT NULL,
    quarantined_at TIMESTAMP NOT NULL,
    PRIMARY KEY (batch_name, row_number)
);

CREATE TABLE IF NOT EXISTS silver_telemetry (
    event_id VARCHAR PRIMARY KEY,
    batch_name VARCHAR NOT NULL,
    event_ts TIMESTAMP NOT NULL,
    event_date DATE NOT NULL,
    event_hour TIMESTAMP NOT NULL,
    fab_line VARCHAR NOT NULL,
    tool_id VARCHAR NOT NULL,
    lot_id VARCHAR NOT NULL,
    temperature_c DOUBLE NOT NULL,
    pressure_mbar DOUBLE NOT NULL,
    defect_density DOUBLE NOT NULL,
    yield_pct DOUBLE NOT NULL,
    ingested_at TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS gold_tool_hourly_kpis (
    tool_id VARCHAR NOT NULL,
    fab_line VARCHAR NOT NULL,
    event_hour TIMESTAMP NOT NULL,
    sample_count INTEGER NOT NULL,
    avg_temperature_c DOUBLE NOT NULL,
    avg_pressure_mbar DOUBLE NOT NULL,
    avg_defect_density DOUBLE NOT NULL,
    avg_yield_pct DOUBLE NOT NULL,
    rolling_temp_mean DOUBLE,
    rolling_temp_std DOUBLE,
    rolling_yield_mean DOUBLE,
    rolling_yield_std DOUBLE,
    rolling_defect_mean DOUBLE,
    rolling_defect_std DOUBLE,
    PRIMARY KEY (tool_id, event_hour)
);

CREATE TABLE IF NOT EXISTS gold_daily_yield_summary (
    event_date DATE NOT NULL,
    fab_line VARCHAR NOT NULL,
    total_events INTEGER NOT NULL,
    distinct_lots INTEGER NOT NULL,
    avg_yield_pct DOUBLE NOT NULL,
    min_yield_pct DOUBLE NOT NULL,
    avg_defect_density DOUBLE NOT NULL,
    avg_temperature_c DOUBLE NOT NULL,
    PRIMARY KEY (event_date, fab_line)
);

CREATE TABLE IF NOT EXISTS anomaly_alerts (
    alert_id VARCHAR PRIMARY KEY,
    created_at TIMESTAMP NOT NULL,
    batch_name VARCHAR NOT NULL,
    category VARCHAR NOT NULL,
    severity VARCHAR NOT NULL,
    tool_id VARCHAR,
    metric_name VARCHAR NOT NULL,
    observed_value DOUBLE NOT NULL,
    baseline_mean DOUBLE,
    baseline_std DOUBLE,
    z_score DOUBLE,
    message VARCHAR NOT NULL
);
