CREATE SCHEMA IF NOT EXISTS pipeline_control;

CREATE TABLE IF NOT EXISTS pipeline_control.run_log (
    run_id          TEXT PRIMARY KEY,          -- Airflow run_id, one row per run (overwritten on rerun)
    pipeline_name   TEXT        NOT NULL,      -- e.g. yellow_taxi
    loading_date    DATE        NOT NULL,      -- first day of the month being loaded
    source_count    BIGINT,
    cleansed_count  BIGINT,
    error_count     BIGINT,
    status          TEXT        NOT NULL CHECK (status IN ('started', 'success', 'failed')),
    started_time    TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_time   TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_run_log_pipeline
    ON pipeline_control.run_log (pipeline_name, status, loading_date);
