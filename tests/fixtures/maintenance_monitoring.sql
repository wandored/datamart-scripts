-- Disposable-test contract only. Never apply to an existing/production database.
CREATE SCHEMA monitoring;
CREATE TABLE monitoring.etl_runs (
    run_id uuid PRIMARY KEY,
    runner text NOT NULL,
    schedule_name text NOT NULL,
    trigger_kind text NOT NULL CHECK (trigger_kind IN ('scheduled','manual','replay')),
    requested_at timestamptz NOT NULL,
    started_at timestamptz,
    finished_at timestamptz,
    status text NOT NULL CHECK (status IN ('waiting','running','success','failed','interrupted')),
    expected_jobs integer NOT NULL CHECK (expected_jobs > 0),
    CHECK ((status='waiting' AND started_at IS NULL AND finished_at IS NULL)
        OR (status='running' AND started_at IS NOT NULL AND finished_at IS NULL)
        OR (status='success' AND started_at IS NOT NULL AND finished_at IS NOT NULL)
        OR (status IN ('failed','interrupted') AND finished_at IS NOT NULL)),
    CHECK (started_at IS NULL OR started_at >= requested_at),
    CHECK (finished_at IS NULL OR finished_at >= requested_at),
    CHECK (finished_at IS NULL OR started_at IS NULL OR finished_at >= started_at)
);
CREATE TABLE monitoring.etl_job_runs (
    run_id uuid NOT NULL REFERENCES monitoring.etl_runs(run_id),
    position integer NOT NULL CHECK (position >= 1),
    job_name text NOT NULL,
    status text NOT NULL CHECK (status IN ('pending','running','success','failed','skipped','interrupted')),
    started_at timestamptz,
    finished_at timestamptz,
    error_code varchar(80),
    PRIMARY KEY (run_id, position),
    CHECK ((status='pending' AND started_at IS NULL AND finished_at IS NULL)
        OR (status='running' AND started_at IS NOT NULL AND finished_at IS NULL)
        OR (status='skipped' AND started_at IS NULL AND finished_at IS NOT NULL)
        OR (status IN ('success','failed','interrupted') AND started_at IS NOT NULL AND finished_at IS NOT NULL)),
    CHECK (finished_at IS NULL OR started_at IS NULL OR finished_at >= started_at)
);
