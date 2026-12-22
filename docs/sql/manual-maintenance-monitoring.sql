-- Read-only pgAdmin verification. No migrations, grants or history repair.
-- Highlight and execute any complete SELECT independently (include WITH for
-- the CTE query). BEGIN/ROLLBACK are only needed for the full-script wrapper.
-- Legitimate manual skips need separate interpretation from automated ETL
-- completeness reporting; the final query exposes successful runs with skips.
BEGIN TRANSACTION READ ONLY;

-- Most recent manual execution.
SELECT run_id, runner, schedule_name, trigger_kind, requested_at,
       started_at, finished_at, status, expected_jobs
FROM monitoring.etl_runs
WHERE runner = 'datamart-scripts'
ORDER BY requested_at DESC, run_id DESC
LIMIT 1;

-- Modules in the most recent manual execution. To inspect an older run,
-- replace the CTE ORDER BY/LIMIT with AND run_id = 'chosen UUID'::uuid.
WITH recent AS (
    SELECT run_id FROM monitoring.etl_runs
    WHERE runner = 'datamart-scripts'
    ORDER BY requested_at DESC, run_id DESC LIMIT 1
)
SELECT j.run_id, j.position, j.job_name, j.status,
       j.started_at, j.finished_at, j.error_code
FROM monitoring.etl_job_runs j
JOIN recent r USING (run_id)
ORDER BY j.position;

-- Last successful execution per module, even if a later module failed.
-- Warning/no-change completions are successes; error_code distinguishes them.
SELECT DISTINCT ON (j.job_name)
       j.job_name, j.run_id, j.finished_at, j.error_code, r.status AS parent_status
FROM monitoring.etl_job_runs j
JOIN monitoring.etl_runs r USING (run_id)
WHERE r.runner = 'datamart-scripts' AND j.status = 'success'
ORDER BY j.job_name, j.finished_at DESC, j.run_id DESC;

-- Recent warning, skipped and no-change outcomes.
SELECT r.run_id, r.requested_at, r.status AS parent_status,
       j.position, j.job_name, j.status, j.error_code, j.started_at, j.finished_at
FROM monitoring.etl_runs r
JOIN monitoring.etl_job_runs j USING (run_id)
WHERE r.runner = 'datamart-scripts'
  AND (j.status = 'skipped' OR j.error_code IN ('MODULE_WARNING', 'ALREADY_PUBLISHED', 'NO_CHANGE'))
ORDER BY r.requested_at DESC, j.position
LIMIT 200;

-- Failed and interrupted manual runs and their individual outcomes.
SELECT r.run_id, r.requested_at, r.status AS parent_status,
       j.position, j.job_name, j.status AS job_status, j.error_code
FROM monitoring.etl_runs r
LEFT JOIN monitoring.etl_job_runs j USING (run_id)
WHERE r.runner = 'datamart-scripts'
  AND (r.status IN ('failed', 'interrupted') OR j.status IN ('failed', 'interrupted'))
ORDER BY r.requested_at DESC, j.position
LIMIT 200;

-- Open or inconsistent execution records, not automatically classified as stale.
-- Legitimate completed skips are terminal and are not considered open here.
SELECT r.run_id, r.requested_at, r.started_at, r.finished_at, r.status,
       r.expected_jobs, count(j.position) AS recorded_jobs,
       count(*) FILTER (WHERE j.status IN ('pending','running')) AS open_jobs
FROM monitoring.etl_runs r
LEFT JOIN monitoring.etl_job_runs j USING (run_id)
WHERE r.runner = 'datamart-scripts'
GROUP BY r.run_id
HAVING r.status IN ('waiting','running')
    OR count(j.position) <> r.expected_jobs
    OR count(*) FILTER (WHERE j.status IN ('pending','running')) > 0
ORDER BY r.requested_at DESC;

-- Successful manual runs with skips: the generic history view may call these
-- incomplete. Use controlled codes when building the separate manual report.
SELECT r.run_id, r.finished_at, j.position, j.job_name, j.error_code
FROM monitoring.etl_runs r
JOIN monitoring.etl_job_runs j USING (run_id)
WHERE r.runner = 'datamart-scripts' AND r.status = 'success' AND j.status = 'skipped'
ORDER BY r.finished_at DESC, j.position
LIMIT 200;

ROLLBACK;
