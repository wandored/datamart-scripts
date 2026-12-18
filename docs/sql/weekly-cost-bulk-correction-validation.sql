-- Read-only preflight and post-publication checks for the incident retry.
BEGIN TRANSACTION READ ONLY;

SELECT r.week_index, r.run_id, r.execution_status, r.calculation_version,
       r.source_revision, count(c.correction_id) AS corrections,
       max(c.corrected_at) AS latest_correction
FROM reporting.weekly_cost_runs r
LEFT JOIN reporting.weekly_cost_corrections c ON c.original_run_id = r.run_id
WHERE r.week_index IN (415, 416) AND r.execution_status = 'PUBLISHED'
GROUP BY r.week_index, r.run_id, r.execution_status,
         r.calculation_version, r.source_revision
ORDER BY r.week_index;

SELECT r.week_index, max(cal.date) AS week_end,
       (max(cal.date) + 7)::timestamp AT TIME ZONE 'America/New_York' AS locks_at,
       clock_timestamp() < ((max(cal.date) + 7)::timestamp
                           AT TIME ZONE 'America/New_York') AS window_open
FROM reporting.weekly_cost_runs r
JOIN core.calendar cal ON (cal.year, cal.period, cal.week) =
                          (r.fiscal_year, r.fiscal_period, r.fiscal_week)
WHERE r.week_index IN (415, 416) AND r.execution_status = 'PUBLISHED'
GROUP BY r.week_index ORDER BY r.week_index;

SELECT c.correction_id, c.original_run_id, c.corrected_at, c.operator_name,
       c.calculation_version, jsonb_array_length(c.changes) AS changed_rows
FROM reporting.weekly_cost_corrections c
JOIN reporting.weekly_cost_runs r ON r.run_id = c.original_run_id
WHERE r.week_index IN (415, 416)
ORDER BY r.week_index, c.corrected_at;

SELECT p.proname, position('weekly_correction_authorized' IN
       pg_get_functiondef(p.oid)) > 0 AS indexed_authorization_installed
FROM pg_proc p
WHERE p.oid IN (
    'reporting.publish_weekly_correction(uuid,uuid,text,jsonb)'::regprocedure,
    'reporting.protect_weekly_cost_snapshot()'::regprocedure)
ORDER BY p.proname;

SELECT tgrelid::regclass AS protected_table, tgname, tgenabled
FROM pg_trigger
WHERE tgrelid IN (
    'reporting.weekly_ingredient_cost'::regclass,
    'reporting.weekly_recipe_cost'::regclass,
    'reporting.weekly_recipe_ingredient_cost'::regclass)
  AND tgname IN ('protect_snapshot','protect_snapshot_truncate')
ORDER BY protected_table, tgname;

SELECT datname, temp_files, temp_bytes
FROM pg_stat_database WHERE datname = current_database();

-- No direct UPDATE privilege is needed by the runtime role. Inspect grants.
SELECT table_name, grantee, privilege_type
FROM information_schema.role_table_grants
WHERE table_schema = 'reporting'
  AND table_name IN ('weekly_ingredient_cost','weekly_recipe_cost',
                     'weekly_recipe_ingredient_cost','weekly_cost_corrections')
  AND privilege_type IN ('UPDATE','INSERT','DELETE')
ORDER BY table_name, grantee, privilege_type;

COMMIT;
