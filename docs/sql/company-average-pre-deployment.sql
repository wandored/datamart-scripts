-- DataMart-V2 read-only baseline before the additive migrations.
BEGIN TRANSACTION READ ONLY;

SELECT week_index, run_id, execution_status, calculation_version,
       source_revision, snapshot_basis
FROM reporting.weekly_cost_runs
WHERE week_index IN (415, 416)
ORDER BY week_index, started_at;

SELECT table_name, ordinal_position, column_name, data_type
FROM information_schema.columns
WHERE table_schema = 'reporting'
  AND table_name IN ('v_menu_recipe_history', 'v_menu_ingredient_history',
      'v_menu_recipe_ingredients', 'v_menu_daily', 'v_cogs_theoretical_menu_weekly')
ORDER BY table_name, ordinal_position;

-- Save these hashes and compare with company-average-post-deployment.sql.
-- Theoretical recipe cost view is intentionally extended, so it is excluded.
SELECT c.relname, md5(pg_get_viewdef(c.oid, true)) AS definition_hash
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'reporting' AND c.relkind = 'v'
  AND (c.relname ILIKE '%cogs%' OR c.relname ILIKE '%inventory%')
  AND c.relname <> 'v_cogs_theoretical_menu_weekly'
ORDER BY c.relname;

COMMIT;
