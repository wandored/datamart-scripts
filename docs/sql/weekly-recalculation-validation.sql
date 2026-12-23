-- Read-only, DataMart-V2. All anomaly queries should return zero rows.
BEGIN READ ONLY;
SELECT fiscal_year,fiscal_period,fiscal_week,count(*)
FROM reporting.weekly_cost_runs WHERE is_current
GROUP BY 1,2,3 HAVING count(*) <> 1;
SELECT fiscal_year,fiscal_period,fiscal_week
FROM reporting.weekly_cost_runs GROUP BY 1,2,3
HAVING bool_or(execution_status='PUBLISHED') AND count(*) FILTER (WHERE is_current) <> 1;
SELECT run_id FROM reporting.weekly_cost_runs
WHERE is_current AND (execution_status <> 'PUBLISHED' OR price_cutoff IS NULL OR price_cutoff > week_end);
SELECT i.run_id,i.restaurant_id,i.item_id FROM reporting.weekly_ingredient_cost i
JOIN reporting.weekly_cost_runs r USING(run_id)
WHERE i.invoice_date > r.price_cutoff OR i.inventory_date > r.price_cutoff
   OR i.fallback_newest_price_date > r.price_cutoff;
SELECT r.run_id FROM reporting.weekly_cost_runs r WHERE execution_status='PUBLISHED' AND
 (recipe_records <> (SELECT count(*) FROM reporting.weekly_recipe_cost c WHERE c.run_id=r.run_id)
  OR ingredient_records <> (SELECT count(*) FROM reporting.weekly_ingredient_cost i WHERE i.run_id=r.run_id));
SELECT run_id,restaurant_id,recipe_id FROM reporting.weekly_recipe_cost
WHERE recipe_complete <> (recipe_cost IS NOT NULL)
 OR missing_ingredient_count <> ingredient_count-priced_ingredient_count
 OR (recipe_complete AND recipe_cost <> known_subtotal);
-- Inspect retained run history, including failed recalculations.
SELECT fiscal_year,fiscal_period,fiscal_week,run_id,execution_status,is_current,
       price_cutoff,calculation_version,started_at,completed_at,failure_code
FROM reporting.weekly_cost_runs ORDER BY started_at DESC LIMIT 50;
-- Verify each directly dependent reporting view uses is_current.
SELECT DISTINCT c.relname,pg_get_viewdef(c.oid,true) AS definition FROM pg_class c
JOIN pg_namespace n ON n.oid=c.relnamespace
JOIN pg_rewrite rw ON rw.ev_class=c.oid
JOIN pg_depend d ON d.objid=rw.oid AND d.classid='pg_rewrite'::regclass
WHERE n.nspname='reporting' AND c.relkind='v'
AND d.refobjid='reporting.weekly_cost_runs'::regclass;
ROLLBACK;
