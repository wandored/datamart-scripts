-- LEGACY REFERENCE ONLY: retired by reporting_weekly_cost_recalculation_migration.sql.
-- Read-only DataMart-V2 acceptance. Add original_run_id predicates for large histories.
BEGIN TRANSACTION READ ONLY;
-- Deadlines use core.calendar and local calendar days, including DST boundaries.
SELECT r.run_id, r.fiscal_year, r.fiscal_period, r.fiscal_week, max(c.date) AS cutoff,
       ((max(c.date) + 7)::timestamp AT TIME ZONE 'America/New_York') AS locks_at,
       clock_timestamp() < ((max(c.date) + 7)::timestamp AT TIME ZONE 'America/New_York') AS before_lock
FROM reporting.weekly_cost_runs r JOIN core.calendar c
  ON (c.year,c.period,c.week) = (r.fiscal_year,r.fiscal_period,r.fiscal_week)
WHERE r.execution_status = 'PUBLISHED'
GROUP BY r.run_id;

SELECT c.correction_id, c.original_run_id, c.corrected_at, c.operator_name, c.reason,
       x->>'table' AS affected_table, x->'previous' AS previous_values,
       x->'proposed' AS published_values, x->'inventory_masks_invoice' AS inventory_conflict
FROM reporting.weekly_cost_corrections c CROSS JOIN LATERAL jsonb_array_elements(c.changes) x
ORDER BY c.corrected_at, c.correction_id;

-- Effective values retain the established table names and one row per fiscal key.
SELECT r.run_id, r.fiscal_year, r.fiscal_period, r.fiscal_week, c.restaurant_id,
       count(*) AS recipes, count(*) FILTER (WHERE recipe_complete) AS complete_recipes,
       count(*) FILTER (WHERE NOT recipe_complete) AS incomplete_recipes
FROM reporting.weekly_cost_runs r JOIN reporting.weekly_recipe_cost c USING (run_id)
WHERE r.execution_status = 'PUBLISHED'
GROUP BY r.run_id, c.restaurant_id;

-- Expected: zero rows. Cutoff violations or broken totals.
SELECT run_id, restaurant_id, item_id FROM reporting.weekly_ingredient_cost
WHERE invoice_date > week_end OR inventory_date > week_end;
SELECT c.run_id, c.restaurant_id, c.recipe_id FROM reporting.weekly_recipe_cost c
LEFT JOIN reporting.weekly_recipe_ingredient_cost l USING (run_id,restaurant_id,recipe_id)
GROUP BY c.run_id,c.restaurant_id,c.recipe_id,c.known_subtotal,c.recipe_cost,c.recipe_complete
HAVING c.known_subtotal IS DISTINCT FROM coalesce(sum(l.extended_ingredient_cost),0)
    OR (c.recipe_complete AND c.recipe_cost IS DISTINCT FROM c.known_subtotal);
COMMIT;
