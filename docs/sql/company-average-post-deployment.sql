-- DataMart-V2 read-only checks. Run after both migrations and the reviewed
-- week-416 correction. The exception queries below should return no rows.
BEGIN TRANSACTION READ ONLY;

-- Week 415 must retain its original publication and have no correction.
SELECT r.week_index, r.run_id, r.execution_status, r.calculation_version,
       r.source_revision, r.snapshot_basis, count(c.correction_id) AS corrections
FROM reporting.weekly_cost_runs r
LEFT JOIN reporting.weekly_cost_corrections c ON c.original_run_id = r.run_id
WHERE r.week_index IN (415, 416) AND r.execution_status = 'PUBLISHED'
GROUP BY r.week_index, r.run_id
ORDER BY r.week_index;

SELECT r.run_id, r.week_index, c.correction_id, c.corrected_at,
       c.reason, c.calculation_version, jsonb_array_length(c.changes) AS changed_rows
FROM reporting.weekly_cost_runs r
JOIN reporting.weekly_cost_corrections c ON c.original_run_id = r.run_id
WHERE r.week_index = 416 AND r.execution_status = 'PUBLISHED'
ORDER BY c.corrected_at, c.correction_id;

-- Week 416's effective source and recipe counts, company-wide and at store 17.
SELECT 416 AS week_index,
       CASE WHEN GROUPING(i.restaurant_id) = 1 THEN NULL ELSE i.restaurant_id END AS restaurant_id,
       count(*) FILTER (WHERE i.cost_source = 'COMPANY_AVERAGE') AS company_average_prices,
       count(*) FILTER (WHERE i.selected_unit_cost IS NULL) AS missing_prices
FROM reporting.weekly_ingredient_cost i
JOIN reporting.weekly_cost_runs r USING (run_id)
WHERE i.week_index = 416 AND r.execution_status = 'PUBLISHED'
GROUP BY GROUPING SETS ((), (i.restaurant_id))
HAVING GROUPING(i.restaurant_id) = 1 OR i.restaurant_id = 17
ORDER BY restaurant_id NULLS FIRST;

SELECT CASE WHEN GROUPING(c.restaurant_id) = 1 THEN NULL ELSE c.restaurant_id END AS restaurant_id,
       count(*) FILTER (WHERE c.recipe_complete) AS complete_recipes,
       count(*) FILTER (WHERE NOT c.recipe_complete) AS incomplete_recipes,
       count(*) FILTER (WHERE c.contains_estimated_prices) AS estimated_recipes
FROM reporting.weekly_recipe_cost c
JOIN reporting.weekly_cost_runs r USING (run_id)
WHERE c.week_index = 416 AND r.execution_status = 'PUBLISHED'
GROUP BY GROUPING SETS ((), (c.restaurant_id))
HAVING GROUPING(c.restaurant_id) = 1 OR c.restaurant_id = 17
ORDER BY restaurant_id NULLS FIRST;

-- Diagnostic sales coverage and theoretical recipe costs for week 416.
-- This reads recipe costs; it does not change actual COGS calculations.
WITH sales AS (
    SELECT s.restaurant_id, s.quantity_sold, s.net_sales,
           recipe.recipe_complete, recipe.known_subtotal, recipe.recipe_cost
    FROM toast.v_daily_item_sales s
    JOIN core.calendar cal ON cal.date = s.business_date
    JOIN reporting.weekly_cost_runs run ON run.week_index = cal.week_index
      AND run.execution_status = 'PUBLISHED'
    LEFT JOIN reporting.weekly_menu_recipe_assignment assignment
      ON assignment.run_id = run.run_id
      AND assignment.restaurant_id = s.restaurant_id
      AND assignment.toast_menu_item_id = s.toast_menu_item_id
    LEFT JOIN reporting.weekly_recipe_cost recipe
      ON recipe.run_id = run.run_id
      AND recipe.restaurant_id = assignment.restaurant_id
      AND recipe.recipe_id = assignment.recipe_id
    WHERE cal.week_index = 416
)
SELECT CASE WHEN GROUPING(restaurant_id) = 1 THEN NULL ELSE restaurant_id END AS restaurant_id,
       sum(net_sales) AS net_sales,
       sum(net_sales) FILTER (WHERE recipe_complete) / nullif(sum(net_sales), 0)
         AS sales_weighted_coverage,
       sum(quantity_sold * known_subtotal) AS known_theoretical_recipe_cost,
       sum(quantity_sold * recipe_cost) AS complete_theoretical_recipe_cost
FROM sales
GROUP BY GROUPING SETS ((), (restaurant_id))
HAVING GROUPING(restaurant_id) = 1 OR restaurant_id = 17
ORDER BY restaurant_id NULLS FIRST;

-- The named recipe should be complete and visibly estimated in week 416.
SELECT restaurant_id, recipe_id, recipe_name, recipe_complete,
       contains_estimated_prices, ingredient_count, priced_ingredient_count,
       known_subtotal, recipe_cost
FROM reporting.weekly_recipe_cost
WHERE week_index = 416 AND restaurant_id = 17
  AND recipe_id = 'e69a1375-6baf-4ec6-8f50-a2f826f7d934';

-- Cinnamon should use the same item and Reporting UofM UUID as the donor pool.
SELECT restaurant_id, item_id, reporting_uom_id, selected_unit_cost, cost_source,
       fallback_restaurant_count, fallback_min_unit_cost, fallback_max_unit_cost,
       fallback_oldest_price_date, fallback_newest_price_date
FROM reporting.weekly_ingredient_cost
WHERE week_index = 416 AND restaurant_id = 17
  AND item_id = '81c2921d-219c-e911-a81e-000d3a948061'
  AND reporting_uom_id = 'a8405bba-d599-e911-a81e-000d3a948061';

-- No invalid fallback dates, missing provenance, or local rows with fallback metadata.
SELECT run_id, restaurant_id, item_id, reporting_uom_id, cost_source
FROM reporting.weekly_ingredient_cost
WHERE week_index = 416 AND (
    (cost_source = 'COMPANY_AVERAGE' AND
       (fallback_restaurant_count < 1 OR fallback_restaurant_count IS NULL
        OR fallback_oldest_price_date IS NULL OR fallback_newest_price_date > week_end
        OR fallback_min_unit_cost > selected_unit_cost
        OR fallback_max_unit_cost < selected_unit_cost))
    OR (cost_source <> 'COMPANY_AVERAGE' AND
        (fallback_restaurant_count IS NOT NULL OR fallback_min_unit_cost IS NOT NULL
         OR fallback_max_unit_cost IS NOT NULL OR fallback_oldest_price_date IS NOT NULL
         OR fallback_newest_price_date IS NOT NULL)));

-- Review any original valid local price changed by the audited correction.
-- Expected zero for a fallback-only correction; invoice corrections are visible.
SELECT c.correction_id, x->'previous'->>'restaurant_id' AS restaurant_id,
       x->'previous'->>'item_id' AS item_id,
       x->'previous'->>'cost_source' AS old_source,
       x->'previous'->>'selected_unit_cost' AS old_cost,
       x->'proposed'->>'selected_unit_cost' AS new_cost
FROM reporting.weekly_cost_corrections c
JOIN reporting.weekly_cost_runs r ON r.run_id = c.original_run_id
CROSS JOIN LATERAL jsonb_array_elements(c.changes) x
WHERE r.week_index = 416 AND x->>'table' = 'weekly_ingredient_cost'
  AND x->'previous'->>'cost_source' IN ('INVOICE', 'INVENTORY')
  AND (x->'previous'->>'selected_unit_cost', x->'previous'->>'cost_source')
      IS DISTINCT FROM
      (x->'proposed'->>'selected_unit_cost', x->'proposed'->>'cost_source');

-- Existing Menu Engineering and B.6.12 columns stay in their positions;
-- only new fields are appended. Inspect actual COGS/inventory definitions here.
SELECT table_name, ordinal_position, column_name, data_type
FROM information_schema.columns
WHERE table_schema = 'reporting'
  AND table_name IN ('v_menu_recipe_history', 'v_menu_ingredient_history',
      'v_menu_recipe_ingredients', 'v_menu_daily', 'v_cogs_theoretical_menu_weekly')
ORDER BY table_name, ordinal_position;

SELECT c.relname, md5(pg_get_viewdef(c.oid, true)) AS definition_hash
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'reporting' AND c.relkind = 'v'
  AND (c.relname ILIKE '%cogs%' OR c.relname ILIKE '%inventory%')
  AND c.relname <> 'v_cogs_theoretical_menu_weekly'
ORDER BY c.relname;

-- Smoke checks for unchanged actual COGS and inventory contracts and the
-- existing Menu Engineering function. These return column headings only.
SELECT * FROM reporting.v_cogs_weekly LIMIT 0;
SELECT * FROM reporting.v_inventory_item_valuation LIMIT 0;
SELECT * FROM reporting.menu_engineering(
    17, 2026, 13, DATE '2026-12-15', ARRAY[2], '{}'::uuid[]) LIMIT 0;

COMMIT;
