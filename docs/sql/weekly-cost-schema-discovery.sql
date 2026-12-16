-- Read-only; execute against the confirmed DataMart-V2 connection, never V1.
BEGIN TRANSACTION READ ONLY;
SELECT n.nspname AS schema_name, c.relname, c.relkind, a.attname,
       pg_catalog.format_type(a.atttypid, a.atttypmod) AS data_type
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid
WHERE n.nspname IN ('core','r365','reporting') AND a.attnum > 0 AND NOT a.attisdropped
  AND c.relname IN ('calendar','restaurants','locations','menu_item_mapping','recipe_items',
    'ingredients','menu_items','purchase_items','units_of_measure','mv_recipe_components',
    'mv_recipe_item_quantities','v_item_equivalences','v_product_purchases_daily',
    'v_inventory_item_valuation','v_recipe_calculation_exceptions','v_recipe_conversion_exceptions',
    'weekly_cost_runs','weekly_cost_source_state','weekly_ingredient_cost','weekly_recipe_cost',
    'weekly_recipe_ingredient_cost','weekly_menu_recipe_assignment')
ORDER BY n.nspname,c.relname,a.attnum;
SELECT n.nspname, c.relname, pg_get_viewdef(c.oid,true) AS definition
FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
WHERE c.relkind IN ('v','m') AND n.nspname IN ('r365','reporting')
  AND c.relname IN ('v_purchases','mv_recipe_components','mv_recipe_item_quantities',
    'v_recipe_item_quantities','v_recipe_ingredients','v_item_equivalences',
    'v_inventory_item_valuation','v_product_purchases_daily');
SELECT pg_get_functiondef(p.oid) FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
WHERE n.nspname='r365' AND p.proname='convert_uom';
SELECT schemaname, tablename, indexname, indexdef FROM pg_indexes
WHERE schemaname='reporting' AND tablename LIKE 'weekly_%';
SELECT year, period, week, MIN(week_index) AS week_index,
       MIN(date) AS week_start, MAX(date) AS week_end, COUNT(*) AS calendar_days
FROM core.calendar GROUP BY year,period,week
HAVING MAX(date) < (CURRENT_TIMESTAMP AT TIME ZONE 'America/New_York')::date
ORDER BY MAX(date) DESC LIMIT 1;
COMMIT;
