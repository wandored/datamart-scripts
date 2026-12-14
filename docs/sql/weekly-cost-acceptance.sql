-- Read-only checks after operator deployment/publication. No current recipe joins.
BEGIN TRANSACTION READ ONLY;
SELECT run_id,fiscal_year,fiscal_period,fiscal_week,week_start,week_end,execution_status,
       snapshot_basis,composition_verified,calculation_version,started_at,completed_at,
       source_revision,source_changed_at,source_refreshed_at,source_fingerprint,
       restaurants_processed,ingredient_records,recipe_records,complete_recipe_count,
       incomplete_recipe_count,missing_price_count,cost_source_distribution,failure_code
FROM reporting.weekly_cost_runs ORDER BY started_at DESC LIMIT 30;

-- Must return no rows: duplicate publications, future prices, or inconsistent full costs.
SELECT fiscal_year,fiscal_period,fiscal_week,COUNT(*)
FROM reporting.weekly_cost_runs WHERE execution_status='PUBLISHED'
GROUP BY 1,2,3 HAVING COUNT(*) <> 1;
SELECT run_id,restaurant_id,item_id FROM reporting.weekly_ingredient_cost
WHERE invoice_date>week_end OR inventory_date>week_end OR selected_unit_cost<=0;
SELECT run_id,restaurant_id,recipe_id FROM reporting.weekly_recipe_cost
WHERE recipe_complete IS DISTINCT FROM (recipe_cost IS NOT NULL)
   OR (recipe_complete AND (missing_ingredient_count>0 OR ingredient_count=0));
SELECT run_id,restaurant_id,recipe_id FROM reporting.weekly_recipe_cost r
WHERE known_subtotal IS DISTINCT FROM
    (SELECT COALESCE(SUM(extended_ingredient_cost),0) FROM reporting.weekly_recipe_ingredient_cost l
     WHERE (l.run_id,l.restaurant_id,l.recipe_id)=(r.run_id,r.restaurant_id,r.recipe_id));
SELECT run_id FROM reporting.weekly_cost_runs r WHERE execution_status='PUBLISHED' AND (
    ingredient_records <> (SELECT COUNT(*) FROM reporting.weekly_ingredient_cost c WHERE c.run_id=r.run_id)
 OR recipe_records <> (SELECT COUNT(*) FROM reporting.weekly_recipe_cost c WHERE c.run_id=r.run_id));
SELECT run_id FROM reporting.weekly_cost_runs WHERE snapshot_basis='FROZEN_WEEKLY_SNAPSHOT' AND
 ((source_changed_at AT TIME ZONE 'America/New_York')::date>week_end
  OR (source_refreshed_at AT TIME ZONE 'America/New_York')::date>week_end
  OR NOT composition_verified);

-- Review exceptions. Unknown prices remain NULL even for recipes with no sales.
SELECT fiscal_year,fiscal_period,fiscal_week,restaurant_id,calculation_status,COUNT(*)
FROM reporting.weekly_recipe_cost GROUP BY 1,2,3,4,5 ORDER BY 1 DESC,2 DESC,3 DESC,4,5;
SELECT run_id,restaurant_id,item_id,item_name,inventory_conflict,calculation_status
FROM reporting.weekly_ingredient_cost
WHERE selected_unit_cost IS NULL OR inventory_conflict ORDER BY run_id,restaurant_id,item_name;

-- Invoice vs Inventory Price Variance, with no rounding or source discarded.
SELECT fiscal_year,fiscal_period,fiscal_week,restaurant_id,item_id,item_name,reporting_uom,
       invoice_unit_cost,invoice_date,inventory_unit_cost,inventory_date,
       invoice_unit_cost-inventory_unit_cost AS variance,selected_unit_cost,cost_source
FROM reporting.weekly_ingredient_cost
WHERE invoice_unit_cost IS NOT NULL AND inventory_unit_cost IS NOT NULL
ORDER BY ABS(invoice_unit_cost-inventory_unit_cost) DESC;

-- Historical Menu Engineering assignment, composition and ingredient contribution.
SELECT a.run_id,a.restaurant_id,a.toast_menu_item_id,a.r365_menu_item_id,a.recipe_id,
       a.menu_name,r.recipe_name,r.recipe_cost,r.known_subtotal,r.recipe_complete,
       l.item_id,l.item_name,l.quantity_reporting,l.reporting_uom,l.selected_unit_cost,
       l.extended_ingredient_cost
FROM reporting.weekly_menu_recipe_assignment a
LEFT JOIN reporting.weekly_recipe_cost r
 ON (r.run_id,r.restaurant_id,r.recipe_id)=(a.run_id,a.restaurant_id,a.recipe_id)
LEFT JOIN reporting.weekly_recipe_ingredient_cost l
 ON (l.run_id,l.restaurant_id,l.recipe_id)=(r.run_id,r.restaurant_id,r.recipe_id);

-- Installed protection and actual storage; do not test immutability with production writes.
SELECT c.relname,t.tgname,pg_get_triggerdef(t.oid) FROM pg_trigger t
JOIN pg_class c ON c.oid=t.tgrelid JOIN pg_namespace n ON n.oid=c.relnamespace
WHERE n.nspname='reporting' AND c.relname LIKE 'weekly_%' AND NOT t.tgisinternal;
SELECT relname,pg_size_pretty(pg_total_relation_size(c.oid)) AS including_indexes_and_toast
FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
WHERE n.nspname='reporting' AND c.relname LIKE 'weekly_%' AND c.relkind='r';
COMMIT;
