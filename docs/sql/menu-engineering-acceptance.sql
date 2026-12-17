-- Run as reporting owner after deployment. Read-only. No exclusions for reconciliation.
-- Replace empty UUID array with the resolved specialty button IDs for the final report.
SELECT fiscal_year,fiscal_period,fiscal_week,week_end,execution_status,snapshot_basis,
       composition_verified,completed_at
FROM reporting.weekly_cost_runs ORDER BY started_at DESC LIMIT 12;

-- Expect zero rows. The date filters are intentional for Toast index selection.
WITH raw AS (
 SELECT business_date,sum(quantity_sold) AS units,sum(net_sales) AS sales,count(*) AS items
 FROM toast.v_daily_item_sales WHERE restaurant_id=1
 AND business_date BETWEEN DATE '2026-12-02' AND DATE '2026-12-15' GROUP BY business_date
), mapped AS (
 SELECT business_date,sum(quantity_sold) AS units,sum(net_sales) AS sales,count(*) AS items
 FROM reporting.v_menu_daily WHERE restaurant_id=1
 AND business_date BETWEEN DATE '2026-12-02' AND DATE '2026-12-15' GROUP BY business_date
)
SELECT * FROM raw FULL JOIN mapped USING(business_date)
WHERE (raw.units,raw.sales,raw.items) IS DISTINCT FROM (mapped.units,mapped.sales,mapped.items);

SELECT week,cost_status,snapshot_basis,count(*) AS item_days,sum(net_sales) AS sales
FROM reporting.v_menu_daily WHERE restaurant_id=1
AND business_date BETWEEN DATE '2026-12-02' AND DATE '2026-12-15'
GROUP BY week,cost_status,snapshot_basis ORDER BY 1,2;

-- NULL selects the entire period through cutoff. Use ARRAY[2] for week 2.
-- Separate row kinds before summing. Check pending flags before using profit.
SELECT * FROM reporting.menu_engineering(1,2026,13,DATE '2026-12-15',NULL,'{}'::uuid[])
ORDER BY CASE row_kind WHEN 'SUBTOTAL' THEN 1 WHEN 'CATEGORY' THEN 2 ELSE 3 END,
 category_2,profit DESC NULLS LAST,qty DESC,toast_menu_item_id;

-- Expect zero rows for complete recipes with matching ingredient totals.
SELECT h.week_end,h.recipe_id,h.recipe_cost,sum(l.extended_ingredient_cost) AS detail_cost
FROM reporting.v_menu_recipe_history h LEFT JOIN reporting.v_menu_recipe_ingredients l
 USING(run_id,restaurant_id,recipe_id)
WHERE h.restaurant_id=1 AND h.fiscal_year=2026 AND h.fiscal_period=13 AND h.recipe_complete
GROUP BY h.week_end,h.recipe_id,h.recipe_cost
HAVING count(*)<>count(l.extended_ingredient_cost)
 OR abs(sum(l.extended_ingredient_cost)-h.recipe_cost)>0.000001;

SELECT item_name,reporting_uom,invoice_unit_cost,inventory_unit_cost,variance,
 variance_pct,invoice_date,inventory_date
FROM reporting.v_menu_price_variance
WHERE restaurant_id=1 AND week_end=DATE '2026-12-15'
ORDER BY absolute_variance DESC,item_name,item_id,reporting_uom_id LIMIT 25;
