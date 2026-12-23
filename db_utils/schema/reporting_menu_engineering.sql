-- DataMart V2 B.6.10. Apply as reporting owner after weekly costs migration.
-- No grants here. Enforce restaurant and export permissions in the calling service.
-- Source columns are resolved at creation, any incompatible deployment rolls back.
BEGIN;
SET LOCAL lock_timeout = '5s';

CREATE OR REPLACE VIEW reporting.v_menu_recipe_history AS
SELECT c.*, r.snapshot_basis, r.composition_verified, r.calculation_version
FROM reporting.weekly_recipe_cost c JOIN reporting.weekly_cost_runs r USING(run_id)
WHERE r.execution_status='PUBLISHED' AND r.is_current;

CREATE OR REPLACE VIEW reporting.v_menu_recipe_ingredients AS
SELECT l.*, h.week_end, h.week_index, h.snapshot_basis, h.recipe_name,
       i.cost_source, i.invoice_date, i.inventory_date, i.inventory_conflict
FROM reporting.weekly_recipe_ingredient_cost l
JOIN reporting.v_menu_recipe_history h USING(run_id,restaurant_id,recipe_id)
LEFT JOIN reporting.weekly_ingredient_cost i
  ON (i.run_id,i.restaurant_id,i.item_id)=(l.run_id,l.restaurant_id,l.item_id)
 AND i.reporting_uom_id IS NOT DISTINCT FROM l.reporting_uom_id;

CREATE OR REPLACE VIEW reporting.v_menu_ingredient_history AS
SELECT i.*, r.snapshot_basis, r.composition_verified
FROM reporting.weekly_ingredient_cost i JOIN reporting.weekly_cost_runs r USING(run_id)
WHERE r.execution_status='PUBLISHED' AND r.is_current;

CREATE OR REPLACE VIEW reporting.v_menu_price_variance AS
WITH prices AS (
 SELECT *, round(invoice_unit_cost,4)-round(inventory_unit_cost,4) AS variance
 FROM reporting.v_menu_ingredient_history
 WHERE reporting_uom_id IS NOT NULL AND NOT inventory_conflict
 AND round(invoice_unit_cost,4)>0 AND round(inventory_unit_cost,4)>0
 AND invoice_date<=week_end AND inventory_date<=week_end
)
SELECT *, abs(variance) AS absolute_variance,
       100*variance/round(inventory_unit_cost,4) AS variance_pct,
       invoice_date-inventory_date AS invoice_days_after_count
FROM prices WHERE variance<>0;

-- Always constrain restaurant_id and business_date directly for index pushdown.
-- Category is current. Never recover a missing historical assignment from live mapping.
CREATE OR REPLACE VIEW reporting.v_menu_daily AS
SELECT s.restaurant_id,s.business_date,d.year,d.period,d.week,d.week_index,d.week_end,
 s.toast_menu_item_id,a.r365_menu_item_id,a.menu_name,a.recipe_id,
 m.category_1,coalesce(nullif(btrim(m.category_2),''),'None') AS category_2,
 r.run_id,r.snapshot_basis,r.composition_verified,h.recipe_name,h.recipe_yield_uom,
 s.quantity_sold,s.net_sales,s.gross_sales,s.modifier_selection_count,s.last_synced_at,
 CASE WHEN r.run_id IS NULL THEN 'UNPUBLISHED'
      WHEN a.run_id IS NULL THEN 'UNMAPPED'
      WHEN a.recipe_id IS NULL THEN 'UNASSIGNED'
      WHEN h.recipe_id IS NULL THEN 'RECIPE_MISSING'
      WHEN h.recipe_complete AND h.recipe_cost IS NOT NULL THEN 'COMPLETE'
      ELSE 'INCOMPLETE' END AS cost_status,
 CASE WHEN h.recipe_complete THEN h.recipe_cost END AS unit_cost,
 CASE WHEN h.recipe_complete THEN h.recipe_cost*s.quantity_sold END AS extended_cost
FROM toast.v_daily_item_sales s
JOIN core.calendar d ON d.date=s.business_date
LEFT JOIN reporting.weekly_cost_runs r ON r.week_index=d.week_index
 AND r.week_end=d.week_end AND r.execution_status='PUBLISHED' AND r.is_current
LEFT JOIN reporting.weekly_menu_recipe_assignment a ON a.run_id=r.run_id
 AND a.restaurant_id=s.restaurant_id AND a.toast_menu_item_id=s.toast_menu_item_id
LEFT JOIN r365.menu_items m ON m.id=a.r365_menu_item_id
LEFT JOIN reporting.v_menu_recipe_history h ON h.run_id=r.run_id
 AND h.restaurant_id=s.restaurant_id AND h.recipe_id=a.recipe_id;

-- p_excluded contains restaurant-specific Toast UUIDs resolved from specialty.txt.
-- Required input. Empty array is an explicit unfiltered diagnostic.
CREATE OR REPLACE FUNCTION reporting.menu_engineering(
 p_store integer,p_year integer,p_period integer,p_through date,
 p_weeks integer[],p_excluded uuid[])
RETURNS TABLE(restaurant_id integer,row_kind text,category_1 text,category_2 text,
 toast_menu_item_id uuid,menu_name text,qty numeric,price numeric,cost numeric,
 margin numeric,cost_pct numeric,sales numeric,total_cost numeric,profit numeric,
 known_cost numeric,unpriced_sales numeric,rating text,opportunity numeric,
 includes_estimate boolean,includes_unpublished boolean)
LANGUAGE sql STABLE SECURITY INVOKER
BEGIN ATOMIC
WITH base AS MATERIALIZED (
 SELECT v.*,CASE WHEN v.category_2 IN ('Beer','Wine','Liquor') THEN 'Alcohol Total'
 WHEN v.category_2 IN ('Appetizer','Salad','Sandwich','Entree','Side','Dessert',
 'Early Evening','Kid Meal','Add-On','Beverage','Special','Catering','No Charge')
 THEN 'Food Total' END AS section
 FROM reporting.v_menu_daily v
 WHERE v.restaurant_id=p_store AND v.year=p_year AND v.period=p_period
 AND v.business_date BETWEEN (SELECT min(c.date) FROM core.calendar c
 WHERE c.year=p_year AND c.period=p_period) AND p_through
 AND (p_weeks IS NULL OR v.week=ANY(p_weeks))
 AND p_excluded IS NOT NULL AND NOT coalesce(v.toast_menu_item_id=ANY(p_excluded),false)
), g AS (
 SELECT CASE WHEN grouping(b.toast_menu_item_id)=0 THEN 'ITEM'
             WHEN grouping(b.category_2)=0 THEN 'CATEGORY' ELSE 'SUBTOTAL' END AS kind,
 CASE WHEN grouping(b.toast_menu_item_id)=0 THEN max(b.category_1) END AS cat1,
 coalesce(b.category_2,b.section) AS cat2,b.toast_menu_item_id AS id,
 CASE WHEN grouping(b.toast_menu_item_id)=0 THEN
 (array_agg(b.menu_name ORDER BY b.business_date DESC))[1] END AS label,
 sum(b.quantity_sold) AS n,sum(b.net_sales) AS revenue,
 CASE WHEN bool_and(b.extended_cost IS NOT NULL) THEN sum(b.extended_cost) END AS full_cost,
 sum(b.extended_cost) AS known,
 coalesce(sum(b.net_sales) FILTER(WHERE b.extended_cost IS NULL),0) AS uncovered,
 bool_or(b.snapshot_basis='CURRENT_RECIPE_HISTORICAL_PRICES') AS estimated,
 bool_or(b.run_id IS NULL) AS pending
 FROM base b GROUP BY GROUPING SETS
 ((b.category_2,b.toast_menu_item_id),(b.category_2),(b.section))
 HAVING grouping(b.category_2)=0 OR b.section IS NOT NULL
), metrics AS (
 SELECT g.*,(revenue-full_cost)/nullif(n,0) AS cm,
 kind='ITEM' AND id IS NOT NULL AND n>0 AND full_cost IS NOT NULL
 AND revenue IS NOT NULL AND cat2 NOT IN ('None','Gift Card') AS eligible FROM g
), benchmarks AS (
 SELECT metrics.*,avg(n) FILTER(WHERE eligible) OVER w AS avg_n,
 avg(cm) FILTER(WHERE eligible) OVER w AS avg_cm
 FROM metrics WINDOW w AS (PARTITION BY cat2)
)
SELECT p_store,kind,cat1,cat2,id,label,CASE WHEN kind<>'SUBTOTAL' THEN n END,
 CASE WHEN kind='ITEM' THEN revenue/nullif(n,0) END,
 CASE WHEN kind='ITEM' THEN full_cost/nullif(n,0) END,
 CASE WHEN kind='ITEM' THEN cm END,100*full_cost/nullif(revenue,0),
 revenue,full_cost,revenue-full_cost,known,uncovered,
 CASE WHEN kind<>'ITEM' THEN NULL WHEN NOT eligible THEN 'Unrated'
 WHEN n>=avg_n AND cm>=avg_cm THEN 'Star' WHEN n>=avg_n THEN 'Opportunity'
 WHEN cm>=avg_cm THEN 'Puzzle' ELSE 'Dog' END,
 CASE WHEN eligible AND n>=avg_n AND cm<avg_cm THEN n*(avg_cm-cm) END,
 estimated,pending FROM benchmarks;
END;
REVOKE EXECUTE ON FUNCTION reporting.menu_engineering(integer,integer,integer,date,integer[],uuid[]) FROM PUBLIC;
COMMIT;
