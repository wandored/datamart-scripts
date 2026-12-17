-- Apply after reporting_menu_engineering.sql. Requires the same caller privileges.
BEGIN;
CREATE OR REPLACE FUNCTION reporting.menu_engineering_coverage(
 p_store integer,p_year integer,p_period integer,p_through date,
 p_weeks integer[],p_excluded uuid[])
RETURNS TABLE(restaurant_id integer,row_kind text,category_1 text,category_2 text,
 toast_menu_item_id uuid,menu_name text,qty numeric,price numeric,cost numeric,
 margin numeric,cost_pct numeric,sales numeric,total_cost numeric,profit numeric,
 known_cost numeric,unpriced_sales numeric,rating text,opportunity numeric,
 includes_estimate boolean,includes_unpublished boolean,
 costed_sales numeric,costed_contribution numeric,costed_cost_pct numeric,
 coverage_pct numeric,incomplete boolean)
LANGUAGE sql STABLE SECURITY INVOKER
BEGIN ATOMIC
 SELECT r.*,r.sales-r.unpriced_sales,
        r.sales-r.unpriced_sales-r.known_cost,
        100*r.known_cost/nullif(r.sales-r.unpriced_sales,0),
        100*(r.sales-r.unpriced_sales)/nullif(r.sales,0),
        r.total_cost IS NULL
 FROM reporting.menu_engineering(p_store,p_year,p_period,p_through,p_weeks,p_excluded) r;
END;
REVOKE EXECUTE ON FUNCTION reporting.menu_engineering_coverage(integer,integer,integer,date,integer[],uuid[]) FROM PUBLIC;

-- Component buttons retain sales and costs for audit. Never add estimates to Food.
CREATE OR REPLACE FUNCTION reporting.menu_engineering_dashboard(
 p_store integer,p_year integer,p_period integer,p_through date,
 p_weeks integer[],p_excluded uuid[])
RETURNS TABLE(restaurant_id integer,row_kind text,category_1 text,category_2 text,
 toast_menu_item_id uuid,menu_name text,qty numeric,price numeric,cost numeric,
 margin numeric,cost_pct numeric,sales numeric,total_cost numeric,profit numeric,
 known_cost numeric,unpriced_sales numeric,rating text,opportunity numeric,
 includes_estimate boolean,includes_unpublished boolean,
 costed_sales numeric,costed_contribution numeric,costed_cost_pct numeric,
 coverage_pct numeric,incomplete boolean,
 category_contribution_estimate numeric,category_cost_pct_estimate numeric)
LANGUAGE sql STABLE SECURITY INVOKER
BEGIN ATOMIC
 WITH detail AS (
 SELECT r.*,r.category_2 IN ('Catering','Special','Specialty') AS bundled,
 r.row_kind='ITEM' AND r.category_2 IN
 ('No Charge','No Cost','Catering','Special','Specialty') AS component
 FROM reporting.menu_engineering_coverage(p_store,p_year,p_period,p_through,p_weeks,p_excluded) r
 )
 SELECT d.restaurant_id,d.row_kind,d.category_1,d.category_2,d.toast_menu_item_id,
 d.menu_name,d.qty,d.price,d.cost,
 CASE WHEN NOT component THEN d.margin END,
 CASE WHEN NOT component THEN d.cost_pct END,d.sales,d.total_cost,
 CASE WHEN NOT component THEN d.profit END,d.known_cost,d.unpriced_sales,
 CASE WHEN NOT component THEN d.rating END,
 CASE WHEN NOT component THEN d.opportunity END,d.includes_estimate,d.includes_unpublished,
 d.costed_sales,
 CASE WHEN NOT component AND NOT bundled THEN d.costed_contribution END,
 CASE WHEN NOT component AND NOT bundled THEN d.costed_cost_pct END,
 d.coverage_pct,d.incomplete,
 CASE WHEN bundled AND d.row_kind='CATEGORY' THEN d.sales-d.known_cost END,
 CASE WHEN bundled AND d.row_kind='CATEGORY' THEN 100*d.known_cost/nullif(d.sales,0) END
 FROM detail d;
END;
REVOKE EXECUTE ON FUNCTION reporting.menu_engineering_dashboard(integer,integer,integer,date,integer[],uuid[]) FROM PUBLIC;
COMMIT;
