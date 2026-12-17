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
COMMIT;
