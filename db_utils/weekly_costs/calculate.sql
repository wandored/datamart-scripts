-- Set-based costing; the only source precedence policy is in selected_prices.
WITH restaurants AS MATERIALIZED (
    SELECT r.id FROM core.restaurants r JOIN r365.locations l ON l.id = r.r365_guid
    WHERE r.active
      AND (%(restaurant_id)s::integer IS NULL OR r.id = %(restaurant_id)s)
), assignments AS MATERIALIZED (
    SELECT x.restaurant_id, x.toast_menu_item_id, x.r365_menu_item_id, x.r365_pos_item_id,
           CASE WHEN m.is_recipe_assigned IS TRUE THEN m.recipe_id END AS recipe_id, m.name AS menu_name, m.is_active AS menu_active
    FROM core.menu_item_mapping x JOIN restaurants r ON r.id = x.restaurant_id
    JOIN r365.menu_items m ON m.id = x.r365_menu_item_id
), restaurant_recipes AS MATERIALIZED (
    -- Multiple Toast buttons can share one recipe. Keep unsold assigned recipes.
    SELECT DISTINCT restaurant_id AS id, recipe_id FROM assignments
    WHERE recipe_id IS NOT NULL
), quantities AS MATERIALIZED (
    SELECT * FROM r365.mv_recipe_item_quantities
), required_items AS (
    SELECT DISTINCT r.id AS restaurant_id, q.item_id, q.reporting_uom_id
    FROM restaurant_recipes r JOIN quantities q ON q.recipe_id = r.recipe_id
    WHERE q.item_id IS NOT NULL
), invoice_days AS (
    SELECT p.restaurant_id, p.item_id, p.reporting_uom_id, p.date,
           SUM(p.price_observation_amount)::numeric /
               NULLIF(SUM(p.price_observation_quantity)::numeric, 0) AS unit_cost
    FROM reporting.v_product_purchases_daily p
    JOIN restaurants r ON r.id = p.restaurant_id
    WHERE p.date <= %(week_end)s AND p.price_observation_count > 0
    GROUP BY p.restaurant_id, p.item_id, p.reporting_uom_id, p.date
    HAVING SUM(p.price_observation_quantity) > 0 AND SUM(p.price_observation_amount) > 0
       AND SUM(p.price_observation_quantity) < 'Infinity'::numeric
       AND SUM(p.price_observation_amount) < 'Infinity'::numeric
), invoices AS (
    SELECT DISTINCT ON (restaurant_id, item_id, reporting_uom_id) *
    FROM invoice_days ORDER BY restaurant_id, item_id, reporting_uom_id, date DESC
), inventory_days AS (
    SELECT i.restaurant_id, i.item_id, i.reporting_uom_id, i.business_date AS date,
           CASE WHEN MIN(i.unit_cost_reporting::numeric) = MAX(i.unit_cost_reporting::numeric)
                THEN MIN(i.unit_cost_reporting::numeric) END AS unit_cost,
           MIN(i.unit_cost_reporting::numeric) <> MAX(i.unit_cost_reporting::numeric) AS conflict
    FROM reporting.v_inventory_item_valuation i
    JOIN restaurants r ON r.id = i.restaurant_id
    WHERE i.business_date <= %(week_end)s AND i.is_approved IS TRUE AND i.is_completed IS TRUE
      AND i.valuation_complete IS TRUE AND i.reporting_conversion_valid IS TRUE
      AND i.inventory_conversion_valid IS TRUE AND i.uncounted_lines = 0
      AND i.unit_cost_reporting > 0 AND i.unit_cost_reporting < 'Infinity'::float8
    -- Zero quantity is intentionally eligible. Same-day conflicting counts are not collapsed arbitrarily.
    GROUP BY i.restaurant_id, i.item_id, i.reporting_uom_id, i.business_date
), inventories AS (
    SELECT DISTINCT ON (restaurant_id, item_id, reporting_uom_id) *
    FROM inventory_days ORDER BY restaurant_id, item_id, reporting_uom_id, date DESC
), item_keys AS (
    -- Preserve local observations for the independent price variance report.
    SELECT restaurant_id, item_id, reporting_uom_id FROM required_items
    UNION SELECT restaurant_id, item_id, reporting_uom_id FROM invoices WHERE item_id IS NOT NULL
    UNION SELECT restaurant_id, item_id, reporting_uom_id FROM inventories WHERE item_id IS NOT NULL
), source_prices AS (
    SELECT k.*, p.name AS item_name, u.name AS reporting_uom,
           i.unit_cost AS invoice_unit_cost, i.date AS invoice_date,
           v.unit_cost AS inventory_unit_cost, v.date AS inventory_date,
           COALESCE(v.conflict, false) AS inventory_conflict
    FROM item_keys k LEFT JOIN r365.purchase_items p ON p.id = k.item_id
    LEFT JOIN r365.units_of_measure u ON u.id = k.reporting_uom_id
    LEFT JOIN invoices i ON i.restaurant_id = k.restaurant_id AND i.item_id = k.item_id
        AND i.reporting_uom_id IS NOT DISTINCT FROM k.reporting_uom_id
    LEFT JOIN inventories v ON v.restaurant_id = k.restaurant_id AND v.item_id = k.item_id
        AND v.reporting_uom_id IS NOT DISTINCT FROM k.reporting_uom_id
), selected_prices AS MATERIALIZED (
    SELECT *, CASE
        WHEN reporting_uom_id IS NULL THEN 'MISSING'
        WHEN inventory_unit_cost IS NOT NULL AND
             (invoice_unit_cost IS NULL OR inventory_date >= invoice_date) THEN 'INVENTORY'
        WHEN invoice_unit_cost IS NOT NULL THEN 'INVOICE' ELSE 'MISSING' END AS cost_source
    FROM source_prices
), ingredients AS MATERIALIZED (
    SELECT *, CASE cost_source WHEN 'INVOICE' THEN invoice_unit_cost
                              WHEN 'INVENTORY' THEN inventory_unit_cost END AS selected_unit_cost,
           %(week_end)s::date - CASE cost_source WHEN 'INVOICE' THEN invoice_date
                                                 WHEN 'INVENTORY' THEN inventory_date END AS price_age_days,
           CASE WHEN reporting_uom_id IS NULL THEN 'INVALID_REPORTING_UOM'
                WHEN inventory_conflict THEN 'CONFLICTING_INVENTORY'
                WHEN cost_source = 'MISSING' THEN 'MISSING_PRICE' ELSE 'COMPLETE' END AS calculation_status
    FROM selected_prices
), lines AS MATERIALIZED (
    SELECT r.id AS restaurant_id, q.recipe_id, q.item_id, q.item_name,
           q.reporting_uom_id, q.reporting_uom, q.quantity_reporting::numeric,
           i.selected_unit_cost,
           q.item_calculation_valid IS TRUE AND q.reporting_conversion_valid IS TRUE
             AND q.quantity_reporting IS NOT NULL AND q.quantity_reporting >= 0
             AND q.quantity_reporting < 'Infinity'::float8 AND q.item_id IS NOT NULL
             AND q.reporting_uom_id IS NOT NULL AS calculation_valid,
           q.recipe_complete IS TRUE AND q.invalid_component_count = 0 AS expansion_valid
    FROM restaurant_recipes r JOIN quantities q ON q.recipe_id = r.recipe_id
    LEFT JOIN ingredients i ON i.restaurant_id = r.id AND i.item_id = q.item_id
        AND i.reporting_uom_id IS NOT DISTINCT FROM q.reporting_uom_id
), extended_lines AS MATERIALIZED (
    SELECT *, CASE WHEN calculation_valid THEN quantity_reporting * selected_unit_cost END
                  AS extended_ingredient_cost FROM lines
), component_validity AS (
    SELECT root_recipe_id AS recipe_id, BOOL_AND(calculation_valid IS TRUE) AS valid,
           MIN(root_yield_uom_id::text)::uuid AS yield_uom_id,
           MIN(root_yield_uom) AS yield_uom
    FROM r365.mv_recipe_components GROUP BY root_recipe_id
), recipe_totals AS (
    SELECT r.id AS restaurant_id, m.id AS recipe_id, m.name AS recipe_name,
           c.yield_uom_id AS recipe_yield_uom_id, COALESCE(c.yield_uom, m.yield_uofm) AS recipe_yield_uom,
           COUNT(l.recipe_id) AS ingredient_count,
           COUNT(l.extended_ingredient_cost) AS priced_ingredient_count,
           COUNT(l.recipe_id) - COUNT(l.extended_ingredient_cost) AS missing_ingredient_count,
           COALESCE(SUM(l.extended_ingredient_cost), 0::numeric) AS known_subtotal,
           COALESCE(COUNT(l.recipe_id) > 0 AND COALESCE(c.valid, false)
             AND BOOL_AND(l.calculation_valid AND l.expansion_valid AND l.selected_unit_cost IS NOT NULL)
             AND m.yield_qty > 0 AND c.yield_uom_id IS NOT NULL, false) AS recipe_complete
    FROM restaurant_recipes r JOIN r365.recipe_items m ON m.id = r.recipe_id
    LEFT JOIN component_validity c ON c.recipe_id = m.id
    LEFT JOIN extended_lines l ON l.restaurant_id = r.id AND l.recipe_id = m.id
    GROUP BY r.id, m.id, m.name, m.yield_qty, m.yield_uofm, c.valid, c.yield_uom_id, c.yield_uom
), recipes AS MATERIALIZED (
    SELECT *, CASE WHEN recipe_complete THEN known_subtotal END AS recipe_cost,
           CASE WHEN recipe_complete THEN 'COMPLETE'
                WHEN ingredient_count = 0 THEN 'MISSING_INGREDIENTS'
                WHEN missing_ingredient_count > 0 THEN 'MISSING_OR_INVALID_INGREDIENT'
                ELSE 'INCOMPLETE_EXPANSION' END AS calculation_status FROM recipe_totals
)
