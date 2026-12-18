-- Set-based costing; the only source precedence policy is in selected_prices.
WITH original AS MATERIALIZED (
    SELECT * FROM reporting.weekly_cost_runs WHERE run_id = %(original_run_id)s
), price_restaurants AS MATERIALIZED (
    SELECT r.id FROM original o
    CROSS JOIN LATERAL jsonb_to_recordset(o.source_document->'restaurants')
        AS r(id integer, active boolean, r365_guid uuid)
    WHERE r.active AND EXISTS (
        SELECT 1 FROM jsonb_to_recordset(o.source_document->'locations') AS l(id uuid)
        WHERE l.id=r.r365_guid)
), restaurants AS MATERIALIZED (
    SELECT id FROM price_restaurants WHERE (%(restaurant_id)s::integer IS NULL OR id = %(restaurant_id)s)
), quantities AS MATERIALIZED (
    SELECT q.* FROM original o CROSS JOIN LATERAL jsonb_to_recordset(o.source_document->'quantities')
    AS q(recipe_id uuid, item_id uuid, item_name text, reporting_uom_id uuid, reporting_uom text,
         quantity_reporting numeric, item_calculation_valid boolean, reporting_conversion_valid boolean,
         recipe_complete boolean, invalid_component_count bigint)
), invoice_days AS (
    SELECT p.restaurant_id, p.item_id, p.reporting_uom_id, p.date,
           SUM(p.price_observation_amount)::numeric /
               NULLIF(SUM(p.price_observation_quantity)::numeric, 0) AS unit_cost
    FROM reporting.v_product_purchases_daily p
    JOIN price_restaurants r ON r.id = p.restaurant_id
    WHERE p.date <= %(week_end)s AND p.price_observation_count > 0
    GROUP BY p.restaurant_id, p.item_id, p.reporting_uom_id, p.date
    HAVING SUM(p.price_observation_quantity) > 0 AND SUM(p.price_observation_amount) > 0
       AND SUM(p.price_observation_quantity) < 'Infinity'::numeric
       AND SUM(p.price_observation_amount) < 'Infinity'::numeric
), invoices AS (
    SELECT DISTINCT ON (restaurant_id, item_id, reporting_uom_id) *
    FROM invoice_days ORDER BY restaurant_id, item_id, reporting_uom_id, date DESC
), source_prices AS (
    SELECT old.restaurant_id, old.item_id, old.reporting_uom_id, old.item_name, old.reporting_uom,
           i.unit_cost AS invoice_unit_cost, i.date AS invoice_date,
           old.inventory_unit_cost, old.inventory_date, old.inventory_conflict,
           (i.unit_cost, i.date) IS DISTINCT FROM
             (baseline.invoice_unit_cost, baseline.invoice_date) AS corrected_invoice
    FROM reporting.weekly_ingredient_cost old
    JOIN price_restaurants r ON r.id = old.restaurant_id
    LEFT JOIN invoices i ON i.restaurant_id = old.restaurant_id AND i.item_id = old.item_id
        AND i.reporting_uom_id IS NOT DISTINCT FROM old.reporting_uom_id
    LEFT JOIN LATERAL (
        SELECT (jsonb_populate_record(NULL::reporting.weekly_ingredient_cost,
                    COALESCE((SELECT change->'previous'
                        FROM reporting.weekly_cost_corrections c,
                             jsonb_array_elements(c.changes) change
                        WHERE c.original_run_id = old.run_id
                          AND change->>'table' = 'weekly_ingredient_cost'
                          AND change->'previous'->>'restaurant_id' = old.restaurant_id::text
                          AND change->'previous'->>'item_id' = old.item_id::text
                          AND change->'previous'->'reporting_uom_id' IS NOT DISTINCT FROM to_jsonb(old)->'reporting_uom_id'
                        ORDER BY c.corrected_at, c.correction_id LIMIT 1), to_jsonb(old)))).*
    ) baseline ON true
    WHERE old.run_id = %(original_run_id)s
    UNION ALL
    -- Late historical invoices can supply a new donor key. They do not create
    -- new snapshot rows; proposals below still join only existing recipients.
    SELECT i.restaurant_id, i.item_id, i.reporting_uom_id, NULL::text, NULL::text,
           i.unit_cost, i.date, NULL::numeric, NULL::date, false, false
    FROM invoices i
    WHERE i.item_id IS NOT NULL AND NOT EXISTS (
        SELECT 1 FROM reporting.weekly_ingredient_cost old
        WHERE old.run_id=%(original_run_id)s AND old.restaurant_id=i.restaurant_id
          AND old.item_id=i.item_id
          AND old.reporting_uom_id IS NOT DISTINCT FROM i.reporting_uom_id)
), selected_prices AS MATERIALIZED (
    SELECT *, CASE
        WHEN reporting_uom_id IS NULL THEN 'MISSING'
        WHEN corrected_invoice AND invoice_unit_cost IS NOT NULL THEN 'INVOICE'
        WHEN inventory_unit_cost IS NOT NULL AND
             (invoice_unit_cost IS NULL OR inventory_date >= invoice_date) THEN 'INVENTORY'
        WHEN invoice_unit_cost IS NOT NULL THEN 'INVOICE' ELSE 'MISSING' END AS cost_source
    FROM source_prices

-- COMPANY_PRICES
), lines AS MATERIALIZED (
    SELECT old.restaurant_id, old.recipe_id, old.item_id, old.item_name,
           old.reporting_uom_id, old.reporting_uom, old.quantity_reporting,
           i.selected_unit_cost, i.cost_source, old.calculation_valid,
           COALESCE((SELECT BOOL_AND(q.recipe_complete IS TRUE AND q.invalid_component_count = 0)
                     FROM quantities q WHERE q.recipe_id = old.recipe_id), false) AS expansion_valid
    FROM reporting.weekly_recipe_ingredient_cost old JOIN restaurants r ON r.id = old.restaurant_id
    LEFT JOIN ingredients i ON i.restaurant_id = old.restaurant_id AND i.item_id = old.item_id
        AND i.reporting_uom_id IS NOT DISTINCT FROM old.reporting_uom_id
    WHERE old.run_id = %(original_run_id)s
), extended_lines AS MATERIALIZED (
    SELECT *, CASE WHEN calculation_valid THEN quantity_reporting * selected_unit_cost END
                  AS extended_ingredient_cost FROM lines
), component_validity AS (
    SELECT root_recipe_id AS recipe_id, BOOL_AND(calculation_valid IS TRUE) AS valid,
           MIN(root_yield_uom_id::text)::uuid AS yield_uom_id,
           MIN(root_yield_uom) AS yield_uom
    FROM original o CROSS JOIN LATERAL jsonb_to_recordset(o.source_document->'components')
        AS c(root_recipe_id uuid, calculation_valid boolean, root_yield_uom_id uuid, root_yield_uom text)
    GROUP BY root_recipe_id
), recipe_totals AS (
    SELECT r.id AS restaurant_id, m.id AS recipe_id, m.name AS recipe_name,
           c.yield_uom_id AS recipe_yield_uom_id, COALESCE(c.yield_uom, m.yield_uofm) AS recipe_yield_uom,
           COALESCE(BOOL_OR(l.cost_source = 'COMPANY_AVERAGE'), false) AS contains_estimated_prices,
           COUNT(l.recipe_id) AS ingredient_count,
           COUNT(l.extended_ingredient_cost) AS priced_ingredient_count,
           COUNT(l.recipe_id) - COUNT(l.extended_ingredient_cost) AS missing_ingredient_count,
           COALESCE(SUM(l.extended_ingredient_cost), 0::numeric) AS known_subtotal,
           COALESCE(COUNT(l.recipe_id) > 0 AND COALESCE(c.valid, false)
             AND BOOL_AND(l.calculation_valid AND l.expansion_valid AND l.selected_unit_cost IS NOT NULL)
             AND m.yield_qty > 0 AND c.yield_uom_id IS NOT NULL, false) AS recipe_complete
    FROM restaurants r CROSS JOIN original o
    CROSS JOIN LATERAL jsonb_to_recordset(o.source_document->'recipes')
        AS m(id uuid, name text, yield_qty numeric, yield_uofm text)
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
, proposals AS (
    SELECT 'weekly_ingredient_cost' AS table_name, to_jsonb(old) AS previous,
           to_jsonb(old) || jsonb_build_object(
             'invoice_unit_cost', n.invoice_unit_cost, 'invoice_date', n.invoice_date,
             'selected_unit_cost', n.selected_unit_cost, 'cost_source', n.cost_source,
             'fallback_restaurant_count', n.fallback_restaurant_count,
             'fallback_min_unit_cost', n.fallback_min_unit_cost,
             'fallback_max_unit_cost', n.fallback_max_unit_cost,
             'fallback_oldest_price_date', n.fallback_oldest_price_date,
             'fallback_newest_price_date', n.fallback_newest_price_date,
             'price_age_days', n.price_age_days, 'calculation_status', n.calculation_status) AS proposed,
           EXISTS (SELECT 1 FROM source_prices s WHERE s.restaurant_id=n.restaurant_id
             AND s.item_id=n.item_id AND s.reporting_uom_id IS NOT DISTINCT FROM n.reporting_uom_id
             AND s.corrected_invoice) AND n.inventory_unit_cost IS NOT NULL
             AND n.inventory_date >= n.invoice_date AS inventory_masks_invoice
    FROM ingredients n JOIN reporting.weekly_ingredient_cost old
      ON old.run_id = %(original_run_id)s AND old.restaurant_id = n.restaurant_id
      AND old.item_id = n.item_id AND old.reporting_uom_id IS NOT DISTINCT FROM n.reporting_uom_id
    UNION ALL
    SELECT 'weekly_recipe_cost', to_jsonb(old), to_jsonb(old) || jsonb_build_object(
        'priced_ingredient_count', n.priced_ingredient_count, 'missing_ingredient_count', n.missing_ingredient_count,
        'known_subtotal', n.known_subtotal, 'recipe_cost', n.recipe_cost,
        'contains_estimated_prices', n.contains_estimated_prices,
        'recipe_complete', n.recipe_complete, 'calculation_status', n.calculation_status), false
    FROM recipes n JOIN reporting.weekly_recipe_cost old
      ON old.run_id = %(original_run_id)s AND old.restaurant_id = n.restaurant_id AND old.recipe_id = n.recipe_id
    UNION ALL
    SELECT 'weekly_recipe_ingredient_cost', to_jsonb(old), to_jsonb(old) || jsonb_build_object(
        'selected_unit_cost', i.selected_unit_cost,
        'extended_ingredient_cost', CASE WHEN old.calculation_valid
            THEN old.quantity_reporting * i.selected_unit_cost END), false
    FROM reporting.weekly_recipe_ingredient_cost old JOIN restaurants r ON r.id = old.restaurant_id
    LEFT JOIN ingredients i ON i.restaurant_id = old.restaurant_id AND i.item_id = old.item_id
      AND i.reporting_uom_id IS NOT DISTINCT FROM old.reporting_uom_id
    WHERE old.run_id = %(original_run_id)s
)
SELECT table_name AS "table", previous, proposed, inventory_masks_invoice,
       previous IS DISTINCT FROM proposed AS changed
FROM proposals p WHERE previous IS DISTINCT FROM proposed
    OR (table_name = 'weekly_recipe_cost' AND EXISTS (
        SELECT 1 FROM reporting.weekly_recipe_ingredient_cost line JOIN proposals ingredient
          ON ingredient.table_name = 'weekly_ingredient_cost'
         AND ingredient.previous IS DISTINCT FROM ingredient.proposed
         AND ingredient.previous->>'restaurant_id' = line.restaurant_id::text
         AND ingredient.previous->>'item_id' = line.item_id::text
         AND ingredient.previous->'reporting_uom_id' = to_jsonb(line)->'reporting_uom_id'
        WHERE line.run_id = %(original_run_id)s
          AND line.restaurant_id::text = p.previous->>'restaurant_id'
          AND line.recipe_id::text = p.previous->>'recipe_id'))
ORDER BY table_name, previous::text
