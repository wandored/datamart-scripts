), local_ingredients AS MATERIALIZED (
    SELECT *, CASE cost_source WHEN 'INVOICE' THEN invoice_unit_cost
                              WHEN 'INVENTORY' THEN inventory_unit_cost END AS selected_unit_cost,
           %(price_cutoff)s::date - CASE cost_source WHEN 'INVOICE' THEN invoice_date
                                                 WHEN 'INVENTORY' THEN inventory_date END AS price_age_days,
           CASE WHEN reporting_uom_id IS NULL THEN 'INVALID_REPORTING_UOM'
                WHEN inventory_conflict THEN 'CONFLICTING_INVENTORY'
                WHEN cost_source = 'MISSING' THEN 'MISSING_PRICE' ELSE 'COMPLETE' END AS calculation_status
    FROM selected_prices
), company_prices AS MATERIALIZED (
    -- Exactly one independently selected local price per restaurant/item/UofM.
    -- Never read published selected prices or the fallback results as donors.
    SELECT item_id, reporting_uom_id, AVG(selected_unit_cost) AS average_unit_cost,
           COUNT(*) AS fallback_restaurant_count,
           MIN(selected_unit_cost) AS fallback_min_unit_cost,
           MAX(selected_unit_cost) AS fallback_max_unit_cost,
           MIN(%(price_cutoff)s::date - price_age_days) AS fallback_oldest_price_date,
           MAX(%(price_cutoff)s::date - price_age_days) AS fallback_newest_price_date
    FROM local_ingredients
    WHERE cost_source IN ('INVOICE', 'INVENTORY')
      AND selected_unit_cost > 0 AND selected_unit_cost < 'Infinity'::numeric
      AND reporting_uom_id IS NOT NULL
    GROUP BY item_id, reporting_uom_id
), ingredients AS MATERIALIZED (
    SELECT l.restaurant_id, l.item_id, l.reporting_uom_id, l.item_name, l.reporting_uom,
           l.invoice_unit_cost, l.invoice_date, l.inventory_unit_cost, l.inventory_date,
           l.inventory_conflict,
           COALESCE(l.selected_unit_cost, c.average_unit_cost) AS selected_unit_cost,
           CASE WHEN c.average_unit_cost IS NOT NULL THEN 'COMPANY_AVERAGE'
                ELSE l.cost_source END AS cost_source,
           COALESCE(l.price_age_days, %(price_cutoff)s::date - c.fallback_oldest_price_date) AS price_age_days,
           CASE WHEN c.average_unit_cost IS NOT NULL AND l.calculation_status = 'MISSING_PRICE'
                THEN 'COMPLETE' ELSE l.calculation_status END AS calculation_status,
           c.fallback_restaurant_count, c.fallback_min_unit_cost, c.fallback_max_unit_cost,
           c.fallback_oldest_price_date, c.fallback_newest_price_date
    FROM local_ingredients l JOIN restaurants r ON r.id = l.restaurant_id
    LEFT JOIN company_prices c ON l.selected_unit_cost IS NULL
      AND c.item_id = l.item_id AND c.reporting_uom_id = l.reporting_uom_id
