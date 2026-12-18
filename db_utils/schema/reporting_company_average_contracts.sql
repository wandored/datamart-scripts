-- DataMart-V2 additive Menu Engineering / B.6.12 recipe-cost contract extension.
-- Apply after reporting_company_average_costs_migration.sql and existing reporting views.
-- Preserve deployed definitions, column order, dependencies, ownership and grants.
-- This does not change any actual COGS or inventory view.
BEGIN;
SET LOCAL lock_timeout = '5s';
DO $$
DECLARE contract record; definition text; join_condition text; new_columns text;
BEGIN
    FOR contract IN SELECT * FROM (VALUES
      ('v_menu_recipe_history', 'weekly_recipe_cost',
       'run_id,restaurant_id,recipe_id', 'detail.contains_estimated_prices'),
      ('v_menu_ingredient_history', 'weekly_ingredient_cost',
       'run_id,restaurant_id,item_id',
       'detail.fallback_restaurant_count, detail.fallback_min_unit_cost, detail.fallback_max_unit_cost, detail.fallback_oldest_price_date, detail.fallback_newest_price_date'),
      ('v_menu_recipe_ingredients', 'weekly_ingredient_cost',
       'run_id,restaurant_id,item_id',
       'detail.fallback_restaurant_count, detail.fallback_min_unit_cost, detail.fallback_max_unit_cost, detail.fallback_oldest_price_date, detail.fallback_newest_price_date'),
      ('v_menu_daily', 'weekly_recipe_cost',
       'run_id,restaurant_id,recipe_id', 'detail.contains_estimated_prices'),
      ('v_cogs_theoretical_menu_weekly', 'weekly_recipe_cost',
       'run_id,restaurant_id,recipe_id', 'detail.contains_estimated_prices')
    ) AS contracts(view_name, detail_table, keys, extra_columns)
    LOOP
        -- Fail closed if a required deployed reporting contract is missing.
        definition := rtrim(pg_get_viewdef(format('reporting.%I', contract.view_name)::regclass, true), E';\n ');
        -- SELECT * views may already expose fields if they were created after
        -- the table migration. Append only fields absent from the current view.
        SELECT string_agg(btrim(expression), ', ' ORDER BY ordinal)
          INTO new_columns
        FROM unnest(string_to_array(contract.extra_columns, ','))
          WITH ORDINALITY AS extra(expression, ordinal)
        WHERE NOT EXISTS (
            SELECT 1 FROM pg_attribute a
            WHERE a.attrelid = format('reporting.%I', contract.view_name)::regclass
              AND a.attname = btrim(split_part(expression, '.', 2))
              AND a.attnum > 0 AND NOT a.attisdropped);
        IF new_columns IS NULL THEN CONTINUE; END IF;
        SELECT string_agg(format('detail.%I = existing.%I', key, key), ' AND ')
          INTO join_condition FROM unnest(string_to_array(contract.keys, ',')) key;
        IF contract.detail_table='weekly_ingredient_cost' THEN
            join_condition := join_condition || ' AND detail.reporting_uom_id IS NOT DISTINCT FROM existing.reporting_uom_id';
        END IF;
        EXECUTE format('CREATE OR REPLACE VIEW reporting.%I AS
          SELECT existing.*, %s FROM (%s) existing
          LEFT JOIN reporting.%I detail ON %s',
          contract.view_name, new_columns, definition, contract.detail_table, join_condition);
    END LOOP;
END $$;
COMMIT;
