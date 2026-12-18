-- DataMart-V2 only. Apply after weekly corrections and current-cost tables.
BEGIN;
SET LOCAL lock_timeout = '5s';
ALTER TABLE reporting.weekly_ingredient_cost
    ADD COLUMN fallback_restaurant_count bigint,
    ADD COLUMN fallback_min_unit_cost numeric,
    ADD COLUMN fallback_max_unit_cost numeric,
    ADD COLUMN fallback_oldest_price_date date,
    ADD COLUMN fallback_newest_price_date date;
ALTER TABLE reporting.current_ingredient_cost
    ADD COLUMN fallback_restaurant_count bigint,
    ADD COLUMN fallback_min_unit_cost numeric,
    ADD COLUMN fallback_max_unit_cost numeric,
    ADD COLUMN fallback_oldest_price_date date,
    ADD COLUMN fallback_newest_price_date date;
ALTER TABLE reporting.weekly_ingredient_cost DROP CONSTRAINT weekly_ingredient_cost_cost_source_check;
ALTER TABLE reporting.weekly_ingredient_cost ADD CONSTRAINT weekly_ingredient_cost_cost_source_check
    CHECK (cost_source IN ('INVOICE','INVENTORY','MISSING','COMPANY_AVERAGE'));
ALTER TABLE reporting.weekly_ingredient_cost ADD CONSTRAINT company_average_provenance CHECK (
    (cost_source = 'COMPANY_AVERAGE' AND fallback_restaurant_count IS NOT NULL
     AND fallback_restaurant_count > 0 AND fallback_min_unit_cost IS NOT NULL
     AND fallback_max_unit_cost IS NOT NULL AND fallback_oldest_price_date IS NOT NULL
     AND fallback_newest_price_date IS NOT NULL
     AND fallback_min_unit_cost > 0 AND fallback_min_unit_cost <= selected_unit_cost
     AND selected_unit_cost <= fallback_max_unit_cost AND fallback_max_unit_cost < 'Infinity'::numeric
     AND fallback_oldest_price_date <= fallback_newest_price_date
     AND fallback_newest_price_date <= week_end)
    OR (cost_source <> 'COMPANY_AVERAGE' AND fallback_restaurant_count IS NULL
        AND fallback_min_unit_cost IS NULL AND fallback_max_unit_cost IS NULL
        AND fallback_oldest_price_date IS NULL AND fallback_newest_price_date IS NULL));
ALTER TABLE reporting.weekly_recipe_cost ADD COLUMN contains_estimated_prices boolean;
ALTER TABLE reporting.current_recipe_cost ADD COLUMN contains_estimated_prices boolean;
ALTER TABLE reporting.weekly_cost_corrections ADD COLUMN calculation_version text;
CREATE OR REPLACE FUNCTION reporting.publish_weekly_correction(
    target uuid, correction uuid, correction_reason text, records jsonb
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE change jsonb; tab text; allowed text[]; assignments text; key_filter text; matched bigint;
BEGIN
    PERFORM pg_advisory_xact_lock(738102465);
    PERFORM reporting.check_weekly_correction_window(target);
    IF correction_reason IS NULL OR btrim(correction_reason) = '' THEN
        RAISE EXCEPTION 'Correction reason is required';
    END IF;
    INSERT INTO reporting.weekly_cost_corrections(correction_id, original_run_id, reason, changes, calculation_version)
    VALUES (correction, target, correction_reason, records, 'weekly-cost-v3-company-average');
    FOR change IN SELECT * FROM jsonb_array_elements(records) LOOP
        tab := change->>'table';
        allowed := CASE tab
            WHEN 'weekly_ingredient_cost' THEN ARRAY['invoice_unit_cost','invoice_date',
                'selected_unit_cost','cost_source','price_age_days','calculation_status',
                'fallback_restaurant_count','fallback_min_unit_cost','fallback_max_unit_cost',
                'fallback_oldest_price_date','fallback_newest_price_date']
            WHEN 'weekly_recipe_cost' THEN ARRAY['priced_ingredient_count','missing_ingredient_count',
                'known_subtotal','recipe_cost','recipe_complete','calculation_status','contains_estimated_prices']
            WHEN 'weekly_recipe_ingredient_cost' THEN ARRAY['selected_unit_cost','extended_ingredient_cost']
            ELSE NULL END;
        IF allowed IS NULL OR change->'previous'->>'run_id' IS DISTINCT FROM target::text
           OR ((change->'previous') - allowed) IS DISTINCT FROM ((change->'proposed') - allowed)
           OR change->'previous' = change->'proposed' THEN
            RAISE EXCEPTION 'Correction must change only costs on the original snapshot';
        END IF;
        SELECT string_agg(format('%I = proposed.%I', col, col), ', ') INTO assignments
        FROM unnest(allowed) col;
        key_filter := CASE tab
            WHEN 'weekly_ingredient_cost' THEN
                'old.item_id = proposed.item_id AND old.reporting_uom_id IS NOT DISTINCT FROM proposed.reporting_uom_id'
            WHEN 'weekly_recipe_cost' THEN 'old.recipe_id = proposed.recipe_id'
            ELSE 'old.recipe_id = proposed.recipe_id AND old.line_number = proposed.line_number' END;
        EXECUTE format('UPDATE reporting.%I old SET %s
            FROM jsonb_populate_record(NULL::reporting.%I, $1) proposed
            WHERE old.run_id = proposed.run_id AND old.restaurant_id = proposed.restaurant_id
              AND %s AND to_jsonb(old) = $2', tab, assignments, tab, key_filter)
        USING change->'proposed', change->'previous';
        GET DIAGNOSTICS matched = ROW_COUNT;
        IF matched <> 1 THEN RAISE EXCEPTION 'Stale or duplicate correction; retry preview'; END IF;
    END LOOP;
    PERFORM reporting.check_weekly_correction_window(target);
END $$;
COMMIT;
