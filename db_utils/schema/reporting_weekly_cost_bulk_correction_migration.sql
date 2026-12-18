-- Incremental DataMart-V2 migration after company-average costing.
-- Replaces only the correction publisher and snapshot-protection function.
-- Existing tables, audit rows, triggers, grants, and correction window remain.
BEGIN;
SET LOCAL lock_timeout = '5s';

CREATE OR REPLACE FUNCTION reporting.protect_weekly_cost_snapshot() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
DECLARE target_run uuid; row_key jsonb;
BEGIN
    IF TG_OP = 'TRUNCATE' THEN RAISE EXCEPTION 'Weekly snapshots cannot be truncated'; END IF;
    IF TG_OP = 'DELETE' THEN target_run := OLD.run_id;
    ELSE target_run := NEW.run_id; END IF;
    IF TG_TABLE_NAME = 'weekly_cost_runs' THEN
        IF TG_OP <> 'INSERT' AND OLD.execution_status IN ('PUBLISHED','FAILED') THEN
            RAISE EXCEPTION 'Completed weekly runs are immutable';
        END IF;
    ELSE
        IF TG_OP = 'UPDATE' AND TG_TABLE_NAME IN
            ('weekly_ingredient_cost','weekly_recipe_cost','weekly_recipe_ingredient_cost')
           AND to_regclass('pg_temp.weekly_correction_authorized') IS NOT NULL THEN
            IF TG_TABLE_NAME = 'weekly_ingredient_cost' THEN
                row_key := jsonb_build_array(OLD.item_id::text, OLD.reporting_uom_id::text);
            ELSIF TG_TABLE_NAME = 'weekly_recipe_cost' THEN
                row_key := jsonb_build_array(OLD.recipe_id::text);
            ELSE
                row_key := jsonb_build_array(OLD.recipe_id::text, OLD.line_number::text);
            END IF;
            -- The publisher alone creates this indexed table. The matching audit
            -- row must have been inserted by its SECURITY DEFINER call in this
            -- transaction. Exact old and new records are checked at every row.
            IF EXISTS (
                SELECT 1 FROM pg_temp.weekly_correction_authorized a
                JOIN reporting.weekly_cost_corrections c ON c.correction_id = a.correction_id
                WHERE a.run_id = target_run AND a.table_name = TG_TABLE_NAME
                  AND a.restaurant_id = OLD.restaurant_id AND a.record_key = row_key
                  AND a.previous = to_jsonb(OLD) AND a.proposed = to_jsonb(NEW)
                  AND c.original_run_id = target_run
                  AND c.transaction_id = txid_current()
            ) THEN
                PERFORM reporting.check_weekly_correction_window(target_run);
                RETURN NEW;
            END IF;
        END IF;
        IF TG_OP <> 'INSERT' THEN RAISE EXCEPTION 'Weekly snapshot rows require audited corrections'; END IF;
        IF NOT EXISTS (SELECT 1 FROM reporting.weekly_cost_runs
                       WHERE run_id = target_run AND execution_status = 'RUNNING') THEN
            RAISE EXCEPTION 'Snapshot rows require a running parent';
        END IF;
    END IF;
    IF TG_OP = 'DELETE' THEN RETURN OLD; ELSE RETURN NEW; END IF;
END $$;

-- The existing four-argument signature and EXECUTE grants are preserved. The
-- caller stages changed records in pg_temp.weekly_correction_input, then passes
-- NULL for records. The input is untrusted and fully validated here. No runtime
-- table UPDATE grant or trigger bypass is needed.
CREATE OR REPLACE FUNCTION reporting.publish_weekly_correction(
    target uuid, correction uuid, correction_reason text, records jsonb
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE stage_started timestamptz; expected bigint; updated bigint;
BEGIN
    PERFORM pg_advisory_xact_lock(738102465);
    PERFORM reporting.check_weekly_correction_window(target);
    IF correction_reason IS NULL OR btrim(correction_reason) = '' THEN
        RAISE EXCEPTION 'Correction reason is required';
    END IF;
    IF records IS NOT NULL OR to_regclass('pg_temp.weekly_correction_input') IS NULL THEN
        RAISE EXCEPTION 'Stage changed correction rows before publication';
    END IF;
    IF to_regclass('pg_temp.weekly_correction_authorized') IS NOT NULL THEN
        RAISE EXCEPTION 'Only one staged correction is allowed per transaction';
    END IF;

    stage_started := clock_timestamp();
    CREATE TEMP TABLE weekly_correction_authorized ON COMMIT DROP AS
    SELECT target AS run_id, correction AS correction_id, input."table" AS table_name,
           (input.previous->>'restaurant_id')::integer AS restaurant_id,
           CASE input."table"
               WHEN 'weekly_ingredient_cost' THEN
                   jsonb_build_array(input.previous->>'item_id',
                                     input.previous->>'reporting_uom_id')
               WHEN 'weekly_recipe_cost' THEN jsonb_build_array(input.previous->>'recipe_id')
               WHEN 'weekly_recipe_ingredient_cost' THEN
                   jsonb_build_array(input.previous->>'recipe_id',
                                     input.previous->>'line_number')
           END AS record_key,
           (input.previous->>'item_id')::uuid AS item_id,
           (input.previous->>'reporting_uom_id')::uuid AS reporting_uom_id,
           (input.previous->>'recipe_id')::uuid AS recipe_id,
           (input.previous->>'line_number')::bigint AS line_number,
           (input.previous->>'fiscal_year')::integer AS fiscal_year,
           (input.previous->>'fiscal_period')::integer AS fiscal_period,
           (input.previous->>'fiscal_week')::integer AS fiscal_week,
           input.previous, input.proposed, input.inventory_masks_invoice, input.changed
    FROM pg_temp.weekly_correction_input input;
    CREATE UNIQUE INDEX weekly_correction_authorized_key
        ON pg_temp.weekly_correction_authorized (table_name, restaurant_id, record_key);
    ANALYZE pg_temp.weekly_correction_authorized;

    SELECT count(*) INTO expected FROM pg_temp.weekly_correction_authorized;
    IF expected = 0 OR EXISTS (
        SELECT 1 FROM pg_temp.weekly_correction_authorized a
        WHERE a.table_name NOT IN
            ('weekly_ingredient_cost','weekly_recipe_cost','weekly_recipe_ingredient_cost')
          OR a.restaurant_id IS NULL OR a.record_key IS NULL
          OR jsonb_typeof(a.previous) IS DISTINCT FROM 'object'
          OR jsonb_typeof(a.proposed) IS DISTINCT FROM 'object'
          OR a.previous->>'run_id' IS DISTINCT FROM target::text
          OR a.proposed->>'run_id' IS DISTINCT FROM target::text
          OR a.previous IS NOT DISTINCT FROM a.proposed
          OR a.changed IS DISTINCT FROM true
          OR (a.previous - CASE a.table_name
              WHEN 'weekly_ingredient_cost' THEN ARRAY[
                  'invoice_unit_cost','invoice_date','selected_unit_cost','cost_source',
                  'price_age_days','calculation_status','fallback_restaurant_count',
                  'fallback_min_unit_cost','fallback_max_unit_cost',
                  'fallback_oldest_price_date','fallback_newest_price_date']
              WHEN 'weekly_recipe_cost' THEN ARRAY[
                  'priced_ingredient_count','missing_ingredient_count','known_subtotal',
                  'recipe_cost','recipe_complete','calculation_status','contains_estimated_prices']
              WHEN 'weekly_recipe_ingredient_cost' THEN ARRAY[
                  'selected_unit_cost','extended_ingredient_cost']
              ELSE ARRAY[]::text[] END)
             IS DISTINCT FROM
             (a.proposed - CASE a.table_name
              WHEN 'weekly_ingredient_cost' THEN ARRAY[
                  'invoice_unit_cost','invoice_date','selected_unit_cost','cost_source',
                  'price_age_days','calculation_status','fallback_restaurant_count',
                  'fallback_min_unit_cost','fallback_max_unit_cost',
                  'fallback_oldest_price_date','fallback_newest_price_date']
              WHEN 'weekly_recipe_cost' THEN ARRAY[
                  'priced_ingredient_count','missing_ingredient_count','known_subtotal',
                  'recipe_cost','recipe_complete','calculation_status','contains_estimated_prices']
              WHEN 'weekly_recipe_ingredient_cost' THEN ARRAY[
                  'selected_unit_cost','extended_ingredient_cost']
              ELSE ARRAY[]::text[] END)
    ) THEN
        RAISE EXCEPTION 'Correction must change only allowed costs on the original snapshot';
    END IF;
    RAISE NOTICE 'Correction stage validation: % rows in % ms', expected,
        round(extract(epoch FROM clock_timestamp() - stage_started) * 1000);
    RAISE LOG 'Weekly correction %: staged % rows in % ms', correction, expected,
        round(extract(epoch FROM clock_timestamp() - stage_started) * 1000);

    stage_started := clock_timestamp();
    INSERT INTO reporting.weekly_cost_corrections
        (correction_id, original_run_id, reason, changes, calculation_version)
    SELECT correction, target, correction_reason,
           jsonb_agg(jsonb_build_object(
               'table', a.table_name, 'previous', a.previous, 'proposed', a.proposed,
               'inventory_masks_invoice', a.inventory_masks_invoice, 'changed', true)),
           'weekly-cost-v3-company-average'
    FROM pg_temp.weekly_correction_authorized a;
    RAISE NOTICE 'Correction audit insert: % ms',
        round(extract(epoch FROM clock_timestamp() - stage_started) * 1000);
    RAISE LOG 'Weekly correction %: audit insert in % ms', correction,
        round(extract(epoch FROM clock_timestamp() - stage_started) * 1000);

    stage_started := clock_timestamp();
    UPDATE reporting.weekly_ingredient_cost old SET
        invoice_unit_cost = proposed.invoice_unit_cost,
        invoice_date = proposed.invoice_date,
        selected_unit_cost = proposed.selected_unit_cost,
        cost_source = proposed.cost_source,
        price_age_days = proposed.price_age_days,
        calculation_status = proposed.calculation_status,
        fallback_restaurant_count = proposed.fallback_restaurant_count,
        fallback_min_unit_cost = proposed.fallback_min_unit_cost,
        fallback_max_unit_cost = proposed.fallback_max_unit_cost,
        fallback_oldest_price_date = proposed.fallback_oldest_price_date,
        fallback_newest_price_date = proposed.fallback_newest_price_date
    FROM pg_temp.weekly_correction_authorized a
    CROSS JOIN LATERAL jsonb_populate_record(
        NULL::reporting.weekly_ingredient_cost, a.proposed) proposed
    WHERE a.table_name = 'weekly_ingredient_cost'
      AND old.run_id = target AND old.restaurant_id = a.restaurant_id
      AND old.fiscal_year = a.fiscal_year
      AND old.fiscal_period = a.fiscal_period
      AND old.fiscal_week = a.fiscal_week
      AND old.item_id = a.item_id
      AND old.reporting_uom_id IS NOT DISTINCT FROM a.reporting_uom_id
      AND to_jsonb(old) = a.previous;
    GET DIAGNOSTICS updated = ROW_COUNT;
    SELECT count(*) INTO expected FROM pg_temp.weekly_correction_authorized
        WHERE table_name = 'weekly_ingredient_cost';
    IF updated <> expected THEN RAISE EXCEPTION 'Stale or duplicate ingredient correction'; END IF;
    RAISE NOTICE 'Correction ingredient update: % rows in % ms', updated,
        round(extract(epoch FROM clock_timestamp() - stage_started) * 1000);
    RAISE LOG 'Weekly correction %: ingredient update % rows in % ms', correction,
        updated, round(extract(epoch FROM clock_timestamp() - stage_started) * 1000);

    stage_started := clock_timestamp();
    UPDATE reporting.weekly_recipe_cost old SET
        priced_ingredient_count = proposed.priced_ingredient_count,
        missing_ingredient_count = proposed.missing_ingredient_count,
        known_subtotal = proposed.known_subtotal,
        recipe_cost = proposed.recipe_cost,
        recipe_complete = proposed.recipe_complete,
        calculation_status = proposed.calculation_status,
        contains_estimated_prices = proposed.contains_estimated_prices
    FROM pg_temp.weekly_correction_authorized a
    CROSS JOIN LATERAL jsonb_populate_record(
        NULL::reporting.weekly_recipe_cost, a.proposed) proposed
    WHERE a.table_name = 'weekly_recipe_cost'
      AND old.run_id = target AND old.restaurant_id = a.restaurant_id
      AND old.recipe_id = a.recipe_id AND to_jsonb(old) = a.previous;
    GET DIAGNOSTICS updated = ROW_COUNT;
    SELECT count(*) INTO expected FROM pg_temp.weekly_correction_authorized
        WHERE table_name = 'weekly_recipe_cost';
    IF updated <> expected THEN RAISE EXCEPTION 'Stale or duplicate recipe correction'; END IF;
    RAISE NOTICE 'Correction recipe update: % rows in % ms', updated,
        round(extract(epoch FROM clock_timestamp() - stage_started) * 1000);
    RAISE LOG 'Weekly correction %: recipe update % rows in % ms', correction,
        updated, round(extract(epoch FROM clock_timestamp() - stage_started) * 1000);

    stage_started := clock_timestamp();
    UPDATE reporting.weekly_recipe_ingredient_cost old SET
        selected_unit_cost = proposed.selected_unit_cost,
        extended_ingredient_cost = proposed.extended_ingredient_cost
    FROM pg_temp.weekly_correction_authorized a
    CROSS JOIN LATERAL jsonb_populate_record(
        NULL::reporting.weekly_recipe_ingredient_cost, a.proposed) proposed
    WHERE a.table_name = 'weekly_recipe_ingredient_cost'
      AND old.run_id = target AND old.restaurant_id = a.restaurant_id
      AND old.recipe_id = a.recipe_id AND old.line_number = a.line_number
      AND to_jsonb(old) = a.previous;
    GET DIAGNOSTICS updated = ROW_COUNT;
    SELECT count(*) INTO expected FROM pg_temp.weekly_correction_authorized
        WHERE table_name = 'weekly_recipe_ingredient_cost';
    IF updated <> expected THEN RAISE EXCEPTION 'Stale or duplicate recipe-line correction'; END IF;
    RAISE NOTICE 'Correction recipe-line update: % rows in % ms', updated,
        round(extract(epoch FROM clock_timestamp() - stage_started) * 1000);
    RAISE LOG 'Weekly correction %: recipe-line update % rows in % ms', correction,
        updated, round(extract(epoch FROM clock_timestamp() - stage_started) * 1000);

    PERFORM reporting.check_weekly_correction_window(target);
END $$;

COMMIT;
