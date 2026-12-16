-- Incremental DataMart-V2 migration. Existing snapshots and reporting objects stay in place.
BEGIN;
CREATE TABLE reporting.weekly_cost_corrections (
    correction_id uuid PRIMARY KEY,
    original_run_id uuid NOT NULL REFERENCES reporting.weekly_cost_runs(run_id),
    corrected_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    operator_name text NOT NULL DEFAULT session_user,
    reason text NOT NULL CHECK (length(btrim(reason)) > 0),
    transaction_id bigint NOT NULL DEFAULT txid_current(),
    changes jsonb NOT NULL CHECK (jsonb_typeof(changes) = 'array' AND jsonb_array_length(changes) > 0)
);
CREATE INDEX weekly_corrections_original_idx ON reporting.weekly_cost_corrections(original_run_id, corrected_at);

CREATE FUNCTION reporting.reject_weekly_audit_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Weekly correction audit is append-only';
END $$;
CREATE TRIGGER protect_correction_audit BEFORE UPDATE OR DELETE OR TRUNCATE
ON reporting.weekly_cost_corrections FOR EACH STATEMENT
EXECUTE FUNCTION reporting.reject_weekly_audit_mutation();

-- Checks the calendar again using the database clock, including after lock waits.
CREATE FUNCTION reporting.check_weekly_correction_window(target uuid) RETURNS void
LANGUAGE plpgsql STABLE SET search_path = pg_catalog AS $$
DECLARE ending date; starting date; n bigint; today date;
BEGIN
    SELECT min(c.date), max(c.date), count(*) INTO starting, ending, n
    FROM core.calendar c JOIN reporting.weekly_cost_runs r
      ON (c.year,c.period,c.week) = (r.fiscal_year,r.fiscal_period,r.fiscal_week)
    WHERE r.run_id = target AND r.execution_status = 'PUBLISHED'
      AND c.week_start = r.week_start AND c.week_end = r.week_end;
    today := (clock_timestamp() AT TIME ZONE 'America/New_York')::date;
    IF n <> 7 OR ending - starting <> 6 OR extract(isodow FROM ending) <> 2
       OR today <= ending OR today > ending + 6 THEN
        RAISE EXCEPTION 'Published week is outside the six-day correction window';
    END IF;
END $$;

CREATE OR REPLACE FUNCTION reporting.protect_weekly_cost_snapshot() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE target_run uuid;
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
            ('weekly_ingredient_cost','weekly_recipe_cost','weekly_recipe_ingredient_cost') THEN
            PERFORM reporting.check_weekly_correction_window(target_run);
            IF EXISTS (SELECT 1 FROM reporting.weekly_cost_corrections c,
                              jsonb_array_elements(c.changes) change
                       WHERE c.original_run_id = target_run AND c.transaction_id = txid_current()
                         AND change->>'table' = TG_TABLE_NAME
                         AND change->'previous' = to_jsonb(OLD)
                         AND change->'proposed' = to_jsonb(NEW)) THEN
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

-- Only this narrowly granted function writes corrections. No new runtime table UPDATE grants.
CREATE FUNCTION reporting.publish_weekly_correction(
    target uuid, correction uuid, correction_reason text, records jsonb
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE change jsonb; tab text; allowed text[]; assignments text; key_filter text; matched bigint;
BEGIN
    PERFORM pg_advisory_xact_lock(738102465);
    PERFORM reporting.check_weekly_correction_window(target);
    IF correction_reason IS NULL OR btrim(correction_reason) = '' THEN
        RAISE EXCEPTION 'Correction reason is required';
    END IF;
    INSERT INTO reporting.weekly_cost_corrections(correction_id, original_run_id, reason, changes)
    VALUES (correction, target, correction_reason, records);
    FOR change IN SELECT * FROM jsonb_array_elements(records) LOOP
        tab := change->>'table';
        allowed := CASE tab
            WHEN 'weekly_ingredient_cost' THEN ARRAY['invoice_unit_cost','invoice_date',
                'selected_unit_cost','cost_source','price_age_days','calculation_status']
            WHEN 'weekly_recipe_cost' THEN ARRAY['priced_ingredient_count','missing_ingredient_count',
                'known_subtotal','recipe_cost','recipe_complete','calculation_status']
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
REVOKE ALL ON FUNCTION reporting.publish_weekly_correction(uuid,uuid,text,jsonb) FROM PUBLIC;
COMMIT;
