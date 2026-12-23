-- DataMart-V2; manual deployment only. Retains every existing run and result row.
-- Apply after reporting_weekly_costs_migration.sql (correction migration optional).
BEGIN;
SELECT pg_advisory_xact_lock(738102465);
ALTER TABLE reporting.weekly_ingredient_cost
    ADD COLUMN IF NOT EXISTS fallback_restaurant_count bigint,
    ADD COLUMN IF NOT EXISTS fallback_min_unit_cost numeric,
    ADD COLUMN IF NOT EXISTS fallback_max_unit_cost numeric,
    ADD COLUMN IF NOT EXISTS fallback_oldest_price_date date,
    ADD COLUMN IF NOT EXISTS fallback_newest_price_date date;
ALTER TABLE reporting.weekly_ingredient_cost DROP CONSTRAINT weekly_ingredient_cost_cost_source_check;
ALTER TABLE reporting.weekly_ingredient_cost ADD CONSTRAINT weekly_ingredient_cost_cost_source_check
    CHECK (cost_source IN ('INVOICE','INVENTORY','MISSING','COMPANY_AVERAGE'));
ALTER TABLE reporting.weekly_ingredient_cost DROP CONSTRAINT IF EXISTS company_average_provenance;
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
ALTER TABLE reporting.weekly_recipe_cost ADD COLUMN IF NOT EXISTS contains_estimated_prices boolean;


-- Existing standalone current-cost tables use the same result projection.
ALTER TABLE IF EXISTS reporting.current_ingredient_cost
    ADD COLUMN IF NOT EXISTS fallback_restaurant_count bigint,
    ADD COLUMN IF NOT EXISTS fallback_min_unit_cost numeric,
    ADD COLUMN IF NOT EXISTS fallback_max_unit_cost numeric,
    ADD COLUMN IF NOT EXISTS fallback_oldest_price_date date,
    ADD COLUMN IF NOT EXISTS fallback_newest_price_date date;
ALTER TABLE IF EXISTS reporting.current_recipe_cost
    ADD COLUMN IF NOT EXISTS contains_estimated_prices boolean;

ALTER TABLE reporting.weekly_cost_runs ADD COLUMN is_current boolean NOT NULL DEFAULT false;
ALTER TABLE reporting.weekly_cost_runs ADD COLUMN price_cutoff date;
-- Bootstrap metadata without changing historical calculation data.
ALTER TABLE reporting.weekly_cost_runs DISABLE TRIGGER protect_snapshot;
UPDATE reporting.weekly_cost_runs SET is_current = execution_status = 'PUBLISHED',
    price_cutoff = week_end;
ALTER TABLE reporting.weekly_cost_runs ENABLE TRIGGER protect_snapshot;
ALTER TABLE reporting.weekly_cost_runs ADD CONSTRAINT weekly_current_is_published
    CHECK (NOT is_current OR execution_status = 'PUBLISHED');
ALTER TABLE reporting.weekly_cost_runs ADD CONSTRAINT weekly_price_cutoff
    CHECK (price_cutoff <= week_end);
DROP INDEX reporting.weekly_cost_one_publication;
CREATE UNIQUE INDEX weekly_cost_one_publication ON reporting.weekly_cost_runs
    (fiscal_year, fiscal_period, fiscal_week) WHERE is_current;

-- Version result identities by run, retaining the existing run-based foreign key.
DO $$
DECLARE constraint_name text;
BEGIN
    SELECT conname INTO STRICT constraint_name FROM pg_constraint
    WHERE conrelid = 'reporting.weekly_ingredient_cost'::regclass AND contype = 'u';
    EXECUTE format('ALTER TABLE reporting.weekly_ingredient_cost DROP CONSTRAINT %I', constraint_name);
END $$;
ALTER TABLE reporting.weekly_ingredient_cost ADD CONSTRAINT weekly_ingredient_run_identity
    UNIQUE NULLS NOT DISTINCT (run_id, restaurant_id, item_id, reporting_uom_id);
ALTER TABLE reporting.weekly_recipe_cost DROP CONSTRAINT weekly_recipe_cost_pkey;
ALTER TABLE reporting.weekly_recipe_cost ADD PRIMARY KEY (run_id, restaurant_id, recipe_id);

CREATE OR REPLACE FUNCTION reporting.protect_weekly_cost_snapshot() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
DECLARE cutoff date;
BEGIN
    IF TG_OP = 'TRUNCATE' THEN RAISE EXCEPTION 'Weekly history cannot be truncated'; END IF;
    IF TG_TABLE_NAME = 'weekly_cost_runs' THEN
        IF TG_OP = 'UPDATE' AND OLD.execution_status = 'PUBLISHED'
           AND OLD.is_current AND NOT NEW.is_current
           AND (to_jsonb(OLD) - 'is_current') = (to_jsonb(NEW) - 'is_current')
           AND EXISTS (SELECT FROM reporting.weekly_cost_runs r
                       WHERE (r.fiscal_year,r.fiscal_period,r.fiscal_week) =
                             (OLD.fiscal_year,OLD.fiscal_period,OLD.fiscal_week)
                         AND r.execution_status = 'RUNNING') THEN
            RETURN NEW;
        END IF;
        IF TG_OP = 'DELETE' OR (TG_OP = 'UPDATE' AND OLD.execution_status IN ('PUBLISHED','FAILED')) THEN
            RAISE EXCEPTION 'Completed weekly execution history is immutable';
        END IF;
    ELSE
        IF TG_OP <> 'INSERT' THEN RAISE EXCEPTION 'Weekly result history is append-only'; END IF;
        SELECT price_cutoff INTO cutoff FROM reporting.weekly_cost_runs
        WHERE run_id = NEW.run_id AND execution_status = 'RUNNING';
        IF NOT FOUND THEN
            RAISE EXCEPTION 'Result rows require a running parent';
        END IF;
        IF TG_TABLE_NAME = 'weekly_ingredient_cost' THEN
            IF cutoff IS NULL OR NEW.invoice_date > cutoff OR NEW.inventory_date > cutoff
               OR NEW.fallback_newest_price_date > cutoff THEN
                RAISE EXCEPTION 'Ingredient price exceeds effective cutoff';
            END IF;
        END IF;
    END IF;
    RETURN NEW;
END $$;

-- Called only after all new result rows are inserted, inside the publication savepoint.
-- The caller marks the new run PUBLISHED/is_current in the same transaction.
CREATE FUNCTION reporting.supersede_weekly_publication(target uuid) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
DECLARE candidate reporting.weekly_cost_runs;
BEGIN
    PERFORM pg_advisory_xact_lock(738102465);
    SELECT * INTO STRICT candidate FROM reporting.weekly_cost_runs
    WHERE run_id = target AND execution_status = 'RUNNING';
    IF NOT EXISTS (SELECT FROM reporting.weekly_recipe_cost WHERE run_id = target) THEN
        RAISE EXCEPTION 'Empty publication refused';
    END IF;
    UPDATE reporting.weekly_cost_runs SET is_current = false
    WHERE (fiscal_year,fiscal_period,fiscal_week) =
          (candidate.fiscal_year,candidate.fiscal_period,candidate.fiscal_week) AND is_current;
END $$;

-- Retire the in-place correction API, retaining its audit table if installed.
-- Callers must use the normal calculator so recipe composition is refreshed too.
CREATE OR REPLACE FUNCTION reporting.check_weekly_correction_window(target uuid) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'In-place corrections retired; run normal weekly recalculation';
END $$;

-- Rewrite only the publication predicate on views directly reading run history.
-- pg_get_viewdef retains deployed fallback/COGS extensions and column order.
DO $$
DECLARE v record; definition text; updated text;
BEGIN
    FOR v IN SELECT DISTINCT c.oid,c.relname FROM pg_class c
        JOIN pg_namespace n ON n.oid=c.relnamespace
        JOIN pg_rewrite rw ON rw.ev_class=c.oid
        JOIN pg_depend d ON d.objid=rw.oid AND d.classid='pg_rewrite'::regclass
        WHERE n.nspname='reporting' AND c.relkind='v'
          AND d.refobjid='reporting.weekly_cost_runs'::regclass LOOP
        definition := pg_get_viewdef(v.oid,true);
        updated := regexp_replace(definition,
            '([a-z_][a-z_0-9]*[.])?execution_status = ''PUBLISHED''::text',
            '\1execution_status = ''PUBLISHED''::text AND \1is_current', 'g');
        IF updated <> definition THEN
            EXECUTE format('CREATE OR REPLACE VIEW reporting.%I AS %s',v.relname,updated);
        END IF;
    END LOOP;
END $$;
COMMIT;
