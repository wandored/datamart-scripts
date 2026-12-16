-- DataMart-V2 only. Apply manually after reviewing docs/weekly-recipe-costs.md.
-- Deliberately no IF NOT EXISTS: an incompatible existing object must fail loudly.
BEGIN;
CREATE TABLE reporting.weekly_cost_source_state (
    id boolean PRIMARY KEY DEFAULT true CHECK (id),
    revision bigint NOT NULL DEFAULT 1,
    changed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    refreshed_at timestamptz,
    refreshed_revision bigint,
    source_fingerprint text
);
INSERT INTO reporting.weekly_cost_source_state (id) VALUES (true);
CREATE FUNCTION reporting.invalidate_weekly_cost_source() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    -- API upserts can issue INSERT/UPDATE statements without changing any source row.
    -- Transition tables compare sets once per statement, avoiding per-row state writes.
    IF TG_OP = 'INSERT' THEN
        IF NOT EXISTS (SELECT FROM new_rows) THEN RETURN NULL; END IF;
    ELSIF TG_OP = 'DELETE' THEN
        IF NOT EXISTS (SELECT FROM old_rows) THEN RETURN NULL; END IF;
    ELSIF TG_OP = 'UPDATE' THEN
        IF NOT EXISTS (
            (SELECT * FROM old_rows EXCEPT ALL SELECT * FROM new_rows)
            UNION ALL
            (SELECT * FROM new_rows EXCEPT ALL SELECT * FROM old_rows)
        ) THEN RETURN NULL; END IF;
    END IF;
    UPDATE reporting.weekly_cost_source_state
    SET revision = revision + 1, changed_at = clock_timestamp(),
        refreshed_at = NULL, refreshed_revision = NULL WHERE id;
    RETURN NULL;
END $$;
-- Statement transition tables avoid marking identical API upserts as recipe changes.
DO $$
DECLARE source_table text;
BEGIN
    FOREACH source_table IN ARRAY ARRAY[
        'core.restaurants','r365.locations','r365.recipe_items','r365.ingredients',
        'r365.purchase_items','r365.units_of_measure','r365.menu_items','core.menu_item_mapping'] LOOP
        EXECUTE format('CREATE TRIGGER weekly_cost_source_inserted AFTER INSERT ON %s '
          'REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT '
          'EXECUTE FUNCTION reporting.invalidate_weekly_cost_source()', source_table);
        EXECUTE format('CREATE TRIGGER weekly_cost_source_updated AFTER UPDATE ON %s '
          'REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows FOR EACH STATEMENT '
          'EXECUTE FUNCTION reporting.invalidate_weekly_cost_source()', source_table);
        EXECUTE format('CREATE TRIGGER weekly_cost_source_deleted AFTER DELETE ON %s '
          'REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT '
          'EXECUTE FUNCTION reporting.invalidate_weekly_cost_source()', source_table);
        EXECUTE format('CREATE TRIGGER weekly_cost_source_truncated AFTER TRUNCATE ON %s '
          'FOR EACH STATEMENT EXECUTE FUNCTION reporting.invalidate_weekly_cost_source()', source_table);
    END LOOP;
END $$;

CREATE TABLE reporting.weekly_cost_runs (
    run_id uuid PRIMARY KEY,
    fiscal_year integer NOT NULL, fiscal_period integer NOT NULL, fiscal_week integer NOT NULL,
    week_index integer NOT NULL, week_start date NOT NULL, week_end date NOT NULL,
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(), completed_at timestamptz,
    execution_status text NOT NULL CHECK (execution_status IN ('RUNNING','PUBLISHED','FAILED')),
    calculation_version text NOT NULL,
    snapshot_basis text NOT NULL CHECK (snapshot_basis IN
        ('FROZEN_WEEKLY_SNAPSHOT','CURRENT_RECIPE_HISTORICAL_PRICES')),
    composition_verified boolean NOT NULL,
    source_revision bigint NOT NULL, source_changed_at timestamptz NOT NULL,
    source_refreshed_at timestamptz NOT NULL,
    source_fingerprint text NOT NULL,
    -- Shared, immutable raw expansion and assignments once per week, not per restaurant.
    source_document jsonb NOT NULL,
    restaurants_processed bigint, ingredient_records bigint, recipe_records bigint,
    complete_recipe_count bigint, incomplete_recipe_count bigint,
    missing_price_count bigint, cost_source_distribution jsonb,
    failure_code text,
    CHECK (week_end >= week_start),
    CHECK (composition_verified = (snapshot_basis = 'FROZEN_WEEKLY_SNAPSHOT'))
);
CREATE UNIQUE INDEX weekly_cost_one_publication ON reporting.weekly_cost_runs
    (fiscal_year, fiscal_period, fiscal_week) WHERE execution_status = 'PUBLISHED';

CREATE TABLE reporting.weekly_ingredient_cost (
    run_id uuid NOT NULL REFERENCES reporting.weekly_cost_runs(run_id),
    restaurant_id integer NOT NULL, item_id uuid NOT NULL, item_name text,
    reporting_uom_id uuid, reporting_uom text,
    fiscal_year integer NOT NULL, fiscal_period integer NOT NULL, fiscal_week integer NOT NULL,
    week_index integer NOT NULL, week_start date NOT NULL, week_end date NOT NULL,
    invoice_unit_cost numeric, invoice_date date,
    inventory_unit_cost numeric, inventory_date date,
    inventory_conflict boolean NOT NULL,
    selected_unit_cost numeric, cost_source text NOT NULL CHECK (cost_source IN ('INVOICE','INVENTORY','MISSING')),
    price_age_days integer, calculation_status text NOT NULL,
    calculated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE NULLS NOT DISTINCT (restaurant_id, fiscal_year, fiscal_period, fiscal_week, item_id, reporting_uom_id),
    CHECK (invoice_date <= week_end AND inventory_date <= week_end),
    CHECK (selected_unit_cost IS NULL OR selected_unit_cost > 0),
    CHECK ((cost_source = 'MISSING') = (selected_unit_cost IS NULL)),
    CHECK (cost_source <> 'INVOICE' OR
           (invoice_date IS NOT NULL AND selected_unit_cost = invoice_unit_cost)),
    CHECK (cost_source <> 'INVENTORY' OR
           (inventory_date IS NOT NULL AND selected_unit_cost = inventory_unit_cost))
);
CREATE INDEX weekly_ingredient_run_idx ON reporting.weekly_ingredient_cost (run_id);
CREATE TABLE reporting.weekly_recipe_cost (
    run_id uuid NOT NULL REFERENCES reporting.weekly_cost_runs(run_id),
    restaurant_id integer NOT NULL, recipe_id uuid NOT NULL, recipe_name text,
    recipe_yield_uom_id uuid, recipe_yield_uom text,
    fiscal_year integer NOT NULL, fiscal_period integer NOT NULL, fiscal_week integer NOT NULL,
    week_index integer NOT NULL, week_start date NOT NULL, week_end date NOT NULL,
    ingredient_count bigint NOT NULL, priced_ingredient_count bigint NOT NULL,
    missing_ingredient_count bigint NOT NULL,
    known_subtotal numeric NOT NULL, recipe_cost numeric,
    recipe_complete boolean NOT NULL, calculation_status text NOT NULL,
    calculated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (restaurant_id, fiscal_year, fiscal_period, fiscal_week, recipe_id),
    UNIQUE (run_id, restaurant_id, recipe_id),
    CHECK (recipe_complete = (recipe_cost IS NOT NULL)),
    CHECK (ingredient_count >= priced_ingredient_count AND priced_ingredient_count >= 0),
    CHECK (missing_ingredient_count = ingredient_count - priced_ingredient_count),
    CHECK (NOT recipe_complete OR
           (ingredient_count > 0 AND missing_ingredient_count = 0 AND recipe_cost = known_subtotal))
);
CREATE INDEX weekly_recipe_run_idx ON reporting.weekly_recipe_cost (run_id);
CREATE TABLE reporting.weekly_recipe_ingredient_cost (
    run_id uuid NOT NULL, restaurant_id integer NOT NULL, recipe_id uuid NOT NULL,
    line_number bigint NOT NULL,
    item_id uuid, item_name text, reporting_uom_id uuid, reporting_uom text,
    quantity_reporting numeric, selected_unit_cost numeric, extended_ingredient_cost numeric,
    calculation_valid boolean NOT NULL,
    FOREIGN KEY (run_id, restaurant_id, recipe_id)
        REFERENCES reporting.weekly_recipe_cost (run_id, restaurant_id, recipe_id),
    PRIMARY KEY (run_id, restaurant_id, recipe_id, line_number)
);
CREATE TABLE reporting.weekly_menu_recipe_assignment (
    run_id uuid NOT NULL REFERENCES reporting.weekly_cost_runs(run_id),
    restaurant_id integer NOT NULL, toast_menu_item_id uuid NOT NULL,
    r365_menu_item_id uuid NOT NULL, r365_pos_item_id bigint,
    recipe_id uuid, menu_name text, menu_active boolean,
    PRIMARY KEY (run_id, restaurant_id, toast_menu_item_id)
);

CREATE FUNCTION reporting.protect_weekly_cost_snapshot() RETURNS trigger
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
        IF TG_OP <> 'INSERT' THEN RAISE EXCEPTION 'Weekly snapshot rows are append-only'; END IF;
        IF NOT EXISTS (SELECT 1 FROM reporting.weekly_cost_runs
                       WHERE run_id = target_run AND execution_status = 'RUNNING') THEN
            RAISE EXCEPTION 'Snapshot rows require a running parent';
        END IF;
    END IF;
    IF TG_OP = 'DELETE' THEN RETURN OLD; ELSE RETURN NEW; END IF;
END $$;
DO $$
DECLARE t text;
BEGIN
    FOREACH t IN ARRAY ARRAY['weekly_cost_runs','weekly_ingredient_cost','weekly_recipe_cost',
                            'weekly_recipe_ingredient_cost','weekly_menu_recipe_assignment'] LOOP
        EXECUTE format('CREATE TRIGGER protect_snapshot BEFORE INSERT OR UPDATE OR DELETE ON reporting.%I '
                       'FOR EACH ROW EXECUTE FUNCTION reporting.protect_weekly_cost_snapshot()', t);
        EXECUTE format('CREATE TRIGGER protect_snapshot_truncate BEFORE TRUNCATE ON reporting.%I '
                       'FOR EACH STATEMENT EXECUTE FUNCTION reporting.protect_weekly_cost_snapshot()', t);
    END LOOP;
END $$;
COMMIT;
