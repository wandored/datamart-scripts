-- DataMart V2: independent CSV template master, never the API child table.
-- Verified core.restaurants.id is integer; inherit the existing R365 table owner.
BEGIN;
DO $$
BEGIN
    IF (SELECT atttypid FROM pg_attribute
        WHERE attrelid = 'core.restaurants'::regclass AND attname = 'id') <> 'integer'::regtype THEN
        RAISE EXCEPTION 'Expected integer core.restaurants.id';
    END IF;
END $$;
CREATE TABLE r365.inventory_templates (
    id integer PRIMARY KEY CHECK (id > 0),
    restaurant_id integer NOT NULL REFERENCES core.restaurants(id),
    location_name text NOT NULL,
    name text NOT NULL,
    recurrence text NOT NULL,
    item_count integer NOT NULL CHECK (item_count >= 0),
    is_gl_posting boolean,
    is_active boolean NOT NULL DEFAULT TRUE,
    created_on timestamptz,
    modified_on timestamptz,
    first_imported_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    last_synced_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX inventory_templates_restaurant_active_recurrence_idx
    ON r365.inventory_templates (restaurant_id, is_active, recurrence);
DO $$
DECLARE owner_name text;
BEGIN
    SELECT pg_get_userbyid(relowner) INTO STRICT owner_name
    FROM pg_class WHERE oid = 'r365.inventory_counts'::regclass;
    EXECUTE format('ALTER TABLE r365.inventory_templates OWNER TO %I', owner_name);
END $$;
COMMIT;
