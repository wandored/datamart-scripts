-- DataMart-V2 only. Apply manually before deploying menu imports/mapping.
BEGIN;
CREATE TABLE core.menu_name_observations (
    source_system text NOT NULL CHECK (source_system IN ('Toast','R365 menu','R365 POS')),
    source_id text NOT NULL,
    restaurant_key text NOT NULL DEFAULT '',
    name text,
    observed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (source_system, source_id, restaurant_key)
);
CREATE TABLE core.menu_name_changes (
    change_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_system text NOT NULL,
    source_id text NOT NULL,
    restaurant_key text NOT NULL DEFAULT '',
    previous_name text,
    current_name text,
    evidence text NOT NULL,
    detected_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX menu_changes_identity ON core.menu_name_changes
    (source_system,source_id,restaurant_key,detected_at DESC);
COMMIT;
