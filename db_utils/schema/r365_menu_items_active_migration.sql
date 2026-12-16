-- Apply to DataMart-V2 before the next menu CSV import or mapping run.
-- Existing rows start active; the next nonempty, complete MenuItems.csv import
-- marks missing IDs inactive. Historical rows and references are preserved.
BEGIN;
ALTER TABLE r365.menu_items
    ADD COLUMN IF NOT EXISTS is_active boolean NOT NULL DEFAULT TRUE;
COMMENT ON COLUMN r365.menu_items.is_active IS
    'Present in the latest nonempty complete MenuItems export. Missing IDs are retained as inactive; returning IDs reactivate.';
COMMIT;
