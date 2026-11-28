-- REVIEW ONLY. PostgreSQL 15+. Run manually with ingestion stopped.
-- DESTRUCTIVE: discards existing transaction-level selections for reimport.
-- Review dependencies and capture validation totals BEFORE executing this file.
-- No CASCADE: dependent views/foreign keys must be reviewed, never silently removed.
-- Record existing ownership/grants and restore them for the ingestion role.
BEGIN;
SET LOCAL lock_timeout = '10s';
DROP TABLE toast.selections;

CREATE TABLE toast.selections (
    business_date DATE NOT NULL,
    restaurant_id UUID NOT NULL,
    item_id UUID,
    dining_option_id UUID,
    sales_category_id UUID,
    selection_type TEXT,
    display_name TEXT,
    selection_count BIGINT NOT NULL CHECK (selection_count > 0),
    quantity_sold NUMERIC,
    net_sales NUMERIC,
    refund_amount NUMERIC,
    tax_amount NUMERIC,
    last_synced_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT selections_daily_grain UNIQUE NULLS NOT DISTINCT (
        business_date, restaurant_id, item_id, dining_option_id,
        sales_category_id, selection_type
    )
);

COMMIT;
