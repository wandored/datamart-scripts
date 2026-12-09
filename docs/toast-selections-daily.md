# Daily Toast selections

> Archived on 2026-12-08: legacy `toast`/`r365` ingestion writers are now
> under `archive/src/` and replaced by datamart-ingestion. Commands and
> schema instructions below are historical reference, not active run instructions.
> V2 manual CSV imports remain in `src.run_v2_updates`.

The aggregation is ported from `datamart-ingestion` commit `d8d2a1e`.
`toast.selections` stores one row per `(business_date, restaurant_id, item_id,
dining_option_id, sales_category_id, selection_type)`. PostgreSQL 15's `UNIQUE
NULLS NOT DISTINCT` enforces this grain even with null dimensions. There is no
synthetic ID. Measures use unconstrained `NUMERIC`, matching source precision.
The [table definitions](../db_utils/schema/toast_orders.sql) describe fresh
installations. Neither ingestion nor dry run executes DDL.

## Extraction and measures

Selections come from fully paginated `/orders/v2/ordersBulk` business-day requests.
Existing normalization validates and deduplicates order/selection GUIDs before
aggregation. Individual selections remain in memory for graph validation and the
unchanged applied-tax/discount records.

`src/toast_sync/selections.py` uses the reference aggregation, validation, and
partition writer without changing their logic:

| Column | Calculation |
| --- | --- |
| selection_count | Count of retained selection rows |
| quantity_sold | SUM(quantity) |
| net_sales | SUM(receiptLinePrice) |
| refund_amount | SUM(refundDetails.refundAmount) |
| tax_amount | SUM(tax) |
| display_name | Maximum non-null name (Python string ordering) |
| last_synced_at | Offset-bearing UTC observation timestamp |

Only `selection.voided is True` excludes a selection. False/null flags are retained;
order/check voids are not propagated. Parents and modifiers participate equally,
including sellable modifiers, zero-price rows and rows without an item reference.
Business dates come from order `businessDate`, never selection timestamps.
Restaurant-specific sales-category GUIDs and nullable dimensions are preserved.
No order-level dining-option fallback is introduced. Null measure inputs are
ignored, but all-null groups remain null. Decimal precision widens for source
scales and sum size. Prices are neither multiplied by quantity nor reduced by
refunds. Tax refunds and payment/service-charge refunds are not added.

## Replacement

Each complete restaurant/day is aggregated and validated before the write
transaction. Rejected orders or conflicting duplicates prevent replacement of
that day's selections; existing valid-order upserts for other tables still run.
API extraction/pagination failure writes nothing for the day. A successful empty
day, no selections, or all voided selections clears stale aggregates for that
partition.

The existing `DatabaseConnection` transaction includes all six tables. Selections
acquire a transaction advisory lock for each restaurant/day, DELETE only that
partition, then bulk INSERT its new aggregates. Empty replacements are locked
and deleted too. Reruns replace totals rather than incrementing them. Failure in
any insert or later table write rolls back the whole transaction. Counts publish
after commit; selections report replacement rows as inserted and zero updated.

This repository retains its existing explicit date, daily, weekly, fiscal-period,
and dry-run CLI behavior. It has no Orders modified-time polling mode; the
reference's modified-window discovery/refetch path is therefore not ported.
Replay both old and new business dates when an order moves between dates.
Other tables retain their existing UUID upserts and service-charge tax linkage.
Locks serialize writes, but Toast pagination is not a database snapshot. Avoid
overlapping imports of the same partition because a later writer may have fetched
an older source snapshot.

## Schema upgrade and consumers

Existing transaction-level selections require the separate
[review-only rebuild](../db_utils/schema/toast_selections_daily_migration.sql).
It is copied from the reference proposal and drops/recreates only selections,
without CASCADE. **It discards individual rows and must be manually reviewed with
ingestion stopped.** The all-table `CREATE TABLE IF NOT EXISTS` file does not
upgrade an existing selections table. No schema migration was executed for this
port.

Review database dependencies, ownership/grants, and external reports before
rebuilding. Restore permissions including SELECT/INSERT/DELETE and replay desired
historical dates with the existing CLI. Old rows are discarded rather than
converted. The importer will not automatically repopulate historical days.

Applied discounts/taxes retain their transaction-level `selection_id` values,
but cannot join to a persisted individual selection anymore. The only checked-in
report consuming this table, `db_utils/schema/thanksgiving_sales.sql`, now uses
`business_date`, `quantity_sold`, and `net_sales`. Its existing `price` and `total`
output aliases both sum line sales; totals are no longer multiplied by quantity.
Other consumers outside this repository were not inspected.

Before the rebuild, capture representative totals from the old table in a SQL
session that will remain open (substitute the intended date/restaurant):

```sql
CREATE TEMP TABLE toast_selection_source_totals AS
SELECT business_date, restaurant_id, item_id, dining_option_id,
       sales_category_id, selection_type, COUNT(*) AS selection_count,
       SUM(quantity) AS quantity_sold, SUM(receipt_line_price) AS net_sales,
       SUM(refund_amount) AS refund_amount, SUM(tax) AS tax_amount
FROM toast.selections
WHERE business_date = DATE '2026-09-30'
  AND restaurant_id = '00000000-0000-0000-0000-000000002328'::uuid
  AND voided IS NOT TRUE
GROUP BY business_date, restaurant_id, item_id, dining_option_id,
         sales_category_id, selection_type;
```

After rebuilding/reimporting the same day, compare in the same session. Expect
zero differences; `EXCEPT ALL` handles nulls without rounding:

```sql
WITH actual AS (
    SELECT business_date, restaurant_id, item_id, dining_option_id,
           sales_category_id, selection_type, selection_count,
           quantity_sold, net_sales, refund_amount, tax_amount
    FROM toast.selections
    WHERE business_date = DATE '2026-09-30'
      AND restaurant_id = '00000000-0000-0000-0000-000000002328'::uuid
)
SELECT 'source_only' AS difference, missing.*
FROM (SELECT * FROM pg_temp.toast_selection_source_totals
      EXCEPT ALL SELECT * FROM actual) AS missing
UNION ALL
SELECT 'aggregate_only', extra.*
FROM (SELECT * FROM actual
      EXCEPT ALL SELECT * FROM pg_temp.toast_selection_source_totals) AS extra;
```

Fresh API data may differ from stale/incomplete old imports. Investigate source
changes rather than rounding away differences. Aggregates alone cannot recreate
individual records without a captured baseline or source snapshot.

## Offline validation

`tests/test_toast_selections_daily.py` ports the reference tests applicable to the
business-date importer, covering dimensions, nulls, parents/modifiers, voids,
refunds, precision, rejected orders, pagination failures, empty snapshots,
idempotency, partition isolation and transaction rollback.

Optional comparison tests load the reference checkout read-only and compare
normalized source selections, aggregate records, daily workflow, SQL write calls,
and schema/proposal text using identical synthetic input:

```sh
DATAMART_INGESTION_REFERENCE=~/Projects/datamart-ingestion \
  .venv/bin/python -m unittest discover -s tests -p 'test_toast_selections*.py'
```

Use synthetic configuration for offline tests. PostgreSQL integration tests remain
disabled unless explicitly authorized; no live API requests, database writes,
schema rebuilds or host credentials are needed for these unit tests.
