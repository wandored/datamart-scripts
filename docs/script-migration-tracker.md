# Script migration tracker

All existing scripts and supporting Python modules start with **Needs review** unless a conversion is documented below. No prior move to datamart-ingestion has been assumed complete. Tests and SQL definitions are outside this script inventory.

**Needs review** means destination, callers, dependencies, and any equivalent in datamart-ingestion must be checked. **Copied; active** means a new implementation exists while the original remains active. **Archived** requires an explicit user request naming the script or defining its category; record that decision here before moving it into `archive/`.

Before creating any new database-writing script, always ask which database it should target. The intended default is `DataMart-V2` using `/etc/datamart-scripts/datamart_config.json`; always confirm the target with the user before creating the script. Run converted manual updates with `.venv/bin/python -m src.run_v2_updates` after downloading the CSVs. No automated schedule is configured.

The recipe conversions preserve raw R365 export fields. The December 14 reconciliation upserts recipe UUIDs and stages a complete ingredient snapshot, retaining matched line IDs, resolving UUID identities and removing absent lines atomically. Legacy costing/reporting transformations remain separate. See [recipe CSV refresh](recipe-csv-refresh.md) for safeguards, identity metadata and limitations. The user confirmed a successful live DataMart-V2 update on 2026-12-07.

| Script/module | Status | Replacement / review notes |
| --- | --- | --- |
| `db_utils/__inti__.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `db_utils/config.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `db_utils/dbconnect.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `db_utils/fiscal_calendar.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `db_utils/r365_csv_importers.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `db_utils/r365_importers.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `db_utils/r365_utils.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `db_utils/recreate_views.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `db_utils/toast_utils.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `db_utils/v2_config.py` | New; active | DataMart-V2 manual update support. |
| `src/bonus_card_redemption.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/budget-update.py` | Converted; V1 and V2 active | Explicit `--target v2` writes `core.budgets` using V2 configuration, validated restaurant/GL references, transactional staging/upsert and counts; default V1 remains active. CSV/Excel and fiscal-year selection retained. Opt-in `--budget-year` in the manual V2 runner; see `docs/budget-update.md`. |
| `src/bulk-table-update.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/calendar-update.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/holiday_table_update.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/item-conversion-update.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/menu-engineering-online.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/menu-engineering.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/menu-item-map.py` | Archived | User authorized archival on 2026-12-11; preserved at `archive/src/menu-item-map.py`. Shared functions moved to `src/menu_item_matching.py`; use the V2 runner for imports, mapping, and stdout review. |
| `src/menu_item_matching.py` | Reviewed; active shared utility | Extracted unchanged matching/source-read/insert/report functions from the legacy command on 2026-12-11. No CLI or default database connection; V2 target remains explicit in the caller. |
| `src/menu-mapping.py` | Reviewed; active | V2 mapping after menu/POS imports in `src.run_v2_updates`; default inserts, `--dry-run` previews using read-only V2 access. Reuses the consolidated recipe/category setup report. |
| `src/menu-item-mapping.py` | Archived | User authorized consolidation and archival on 2026-12-10. Preserved at `archive/src/menu-item-mapping.py`; setup review now runs with `src.menu-mapping` (V2), using imported tables instead of daily API scans. |
| `src/menu-item-table-update.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/odata-table-update.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/profit_and_loss_store_report.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/profit_loss_comparison.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/purchase-item-update.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/r365-api-request.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/r365-api-update.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/r365-api-update.py`; ingestion now belongs to datamart-ingestion. |
| `src/r365_sync/__init__.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/r365_sync/daily_sales.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/r365_sync/daily_sales.py`; ingestion now belongs to datamart-ingestion. |
| `src/r365_sync/dates.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/r365_sync/dates.py`; ingestion now belongs to datamart-ingestion. |
| `src/r365_sync/dispatcher.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/r365_sync/dispatcher.py`; ingestion now belongs to datamart-ingestion. |
| `src/r365_sync/employee_map.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/r365_sync/employee_map.py`; ingestion now belongs to datamart-ingestion. |
| `src/r365_sync/employees.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/r365_sync/employees.py`; ingestion now belongs to datamart-ingestion. |
| `src/r365_sync/gl_accounts.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/r365_sync/gl_accounts.py`; ingestion now belongs to datamart-ingestion. |
| `src/r365_sync/inventory_counts.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/r365_sync/inventory_counts.py`; ingestion now belongs to datamart-ingestion. |
| `src/r365_sync/invoice_details.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/r365_sync/invoice_details.py`; ingestion now belongs to datamart-ingestion. |
| `src/r365_sync/invoices.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/r365_sync/invoices.py`; ingestion now belongs to datamart-ingestion. |
| `src/r365_sync/item_categories.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/r365_sync/item_categories.py`; ingestion now belongs to datamart-ingestion. |
| `src/r365_sync/jobs.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/r365_sync/jobs.py`; ingestion now belongs to datamart-ingestion. |
| `src/r365_sync/locations.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/r365_sync/locations.py`; ingestion now belongs to datamart-ingestion. |
| `src/r365_sync/purchase_items.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/r365_sync/purchase_items.py`; ingestion now belongs to datamart-ingestion. |
| `src/r365_sync/sales_account.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/r365_sync/sales_account.py`; ingestion now belongs to datamart-ingestion. |
| `src/r365_sync/sales_details.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/r365_sync/sales_details.py`; ingestion now belongs to datamart-ingestion. |
| `src/r365_sync/sales_payments.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/r365_sync/sales_payments.py`; ingestion now belongs to datamart-ingestion. |
| `src/r365_sync/sales_ticket_taxes.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/r365_sync/sales_ticket_taxes.py`; ingestion now belongs to datamart-ingestion. |
| `src/r365_sync/sales_tickets.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/r365_sync/sales_tickets.py`; ingestion now belongs to datamart-ingestion. |
| `src/r365_sync/transactions.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/r365_sync/transactions.py`; ingestion now belongs to datamart-ingestion. |
| `src/r365_sync/units_of_measure.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/r365_sync/units_of_measure.py`; ingestion now belongs to datamart-ingestion. |
| `src/r365_sync/users.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/r365_sync/users.py`; ingestion now belongs to datamart-ingestion. |
| `src/r365_sync/values.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/r365_sync/values.py`; ingestion now belongs to datamart-ingestion. |
| `src/r365_sync/vendor_invoice_details.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/r365_sync/vendor_invoice_details.py`; ingestion now belongs to datamart-ingestion. |
| `src/r365_sync/vendor_invoices.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/r365_sync/vendor_invoices.py`; ingestion now belongs to datamart-ingestion. |
| `src/r365_sync/vendor_items.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/r365_sync/vendor_items.py`; ingestion now belongs to datamart-ingestion. |
| `src/r365_sync/vendors.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/r365_sync/vendors.py`; ingestion now belongs to datamart-ingestion. |
| `src/r365_sync/writing.py` | Reviewed; active shared utility | Generic upsert helper retained for V2 recipe/menu imports and archived regression tests; target comes from the caller. |
| `src/receiving-by-purchased-item.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/recipe-ingredient-update.py` | Copied (source import); active | `src.update_recipe_csvs` → `r365.ingredients`; legacy costing/reporting transformations still need review. |
| `src/recipe-ingredients-flat.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/recipe-table-update.py` | Copied; active | `src.update_recipe_csvs` → `r365.recipe_items`; legacy reporting consumers still need review. |
| `src/run_all_updates.py` | Reviewed; active V1 | Runs legacy public-schema writers against the original DataMart through `.env/pgdb_config.json`; read-only preflight requires V1 tables before any module starts. V2 manual updates use the separate `src.run_v2_updates` runner with explicit V2 configuration. |
| `src/run_v2_updates.py` | Reviewed; active | Authoritative manual V2 runner; recipe/menu imports, mappings, optional budgets, reporting refresh, then read-only recipe audit. Stops on the first execution failure and propagates dry-run to every step; audit configuration warnings do not fail the run. |
| `src/audit_recipes.py` | New; active read-only V2 | Queries the reporting calculation exception view, materialized item conversion flags, source definition flags and active menu recipe assignments. Consolidated stdout/CSV reports, exact global UUID/path counts, advisory configuration warnings, nonzero execution errors, and offline dry-run. Registered after refresh. |
| `src/refresh_reporting.py` | New; active | Explicit V2-only reporting materialized view refresh, `r365.mv_recipe_components` then dependent `r365.mv_recipe_item_quantities`, each followed by ANALYZE and row count. Ordered view collection, transactional rollback, timing logs, nonzero failure status and offline dry-run. Runs after optional budgets and before the read-only audit. |
| `src/stockcount_category_totals.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/suggested_gratuity.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/suggested_gratuity_toast.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/toast-analytics.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/toast-api-update.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/toast-api-update.py`; ingestion now belongs to datamart-ingestion. |
| `src/toast-kitchen.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/toast-menu-items.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/toast_check_item_details.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/toast_employee_duplicates.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/toast_payments.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/toast_product_mix.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/toast_r365_employee_review.py` | Reviewed; active | Read-only Toast/R365 reconciliation with local CSV output; restaurant scope and API credentials use shared `/etc/datamart-scripts/datamart_config.json` configuration. Requires explicit Toast Labor credentials; missing settings now produce an actionable error. No database writes or archival. |
| `src/toast_sync/__init__.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/toast_sync/configuration.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/toast_sync/configuration.py`; ingestion now belongs to datamart-ingestion. |
| `src/toast_sync/dates.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/toast_sync/dates.py`; ingestion now belongs to datamart-ingestion. |
| `src/toast_sync/labor.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/toast_sync/labor.py`; ingestion now belongs to datamart-ingestion. |
| `src/toast_sync/locations.py` | Reviewed; active | Read-only core.restaurants lookup retained for employee reports; does not write to toast. |
| `src/toast_sync/orders.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/toast_sync/orders.py`; ingestion now belongs to datamart-ingestion. |
| `src/toast_sync/restaurants.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/toast_sync/restaurants.py`; ingestion now belongs to datamart-ingestion. |
| `src/toast_sync/selections.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/toast_sync/selections.py`; ingestion now belongs to datamart-ingestion. |
| `src/toast_sync/values.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/toast_sync/values.py`; ingestion now belongs to datamart-ingestion. |
| `src/toast_sync/writing.py` | Archived | User authorized legacy toast/r365 test-writer archival on 2026-12-08; retained at `archive/src/toast_sync/writing.py`; ingestion now belongs to datamart-ingestion. |
| `src/uofm-update.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/update_recipe_csvs.py` | Reconciled; active | V2 recipe upsert and transactional ingredient snapshot refresh; offline dry run and read-only schema validation. No production import/DDL executed during reconciliation. |
| `src/ingredient_snapshot.py`, `src/recipe_schema.py` | New; active helpers | Exact identity resolution, stable line matching, duplicate preservation, staging, reduction safeguards and production/view compatibility checks. |
| `src/update_menu_csvs.py` | New; active | Validates MenuItems.csv and PosItems.csv before upserting both V2 source tables in one transaction; registered before mapping in the manual runner. |
| `src/recipe_snapshot.py` | Retained historical implementation; not used by the manual runner | Pure UUID/alias resolution and multiset planning, dependency checks, transactional ingredient staging/application, and durable exact-name history. Never writes API-managed purchase items. |
| `src/upload_csv_to_db.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/weekly-item-base-cost.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |

Legacy `toast`/`r365` schema test writers and their dedicated support modules were archived at the user’s request on 2026-12-08. Public-schema writers, core/reporting writers, read-only reports, and explicit DataMart-V2 writers remain active. No database objects or data were changed.

## December 14, 2026 recipe reconciliation

Prepared on `feature/v2-ingredient-refresh`. Production metadata confirms
`ingredient_line_id` is GENERATED BY DEFAULT AS IDENTITY despite its NULL
`column_default`; the reference schema now reflects this. A plain-bigint fallback
is also supported. The remote `529caf4` snapshot work supplied completeness and
identity-rule history; its unrelated reporting/costing changes were not imported.
No V1 writers were changed or archived. Recipe masters absent from exports stay
unchanged; historical weekly cost snapshots and all five reporting views remain
untouched. See [verification queries](../db_utils/schema/r365_recipe_post_import_verify.sql).

## Weekly V2 costing (2026-12-14)

`src.update_weekly_recipe_costs` is a new DataMart-V2-only manual writer, pending
operator deployment of `reporting_weekly_costs_migration.sql`. It runs before
recipe/menu imports in `src.run_v2_updates`. `src.weekly_cost_source` adds shared
provenance to the existing reporting refresh transaction. No V1 scripts are
converted, removed, or archived by this change. See
[weekly costing deployment, validation and backfill policy](weekly-recipe-costs.md).


The weekly costing performance correction adds the reviewed, manual V2-only
`r365_convert_uom_fast_paths_migration.sql`. It retains the existing conversion
rules while avoiding equivalence lookups for same-unit/same-measure conversions.
Existing weekly installations apply only that additional migration and refresh
reporting afterward. The costing CLI now reports stages, bounds SQL statement
duration and rolls back cleanly on cancellation. No production migration was run
by development.

- Weekly recipe costs: added explicit DataMart-V2 `--correct` mode with six-day
  calendar deadline, historical composition reuse and atomic correction audit.
  Existing writer/connection target retained. Incremental migration and acceptance
  SQL are documented in `weekly-recipe-costs.md`; no production writes performed.

## December 16, 2026 daily manual utility

`src.run_v2_updates` remains the only runner. Added a lightweight registry/results
contract, independent failure handling and prioritized menu findings. Read-only
production inspection confirmed a stale Toast menu catalog hid The BT Chocolate
Icebox Pie; mapping now supplements missing catalog GUIDs from current top-level
nonvoid sales, with freshness warnings. No Toast ingestion ownership changes,
production writes, schema migrations, V1 changes or scheduling were introduced.
Recipe refresh and frozen weekly publication/correction policies are preserved.
Empty menu/POS CSVs now abort before connecting. See
[daily manual utility](daily-manual-updates.md) for verified sources, execution
order, limitations and validation.

## Inventory template CSV master

- `src.update_inventory_templates`: new independent DataMart-V2 writer, registered in `src.run_v2_updates`; uses explicit V2 configuration and `r365.inventory_templates` only.
- Migration: `db_utils/schema/r365_inventory_templates_migration.sql`. No API child-table writes or legacy archival.
- Manual operation, complete-export safeguards, confirmed source timezone and validation: [Inventory template sync](inventory-template-sync.md).

### B.6.19 — Manual execution monitoring

`src/maintenance_monitoring.py` is a new opt-in V2 metadata writer used only by
`src.run_v2_updates`. The confirmed target is `datamart` via the existing secure
V2 loader, with explicit parameters and a separate bounded monitoring connection.
It writes only existing `monitoring.etl_runs` and `monitoring.etl_job_runs` records.
No schema/grant changes, legacy fallback, module transaction changes, scheduling,
or production execution are included. See [manual monitoring](manual-maintenance-monitoring.md).

### 2026-12-23 — Repeatable weekly costing and menu identity review

- `src/update_weekly_recipe_costs.py`: active DataMart-V2 writer, now current recipes
  at historical prices with repeatable atomic publication. Former freeze/correction
  restrictions retired; advisory locking, provenance, integrity and history retained.
- `src/run_v2_updates.py` / registry: imports and reporting refresh precede costs;
  fiscal selectors forwarded; successful console details require `--verbose`.
- `src/update_menu_csvs.py`, `src/menu-mapping.py`, `src/menu_item_matching.py`:
  active V2 workflows; pre-upsert R365 name comparisons, independent Toast baseline,
  replacement UUID/setup review, preserved ID mappings and detailed CSV evidence.
- `src/r365_sync/writing.py` and `db_utils/r365_csv_importers.py`: reviewed; shared
  upsert and CSV type/identity normalization retained. Name comparisons occur in the
  caller before the existing transaction-owned upserts.
- Company-average SQL adopted from existing `feature/company-average-ingredient-cost`
  implementation to preserve the already-deployed V2 fallback hierarchy/metadata.
- Required review-only deployment SQL: `reporting_weekly_cost_recalculation_migration.sql`
  and `menu_name_review_migration.sql`; read-only validation SQL under `docs/sql/`.
  Reporting view extensions are preserved; current-publication filters protect Menu
  Engineering and Cost of Goods from duplicate run history. System Status monitoring
  history remains unchanged. No production migration executed.
- Legacy in-place correction SQL is retained only as reference; its API is retired
  by migration. No files or active legacy-public writers were archived.

- Menu console follow-up: missing setup now requires a current concept/name match,
  specialty exclusion, and empty Category 2 regardless of saved mapping conflicts.
  Recipe-only and identity diagnostics remain in CSV; evidenced renames are separate.
  This output correction adds no database migration.

- Name-change output follow-up: keep all name evidence in the actions CSV and import
  monitoring metrics; suppress name-change lists from console output, including
  normal Open Food/Open Liquor custom labels. Category 2 setup findings are unchanged.
