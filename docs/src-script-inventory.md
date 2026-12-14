# Source Script Inventory

Legacy `toast`/`r365` schema ingestion was archived on 2026-12-08 in favor of
datamart-ingestion. Historical entries are labeled below; exact archived paths
are in [the migration tracker](script-migration-tracker.md). Public-schema writers
and V2 manual updates remain active.

## API imports and synchronization

| Script | Description |
|---|---|
| `archive/src/r365-api-update.py` | Archived: main R365 importer: daily modification updates, weekly updates, fiscal bulk imports, and POS/menu CSV imports. |
| `archive/src/toast-api-update.py` | Archived: main Toast importer for restaurants, orders, labor, and configuration, with daily, weekly, and fiscal-period modes. |
| `bulk-table-update.py` | Older bulk importer for R365 transactions, transaction details, labor, and sales data into public tables. |
| `odata-table-update.py` | Updates older reference tables for GL accounts, jobs, locations, companies, items, and sales accounts. |
| `r365-api-request.py` | Diagnostic utility for inspecting R365 responses; currently exports vendor invoice data. |
| `run_all_updates.py` | Runs a predefined sequence of older reference, recipe, and costing updates, stopping on the first failure. |

## Menu items, recipes, and costing

The authoritative manual V2 runner `run_v2_updates.py` calls `update_recipe_csvs.py`,
`update_menu_csvs.py`, `menu-mapping.py`, optional budgets, and finally
`refresh_reporting.py`, then the read-only `audit_recipes.py`. All use explicit V2
configuration. Execution failure stops subsequent steps; `--dry-run` previews
without database changes.

| Script | Description |
|---|---|
| `menu-mapping.py` | Active V2 mapping command, called after CSV imports by `run_v2_updates.py`; exports reviews and prints items missing category 2. |
| `menu_item_matching.py` | Shared matching, database operations, and reporting functions; connection and target supplied by the V2 command. |
| `refresh_reporting.py` | Refreshes and analyzes reporting materialized views in explicit dependency order after imports; logs timing/counts and supports an offline dry run. |
| `audit_recipes.py` | Read-only post-refresh recipe exception summaries and CSV; configuration warnings are advisory, database failures are nonzero. |
| `update_recipe_csvs.py` | Validates complete V2 recipe/ingredient exports, plans stable UUID relationships, and synchronizes composition in one transaction; dry-run reads V2 without writes. |
| `recipe_snapshot.py` | Shared exact UUID/name-history resolution, duplicate-preserving snapshot reconciliation, and dependency-safe recipe retirement. |
| `archive/src/menu-item-map.py` | Archived on 2026-12-11; legacy database command superseded by the V2 workflow. |
| `archive/src/menu-item-mapping.py` | Archived on 2026-12-10 after consolidation into the mapping commands; historical API-based discovery implementation. |
| `menu-item-table-update.py` | Imports `MenuItems_R365.csv` into the older menu-items table, adding concept, categories, and sales-account information. |
| `toast-menu-items.py` | Traverses Toast menus and groups to populate the older `toast_menu_items` table with UUIDs, concepts, and sales categories. |
| `recipe-table-update.py` | Imports recipe IDs, names, reporting units, and yields from `RecipeItems.csv`. |
| `recipe-ingredient-update.py` | Rebuilds recipe-ingredient relationships, latest ingredient costs, and location-specific recipe costs. |
| `recipe-ingredients-flat.py` | Expands nested prep recipes into base ingredients and rebuilds flattened ingredient and menu-recipe tables. |
| `purchase-item-update.py` | Imports R365 purchase-item definitions, including categories, units, conversions, and active status. |
| `item-conversion-update.py` | Combines purchased-item API data and recipe CSV data to maintain weight, volume, and each-unit conversions. |
| `uofm-update.py` | Updates units of measure and conversion factors; also updates transaction references when unit names change. |
| `weekly-item-base-cost.py` | Calculates weekly ingredient costs per base unit and restaurant, using purchases and stock-count fallback data. |

## Sales, operational, and financial reports

| Script | Description |
|---|---|
| `menu-engineering.py` | Builds Excel menu-engineering reports from product-mix and menu-price-analysis CSVs, including profitability/popularity ratings. |
| `menu-engineering-online.py` | Calculates menu profitability from database product-mix and recipe-cost data; its database-write section is currently commented out. |
| `toast_product_mix.py` | Aggregates Toast order items and modifiers into restaurant-level product-mix records and writes them to `toast_product_mix`. |
| `toast_payments.py` | Exports Toast payment details to CSV and summarizes amounts and counts by restaurant and card-entry mode. |
| `toast-kitchen.py` | Calculates kitchen fulfillment timings, exports a CSV, and writes timing records; currently targets one hardcoded restaurant. |
| `toast-analytics.py` | Prototype Toast analytics request for one hardcoded restaurant; it does not currently save or process the response. |
| `receiving-by-purchased-item.py` | Converts a receiving export into an Excel workbook with vendor, restaurant, product, and detail sheets. |
| `stockcount_category_totals.py` | Exports stock-count quantities and values for “Food Other” prep and purchased items for a selected fiscal week. |
| `profit_loss_comparison.py` | Imports an R365 P&L CSV, adds fiscal-calendar fields, and refreshes that week’s records in `reporting.pnl`. |
| `profit_and_loss_store_report.py` | Generates restaurant Excel P&L reports comparing current- and prior-year results through a selected fiscal week. |

## Calendar, budgets, and utilities

| Script | Description |
|---|---|
| `budget-update.py` | Converts budget workbooks into period-level records and upserts them by restaurant, account, year, and period. |
| `calendar-update.py` | Contains fiscal-calendar rollover logic; currently imports a hardcoded 2026 calendar CSV, with generation disabled. |
| `holiday_table_update.py` | Imports holiday names, dates, keys, and offsets from `holiday_table.csv`. |
| `upload_csv_to_db.py` | Generic utility that appends a CSV to a specified database schema and table. |

## Archived Toast support modules

The writer modules below are now in `archive/src/toast_sync/`. Only the read-only
`locations.py` and package initializer remain in `src/toast_sync/` for reports.
`src/r365_sync/` similarly retains only the generic V2 write helper and package
initializer; its legacy ingestion modules are under `archive/src/r365_sync/`.

| Module | Description |
|---|---|
| `configuration.py` | Retrieves and normalizes restaurant-scoped Toast configuration, including menu items and dining options. |
| `restaurants.py` | Retrieves and upserts Toast restaurant details. |
| `orders.py` | Retrieves orders and separates checks, selections, payments, discounts, taxes, and related records into source tables. |
| `labor.py` | Imports employees, jobs, employee relationships, time entries, and shifts. |
| `locations.py` | Loads configured Toast restaurant identifiers from `core.restaurants`. |
| `dates.py` | Provides shared business-date arguments and validation. |
| `values.py` | Validates and converts UUIDs, timestamps, numbers, and nested source values. |
| `writing.py` | Provides shared transactional bulk-upsert logic. |
| `__init__.py` | Defines the active read-only reporting support package. |

## Compatibility note

Several older scripts still reference `db.engine`, which the current
`DatabaseConnection` does not provide; their presence does not mean they are
currently runnable without updates.
