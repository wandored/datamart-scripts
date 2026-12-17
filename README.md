# DataMart Scripts
Collection of utilities and scripts used to manage and update DataMart tables

## File downloads:
### Restaurant365 Files:
* MenuItems_R365.csv
* Menu Price Analysis.csv
* Product Mix.csv
* RecipeItems.csv
* ingredients.csv
* PosItems.csv
* MenuItems.csv
* Receiving by Purchased Item.csv (item specific)

### Toast Files:
* MenuItem_Export_toast.csv

### Company Files:
* budgets/*.csv (store budgets)
* fiscal_calendar_2024.csv

## Utility Files:
* config.py # configuration settings
* dbconnect.py # database connection utility
* recreate_views.py # recreates views in datamart
* specialty.txt # list of specialty items to exclude from menu engineering

## Running scripts
The V1 runner (`python -m src.run_all_updates`) and other legacy scripts using
`DatabaseConnection()` write to the original DataMart using
`.env/pgdb_config.json`. The runner checks for V1 public tables before starting
any update. A missing or invalid legacy configuration stops the run; it never
falls back to DataMart-V2. V2 writers pass database parameters explicitly from
`/etc/datamart-scripts/datamart_config.json`. API clients continue to use the
system configuration. Toast Labor uses `LABOR_CLIENT_ID` and
`LABOR_CLIENT_SECRET`; the older `TOAST_LBR_ID` and `TOAST_LBR_SECRET` names
are also supported in that file. Token caches retain their existing paths.

- scripts can be run from the command line using:
python -m src.<script_name>

### Manual DataMart-V2 updates

`src.run_v2_updates` is the centralized entry point for manual and CSV-based
DataMart-V2 updates. Its primary purpose is a reliable daily report of outstanding
Toast-matched R365 menu items requiring Category 2 assignment. See the
[daily utility guide](docs/daily-manual-updates.md) for selection options, dependencies,
source freshness, structured results and troubleshooting.

After downloading the weekly R365 exports to `downloads/RecipeItems.csv`,
`downloads/ingredients.csv`, `downloads/MenuItems.csv`, and `downloads/PosItems.csv`,
run all converted manual updates with:

```sh
.venv/bin/python -m src.run_v2_updates
```

Preview without database writes (mapping and costing read V2):

```sh
.venv/bin/python -m src.run_v2_updates --dry-run
```

The runner first calls `src.update_weekly_recipe_costs` to freeze the completed
fiscal week before definitions change, then `src.update_recipe_csvs`,
`src.update_menu_csvs`, then
`src.menu-mapping`, optional `src.budget-update` with `--budget-year YEAR`, and
`src.refresh_reporting`, followed by the read-only `src.audit_recipes` step.
Each step commits separately. Failed steps do not stop unrelated modules;
required dependents are skipped with a reason. Menu findings are always explicitly
reported as available or unavailable, and are presented first.
Weekly snapshot publication is Wednesday-only, immutable and idempotent; recipes
with missing prices retain NULL full costs and a separate known subtotal.
Deploy the [weekly costing migration and provenance bootstrap](docs/weekly-recipe-costs.md)
before adopting this runner. Existing installations encountering slow costing also
need the [conversion performance migration](docs/weekly-recipe-costs.md#performance-correction-for-existing-installations).
Costing prints stage timings and defaults to a 300-second SQL statement timeout. Snapshot dry-run calculates against V2 in a read-only
transaction; midweek previews are estimates. Historical backfills explicitly use
current recipes at historical prices and never replace a published week.
Reporting refresh and audit each run once after all imports succeed.
Recipe and menu CSV dry runs validate offline; menu mapping previews previously
imported tables in a read-only transaction.
Use `--validate-schema` for read-only recipe schema and reporting-view checks.
To validate only menu/POS
exports offline, run `.venv/bin/python -m src.update_menu_csvs --dry-run`.
Reporting dry runs display planned SQL without configuration or database access.
Audit dry runs display planned reads without database access or CSV output.
Run the import modules directly to override input files with `--recipe-items-csv
PATH`, `--ingredients-csv PATH`, `--menu-items-csv PATH`, or `--pos-items-csv PATH`.
Default downloads resolve relative to this repository. All exports must use the
full R365 export headers defined in `db_utils/r365_csv_importers.py`.

New scripts use `/etc/datamart-scripts/datamart_config.json`; the
`PSYCOPG2_DATABASE` value in that file supplies the actual PostgreSQL database name
for DataMart-V2. The JSON uses the existing `HOST_SERVER`,
`PSYCOPG2_DATABASE`, `PSYCOPG2_USER`, and `PSYCOPG2_PASS` setting names. The new
runner never uses `.env/pgdb_config.json` and returns nonzero for execution failures
after finishing independent work.

The recipe importer validates complete, nonempty exports before connecting and
upserts recipe UUIDs while refreshing the complete ingredient snapshot in one
transaction. It preserves repeated ingredient lines, retains unambiguously
matched line IDs, populates parent/item UUIDs and removes absent ingredient lines
only after staging validates. Reductions/removals over 20% require explicit
`--allow-large-reduction` after review. Ambiguous edited line matches fail safely;
unresolved name identities remain NULL and are reported. Production uses a
BY DEFAULT identity for `ingredient_line_id` (even though `column_default` is NULL).
No table or view migration is run automatically.

See [recipe CSV refresh](docs/recipe-csv-refresh.md) for verified schema evidence,
identifier and exact-name matching rules, completeness requirements, limitations,
commands and diagnostics. [Post-import verification SQL](db_utils/schema/r365_recipe_post_import_verify.sql)
is read-only. Historical weekly cost snapshots and reporting calculations are unchanged.

The menu/POS importer validates both exports first, preserves source fields and
upserts both `r365.menu_items` and `r365.pos_items` by UUID `id` in one transaction.
For menu items, each nonempty **complete active-item export** sets present UUIDs
to `is_active = true` and missing UUIDs to `false`; reappearing UUIDs reactivate.
Historical rows and mappings remain stored. Empty menu/POS exports fail before
connecting; absent POS rows remain stored unchanged. The mapping step then
reads V2 Toast, restaurant, menu and POS tables and inserts only new unique matches
into `core.menu_item_mapping`.
Existing mappings are preserved. Its stdout missing-category-2 list includes only
active menu items. See [mapping rules](docs/menu-item-mapping.md).

Recursive recipe components are materialized in `r365.mv_recipe_components`
for reporting performance. Aggregated recipe quantities are materialized in
`r365.mv_recipe_item_quantities` and depend on those components. After successful
manual imports, reporting refreshes and analyzes the components first, then the
item quantities, before the recipe audit runs. Each view logs start, completion,
elapsed time, and row count. No concurrent refresh is used because
the required unique index has not been established. Both views must already exist
and the V2 database role must have refresh, analyze, and read permissions.

To refresh reporting independently or inspect the planned operations:

```sh
.venv/bin/python -m src.refresh_reporting
.venv/bin/python -m src.refresh_reporting --dry-run
```

See [reporting refresh](docs/reporting-refresh.md) for transaction and failure behavior.

The final [recipe audit](docs/recipe-audit.md) reads the reporting calculation
exception view and materialized item conversion flags, avoiding dynamic quantity
calculations. It checks missing IDs, invalid yields,
unresolved definitions, missing components, and active menu recipe assignments.
It prints distinct affected recipe/component counts and grouped R365 configuration
issues, with the complete report in `output/v2_recipe_exceptions.csv`. Configuration
issues are advisory and do not fail the manual run; database execution errors do.
No recipes or conversion factors are automatically corrected.

Before importing or mapping on an existing V2 installation, apply
[`r365_menu_items_active_migration.sql`](db_utils/schema/r365_menu_items_active_migration.sql)
to add `r365.menu_items.is_active`. Existing rows start active; the next nonempty
menu import reconciles their status. Use a full export without location/category
filters: omission is treated as inactivity, not proof of archival in R365.

Tables and their conflict constraints must already exist. Reference definitions are
[r365_recipes.sql](db_utils/schema/r365_recipes.sql),
[r365_pos_menu_items.sql](db_utils/schema/r365_pos_menu_items.sql), and
[core_menu_item_mapping.sql](db_utils/schema/core_menu_item_mapping.sql).
The commands do not create or alter permanent tables. V2 must already contain
`toast.menu_items` and `core.restaurants` with the restaurant links and concepts.
Legacy commands, including `src.run_all_updates`, remain active.

See the [script migration tracker](docs/script-migration-tracker.md) for review,
copying, and archive status. Scripts move to [archive/](archive/README.md) only
when explicitly requested. These CSV imports and their weekly invocation are manual.

### Bonus card redemption report

Keep `LoyaltyRewardAccrualDetailReport*.csv` and
`LoyaltyRewardRedemptionDetailReport*.csv` in `downloads/bonus_cards`.
Subfolders are also scanned; separate accrual/redemption folders are optional.
Run again after adding downloads to rebuild the workbook:

```sh
.venv/bin/python -m src.bonus_card_redemption
```

The output is `output/bonus_card_redemption.xlsx`. Override the locations with
`--input-dir PATH` and `--output PATH.xlsx`. Sheets include store and total
comparisons by accrual year, all years combined, campaign detail, event date
coverage, source file counts, and calculation notes. Redemptions match accrual
history by card number and reward campaign and qualify only when accrued in the
preceding calendar year, before redemption. Add all relevant periods for a
complete comparison.

Units count unique cards with positive net accrued/redeemed value. Total units
count distinct cards across stores, so they may differ from the sum of store
units. Values include signed accrual adjustments and redemption reversals;
redemption expirations and adjustments appear separately. Store attribution
uses each event's location, which can differ between issuance and redemption.
Percentages divide redeemed units/value by accrued units/value and are blank
when accruals are zero. All reward campaigns are included. Redemptions without a
qualifying accrual appear in `Unknown Accrual Date Units/Value`, excluded from
eligible redeemed units/value and percentages. The `Accrual Exceptions` sheet
separates missing history, accruals after redemption, ambiguous history, and
known outside-year use (for example, 2024 accruals redeemed in 2026).

`eGift` is the online purchase channel. Redemption-source rows attributed to
`eGift`, including expirations, are excluded from report metrics. The
`eGift Redemptions` and `eGift All Years` sheets show units and net value by
physical redemption store for cards traced to eGift accruals. These sheets
include outside-year use; the exceptions sheet identifies those cases. Cards
without supplied accrual history cannot be identified as online purchases.

Overlapping exports retain the largest occurrence count of each identical row
in any one file, preserving repeated rows within a single export. Exports lack
a transaction ID; replace superseded files if a later export corrects existing
rows. The report never changes input files or connects to a database.

For a standalone Toast employee inventory, duplicate-email/status review, and
R365 archived POS ID correction list,
see [Toast employee duplicate review](docs/toast-employee-duplicates.md).

### Archived legacy schema ingestion

The legacy DataMart `toast` and `r365` test writers were archived on 2026-12-08
and superseded by datamart-ingestion. Their commands no longer exist under
`src`; the ingestion sections below are historical reference. See the
[archive](archive/README.md) for retained code and the
[migration tracker](docs/script-migration-tracker.md) for exact paths.
Public-schema writers and `src.run_all_updates` remain active, as do V2 manual
updates. Archival did not change database tables or data.

### R365 sync modes (archived)

```sh
.venv/bin/python -m src.r365-api-update --daily
.venv/bin/python -m src.r365-api-update --week
.venv/bin/python -m src.r365-api-update --bulk -y 2026
.venv/bin/python -m src.r365-api-update --bulk -y 2026 -p 10
.venv/bin/python -m src.r365-api-update --bulk -y 2026 -p 10 -w 2
.venv/bin/python -m src.r365-api-update --bulk --business-date 2026-10-06
.venv/bin/python -m src.r365-api-update --bulk -y 2026 -p 10 --tables sales_details vendor_invoices
```

- `--daily` updates all enabled endpoints for yesterday. `--daily YYYY-MM-DD`
  selects a specific modification day. Modification timestamp filters cover midnight
  through 23:59:59.999999 with the runtime's local timezone offset. Jobs and
  employees instead require inclusive `YYYY-MM-DD` filters, with both boundaries
  set to the selected date (see the [labor API](https://docs.restaurant365.com/apidocs/public-v1-labor-jobs)).
- `--week` (alias `--weekly`) looks up yesterday's fiscal year, period, and week
  in `core.calendar`, then processes each date in that week through yesterday.
  With the Wednesday–Tuesday fiscal calendar, a Wednesday run processes the
  previous Wednesday through Tuesday; a Saturday run processes Wednesday–Friday.
  Missing calendar dates fail before API requests.
- `--bulk` uses business/document dates, without modification filters. Select a
  fiscal year with `-y/--year`, optionally periods with `-p/--period`, and a week
  within one period with `-w/--fiscal-week`. All fiscal dates come from
  `core.calendar`, including dates falling in a different calendar year.
  Alternatively, use `--business-date YYYY-MM-DD` for a single business date.
  Each selected date is requested separately; unselected periods/gaps are not filled.

Use `--tables` (alias `--sync`) to select endpoints. Daily/week default to
`locations`, `units_of_measure`, `item_categories`, `gl_accounts`, `purchase_items`,
`vendors`, `vendor_items`, `jobs`, `employees`, `users`, `inventory_counts`,
`transactions`, `vendor_invoices`, `daily_sales`, `labor_punches`,
`payroll_summaries`, and `sales_analytics`. Daily sales, payroll summaries, and
sales analytics use business dates; the others use modification filters. Employees and transactions need a full location-ID lookup
for request scoping; unchanged locations must still be included.

**Sales API limitation:** [daily sales](https://docs.restaurant365.com/apidocs/public-v1-sales-daily-sales)
requires `businessDate` and `location`, and does not expose modification filters.
Daily/week refresh sales for the selected business dates. Changes to older sales
business dates require a bulk rerun; daily/week cannot guarantee finding them.

Bulk defaults to `daily_sales`, `transactions`, `vendor_invoices`, `labor_punches`,
`payroll_summaries`, and `sales_analytics`.
`sales_details` and `sales_tickets` are aliases for the complete sales import,
which also maintains `sales_payments`, `sales_ticket_taxes`, and `sales_account`
from the same response. Vendor invoices include `vendor_invoice_details`.
`inventory_counts` also has a business date and may be selected explicitly for
bulk; it is excluded from the default. Reference tables are rejected in bulk.
`--tables all` selects the defaults for the chosen mode. Existing reference data
is retained; bulk does not populate missing reference tables on a fresh database.

### Legacy R365 POS and menu CSV imports (archived)

Apply `db_utils/schema/r365_pos_menu_items.sql` once to create `r365.pos_items`
and `r365.menu_items` before the first import. Download fresh exports to
`downloads/PosItems.csv` and `downloads/MenuItems.csv`; these paths resolve from
the repository directory regardless of the current working directory.

`--week` / `--weekly` includes all four CSV tables by default (also with `--tables all`).
They are imported once per invocation, independently of the API date filters.
Daily defaults remain API-only. To import only the CSV tables, or just one:

```sh
.venv/bin/python -m src.r365-api-update --week --tables pos_items menu_items
.venv/bin/python -m src.r365-api-update --week --tables pos_items
```

CSV-only selections require no API calls or fiscal-calendar lookup. Explicit
CSV selections also work with `--daily` and always import the entire file;
bulk rejects CSV tables. An explicit `--tables` list imports only selected tables.
Files are not downloaded automatically and old exports will reapply old values.

Both tables upsert by the exported `Id` UUID. POS `PosItemId` is a separate,
unique `bigint`, matching the type in `r365.sales_details`:

```sql
SELECT sales.*, pos.pos_item_name, pos.menu_item
FROM r365.sales_details AS sales
LEFT JOIN r365.pos_items AS pos ON pos.pos_item_id = sales.pos_item_id;
```

All exported columns are retained with explicit snake-case names. POS `Menu Item`
is stored as the name supplied by the export, not inferred as a menu UUID.
Menu `Recipe Id` is a nullable UUID. Identifiers such as PLU, SKU, and barcode
remain text to preserve leading zeroes. Yes/No flags become booleans; blank fields
become SQL NULL. Export timestamps use `timestamp without time zone`, preserving
the exported local time without assuming a timezone.

Selected files are validated before writes or API requests. Missing files,
changed headers, malformed values, or duplicate IDs fail the import; duplicate
numeric POS IDs also fail to prevent ambiguous sales joins. Both selected tables
commit together. Header-only files leave existing data unchanged, and rows absent
from a later export are retained. Existing public reporting tables are unaffected.
CSV retrieval/normalization lives in `db_utils/r365_csv_importers.py`, separate
from `sync_csv_tables`, so future API loaders can supply the same normalized frames.

### R365 recipe and ingredient CSV imports (archived workflow)

The following describes the archived ingestion implementation. For current V2
updates use `src.run_v2_updates` and the
[UUID snapshot workflow](docs/recipe-snapshot-sync.md); do not use the legacy
text-key import against the migrated V2 ingredient schema.

Use the manual V2 commands above and the
[recipe CSV refresh guide](docs/recipe-csv-refresh.md). Archived API CSV writers
retain their legacy composite-key behavior and must not be used against V2.
The production ingredient primary key is `ingredient_line_id`; full snapshot
refresh replaces the previous name/unit upsert behavior.

### Existing CSV table datetime migration

This is a historical migration for installations still using text timestamps.
Current production V2 already has timestamp columns; do not reapply this migration
for the ingredient refresh. For older installations, stop CSV imports and review
[`db_utils/schema/r365_csv_datetime_migration.sql`](db_utils/schema/r365_csv_datetime_migration.sql)
before importing again:

```sh
psql --dbname YOUR_DATABASE -v ON_ERROR_STOP=1 -f db_utils/schema/r365_csv_datetime_migration.sql
```

This converts `created_on` and `modified_on` in `r365.recipe_items`,
`r365.ingredients`, `r365.menu_items`, and `r365.pos_items` from text to
`timestamp without time zone` in one transaction. Stored US month/day/year times
are preserved; blank dates become NULL. Invalid dates or dependent views block
the migration and roll back all four table changes. No rows are deleted, and
keys and constraints are preserved. Reapplying the table creation files alone
does not change existing column types.

The CSV loaders accept US dates with hours/minutes and optional seconds plus
AM/PM. Invalid dates fail validation before writes. Blank dates remain NULL.
For example, `ORDER BY modified_on DESC NULLS LAST` sorts chronologically.

### R365 API date filters

For concept-aware links between Toast and R365 menu IDs, see
[menu-item mapping](docs/menu-item-mapping.md). Preview with
`.venv/bin/python -m src.menu-mapping --dry-run`; omit `--dry-run` after applying its schema
to insert unique matches while preserving existing mappings.

Bulk uses the documented business-date filters for
[transactions](https://docs.restaurant365.com/apidocs/public-v1-accounting-transactions)
and [inventory counts](https://docs.restaurant365.com/apidocs/public-v1-inventory-inventory-counts),
and invoice-date filters for
[vendor invoices](https://docs.restaurant365.com/apidocs/public-v1-inventory-invoices).
The existing upsert and complete-sales-snapshot behavior is preserved.

Legacy `daily`, `weekly`, and `bulk` commands remain accepted. A standalone
`--year ... --period ...` selection implies bulk. Numeric `--week N` remains
accepted for older fiscal commands; prefer `-w N` or `--fiscal-week N`.

### Toast sync modes (archived)

Toast accepts `--daily`, `--weekly`, or `--period`, updating all enabled endpoints
by default. `--daily` selects yesterday (or an explicit `YYYY-MM-DD`); `--weekly`
selects the last completed fiscal week. `--period` requires `--year`; `--week N`
selects a week within one period from `core.calendar`.

```sh
.venv/bin/python -m src.toast-api-update --daily
.venv/bin/python -m src.toast-api-update --daily 2026-10-08 --sync orders labor
.venv/bin/python -m src.toast-api-update --weekly --sync orders labor
.venv/bin/python -m src.toast-api-update --year 2026 --period 7 8 9 --sync orders
.venv/bin/python -m src.toast-api-update --daily --sync labor --labor-resources time-entries
```

Toast selections include `restaurants`, `orders`, and `labor`; use `--sync` or
`--tables` to select them, or `all` for every endpoint. Labor defaults to all four
endpoints; narrow it with `--labor-resources employees jobs time-entries shifts`.
Restaurants, employees, and jobs refresh once per invocation; orders, time
entries, and shifts use the selected business dates. Toast retains its explicit
business-date commands and restaurants-only no-argument default. Its `--dry-run`
fetches and validates without database writes. See [Toast setup](docs/toast-api-update.md).

`toast.selections` contains daily aggregates of menu items and child selections.
Existing databases require the review-only selections rebuild before running the
updated importer. See [daily selections](docs/toast-selections-daily.md) for the
grain, measures, replacement behavior, and migration/reconciliation steps.

### R365 requests and retries

R365 GET requests retry timeouts and connection failures twice, after 2 and 4
seconds. This includes connections closed before an HTTP response. Vendor invoices
request 50 headers (plus nested details) per page, with a 15-second connection
timeout and a 180-second read timeout on every page and retry. Other endpoints
keep their 60-second timeout. These are inactivity limits, not total runtime limits.
Smaller pages and a longer read timeout can help slow responses but cannot
guarantee availability of the R365 service. Continuation retries request the same page;
exhausted retries raise the error. Vendor invoices and their details are written
only after all pages are fetched. Earlier successful table updates remain
committed. To retry just vendor invoices for September 30–October 6, 2026:

```sh
.venv/bin/python -m src.r365-api-update bulk \
  --year 2026 --period 10 --week 4 --tables vendor_invoices
```

Accounting `invoices` and `invoice_details` updates are commented out in the
dispatcher and excluded from all endpoint selections. Their import functions remain available
for future reactivation; use `vendor_invoices` and `vendor_invoice_details` for
new views. Existing database tables and data are unchanged.

### R365 labor punches, payroll summaries, and sales analytics

Apply [the new labor table setup](db_utils/schema/r365_labor.sql) before using the
new defaults. It creates `labor_punches`, `payroll_summaries`, `sales_analytics`,
and `sales_analytics_jobs`; the importer does not create tables automatically.
See [R365 labor setup, filters, and limitations](docs/r365-labor.md).

### R365 employees, jobs, and users

These syncs upsert existing tables; they do not create or alter schemas or delete
records absent from the response. Employees use `id` as their primary key and
UUID arrays for `other_locations_id` and `other_jobs_id`. POS mappings are written
to `r365.employee_map` using `pos_employee_id` as the conflict key, in the same
transaction as employees. Employee records with missing, blank, or non-UUID POS IDs belong to the archived
POS system and are excluded from both employee and mapping imports, with counts
reported. Existing database rows are not deleted. R365 defines `posEmployeeId` as a string, but the
existing `employee_map.pos_employee_id` column accepts UUIDs only. Duplicate
employee rows with identical mapped values are combined; conflicting values
raise an error before writing.

Users use UUID arrays for `locations_id`, `user_rolls_id`, and `report_rolls_id`.
The API's `canGrantAccessBeyondPersonalLevel` maps to `can_grant_access`.
`all_reports_access` is omitted because the endpoint does not supply it: existing
values are preserved, and new rows use the table's `false` default. Jobs do not
write responsibilities.

### R365 daily sales

For a **new installation**, apply
[`db_utils/schema/r365_daily_sales.sql`](db_utils/schema/r365_daily_sales.sql).
For an **existing ticket-level sales_details table**, apply
[`db_utils/schema/r365_sales_details_daily_migration.sql`](db_utils/schema/r365_sales_details_daily_migration.sql)
instead. Both require PostgreSQL 15+ for null-safe group uniqueness.

Stop scheduled imports while migrating. The migration aggregates all stored
current detail rows belonging to current tickets, preserving every business date
(including dates older than two years), then recreates `r365.sales_details` and
creates `r365.sales_account` in one transaction. It removes the original ticket
line IDs and inactive source rows. It does not call the API or backfill missing
dates. There is no `CASCADE`: dependent views or foreign keys block the migration
and roll back the transaction. Update those consumers before retrying. Reapply
any custom grants on the recreated details table.

```sh
psql --dbname YOUR_DATABASE -v ON_ERROR_STOP=1 -f db_utils/schema/r365_sales_details_daily_migration.sql
```

The six tables are `r365.daily_sales`, `r365.sales_tickets`,
`r365.sales_details`, `r365.sales_account`, `r365.sales_payments`, and
`r365.sales_ticket_taxes`. Ticket, payment, and tax imports remain enabled.

`r365.sales_details` contains one row for each combination of:

- `business_date`, `location_id`
- `pos_item_id`, `pos_item_name`
- `void`, `sales_account_id`
- `menu_item_category_1`, `menu_item_category_2`, `menu_item_category_3`

`sale_amount` and `quantity` are sums of the deduplicated source lines across all
pages/tickets for that day/location. Null grouping values are retained; null
measures are ignored in sums, with an all-null sum remaining null. Voided lines
remain separate and are not subtracted or excluded automatically. The generated
bigint `id` is a local surrogate key, not an R365 detail ID. A
`UNIQUE NULLS NOT DISTINCT` constraint covers all grouping columns, so reruns
also update groups with missing categories or references. Upserts replace totals;
they never add the downloaded totals to the stored totals. Disappearing groups
become inactive only after a complete successful day/location download.

`r365.sales_account` stores the source UUID `id`, `name`, `number`, `gl_type`, and
`last_synced_at`. Join it using `sales_details.sales_account_id = sales_account.id`.
Names/numbers are not keys: separate account IDs remain separate even if their
labels match across locations. Location is carried on the sales totals. Account
attributes reflect the most recently imported values, not historical versions.

The summary, ticket, account, and payment tables use R365 UUID IDs; taxes use
`(sales_ticket_id, tax_index)`, with a zero-based array position. Locations and
servers are stored only as IDs; server names, payroll IDs, location names/numbers,
and free-text ticket comments are excluded from this import. No raw payload is
stored. Existing employee/location imports are unchanged.

Daily summaries are matched by `(location_id, business_date)`. A different
incoming summary UUID means R365 replaced the summary. After validating the
complete API snapshot, the importer deletes the old summary's payments, taxes,
daily item totals, tickets (including inactive rows), and header, then imports
the replacement using its new UUID. Shared `sales_account` records are retained.
The entire replacement is one transaction: failures restore the previous snapshot.
A transaction-scoped location/day lock serializes competing imports. Same-ID
refreshes continue to upsert and mark missing children inactive.

Daily and bulk sales select locations from `core.restaurants` where
`active IS TRUE` and `r365_guid IS NOT NULL`, using `r365_guid` as the API location
ID and the restaurant's `timezone` for timestamp conversion. The R365 locations
API does not determine which restaurants receive daily-sales requests.
No automatic retention cutoff deletes old data. Use the fiscal bulk commands
above to backfill historical periods.

The backfill still requests full tickets from R365 but stores their item totals
at the daily grain. It processes only currently active restaurants; historical
closed restaurants are not selected. Missing API days are reported as skipped,
so a requested fiscal range does not guarantee R365 supplies every day.

Each location/day is fully fetched and validated before one transaction upserts
the summary and children. A repeated summary across pages is stored once.
Incomplete or conflicting pages fail before writes; a failed write rolls back
the entire location/day. Earlier successful location/days remain committed.
An initial 404 skips that location/day without changing stored rows: R365 does
not distinguish missing locations from missing summaries in that response.
A continuation 404 fails the sync rather than treating a partial download as empty.
Explicitly empty/null arrays in a valid complete summary mean no child rows;
missing arrays or pagination metadata are rejected as incomplete.

Ticket children and daily item groups absent from a successful complete snapshot become `is_current = false`;
returned children become current again. Rows are deleted only when replacing a superseded summary as described above. `last_synced_at`
records when a row was last received; inactive rows retain their previous value.
This is current-state synchronization, not a full change-history archive. Tax
slots can be overwritten if the source reorders its array.

Reporting views must filter child tables with `is_current = true`. Aggregate
items, payments, and taxes separately before joining them to avoid multiplying
amounts. Location/server/account IDs can join your existing reference tables;
the setup adds foreign keys only between these sales tables. Daily item totals
join summaries on `(location_id, business_date)` and have no ticket foreign key;
retrieve individual item lines from R365 when needed.

Money, quantities, and rates use PostgreSQL `numeric`. Timestamp offsets are
preserved as instants in `timestamptz`; offset-free timestamps require the
restaurant's `timezone` to be an IANA timezone (for example,
`America/New_York`) or a supported US Windows timezone name. Eastern, Central,
Mountain, US Mountain (Arizona), Pacific, Alaskan, Hawaiian Standard Time, and
UTC are mapped using Unicode CLDR; daylight-saving rules come from the resulting
IANA zone. Unknown zones and ambiguous/nonexistent DST times fail
before writes instead of guessing an instant.

Safe mock-based checks:

```sh
.venv/bin/python -m unittest discover -s tests -p 'test_r365*sync.py'
```

The optional PostgreSQL test requires a fresh isolated instance under
`/tmp/r365-sales-pg-*`, Unix socket port 55439, user `sales_test`, database
`postgres`. Set `R365_TEST_PG_SOCKET` to that socket directory and run
`test_r365_daily_sales_postgres_sync.py`. It creates and retains its test tables;
never point it at an existing database.

## Script Descriptions

| Script                             | Description                                                                                                           |
| ---------------------------------- | --------------------------------------------------------------------------------------------------------------------- |
| **budget-update.py**               | Reads budget data from CSV files, processes it, and writes it to PostgreSQL. Normalizes values and handles conflicts. |
| **calendar-update.py**             | Generates a new fiscal calendar for the next year, saving to both CSV and the database.                               |
| **item-conversion-update.py**      | Normalizes and uploads `PurchaseItems.csv` data to the `item_conversion` table.                                       |
| **menu-engineering-online.py**     | Imports sales mix data and exports menu engineering results for online view.                                          |
| **menu-engineering.py**            | Performs menu engineering analysis on R365/Toast data and outputs an Excel report.                                    |
| **menu-mapping.py**                | Maps Toast/R365 IDs in V2 and prints items missing category 2; run **run_v2_updates.py** to import CSVs first.          |
| **odata-table-update.py**          | Updates static/small tables that rarely change.                                                                       |
| **receiving-by-purchased-item.py** | Tracks purchases and vendor totals for selected items.                                                                |
| **recipe-ingredient-update.py**    | Processes recipe ingredient data and updates PostgreSQL with cost and recipe relationships.                           |
| **uofm-update.py**                 | Uploads units of measure from R365 data.                                                                              |


## Maintenance
- Archived legacy schema writers are in [archive/](archive/README.md).
- Views are version-controlled in /db_utils/views/ and can be edited safely
- Add new SQL views by placing a .sql file in /db_utils/views/ — they’ll be recreated automatically

## Developer Notes
### Adding a New SQL View
1. Create a new .sql file in db_utils/views/, named after the view you want to create.
-   Example: stockcount_sales_summary_view.sql
2. Write a standard CREATE OR REPLACE VIEW statement inside the file:
```sql
CREATE OR REPLACE VIEW stockcount_sales_summary_view AS
SELECT category, SUM(total_sales) AS total_sales
FROM stockcount_sales
GROUP BY category;
```
3. Run any update script (or call recreate_all_views() directly) to apply it:
```python
python -m src.recipe-ingredient-update
```
### Adding a New Update Script

Always ask the user which database a new script should write to before creating
it. DataMart-V2 is the intended default; confirm the target first. For V2 use
`/etc/datamart-scripts/datamart_config.json` explicitly:

```python
from db_utils.dbconnect import DatabaseConnection
from db_utils.v2_config import load_database_parameters

parameters = load_database_parameters()
with DatabaseConnection(connection_parameters=parameters) as db:
    # Use qualified tables and explicit transaction-safe updates.
    pass
```

Register converted manual updates in `src.run_v2_updates`; CSV downloads and
weekly execution remain manual. Legacy public-schema writers stay active until
the user authorizes retirement of the legacy database.

The legacy R365 dispatcher and table sync modules are archived under
`archive/src/r365_sync/`; datamart-ingestion owns ongoing source ingestion.
