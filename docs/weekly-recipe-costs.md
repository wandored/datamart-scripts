# Weekly ingredient and recipe costs in DataMart-V2

This manual workflow freezes Wednesday–Tuesday fiscal weeks for CADashboard V2
Menu Engineering. It never reads V1 or Toast transactions. Production schema
metadata and view definitions were inspected read-only on 2026-12-14. No migration,
publication, backfill, or reporting refresh was executed against production during
development. Existing weekly V1 costing and update commands remain unchanged.

## Deployment and first validation

1. Review the task diff and migration with the V2 database owner. Deploy the prior
   recipe UUID/name reconciliation work first. Existing V2 installations need
   `r365_ingredient_identifiers_migration.sql`,
   `r365_recipe_ingredients_uuid_view_migration.sql`, and
   `r365_menu_items_active_migration.sql` as documented in
   [recipe snapshot synchronization](recipe-snapshot-sync.md). All referenced
   reporting views, materialized views, `r365.locations`, and the mapping table
   must exist. This change does not recreate existing reporting objects.
2. Verify that `/etc/datamart-scripts/datamart_config.json` identifies **DataMart-V2**.
   Runtime uses only `load_database_parameters()` passed explicitly to
   `DatabaseConnection`. Never use a V1 connection for any command here.
   Set up a local PostgreSQL service named `datamart_v2` for operator SQL commands
   below, targeting that same confirmed database. Keep connection settings outside
   this repository. An already configured DataMart-V2 pgAdmin connection is an
   equivalent way to execute the exact SQL files.
3. Inspect the deployed contract and check for existing weekly objects:

   ```sh
   psql 'service=datamart_v2' -X -v ON_ERROR_STOP=1 -f docs/sql/weekly-cost-schema-discovery.sql
   ```

   If objects differ, stop and review compatibility. The migration deliberately
   fails if its new tables already exist rather than silently accepting a different
   definition. Discovery SQL is provided for installations without developer access.
4. During a maintenance window, with recipe imports and reporting refreshes idle,
   the database owner applies **only to V2**, once:

   ```sh
   psql 'service=datamart_v2' -X -v ON_ERROR_STOP=1 -f db_utils/schema/reporting_weekly_costs_migration.sql
   ```

   The migration is transactional. It creates new tables, indexes, functions, and
   source/protection triggers; it neither replaces nor clears source data. Do not
   run it from ingestion, the weekly runner, or automatic view recreation.
5. Install role grants described below, then establish tracked reporting provenance:

   ```sh
   .venv/bin/python -m src.refresh_reporting
   .venv/bin/python -m src.update_weekly_recipe_costs --dry-run
   ```

   A frozen publication requires this refresh **and the last source mutation** to
   occur on or before Tuesday, plus an unchanged fingerprint/revision at costing.
   Plan deployment/bootstrap before the week closes. Refreshing on Wednesday does
   not retroactively prove Tuesday composition. Migration initializes provenance
   at deployment time; it cannot establish previous recipe history.
6. If the latest completed week predates bootstrap, review its dry-run and publish
   an explicitly labeled estimate before resuming the weekly runner. Substitute
   YEAR/PERIOD/WEEK from discovery's last query:

   ```sh
   .venv/bin/python -m src.update_weekly_recipe_costs --backfill --year YEAR --period PERIOD --week WEEK --dry-run
   .venv/bin/python -m src.update_weekly_recipe_costs --backfill --year YEAR --period PERIOD --week WEEK
   ```

   This is an operator decision; development does not run these commands against
   production. An estimate is permanent and will not later be upgraded to frozen.
7. On Wednesday, before importing new definitions:

   ```sh
   .venv/bin/python -m src.run_v2_updates --dry-run
   .venv/bin/python -m src.run_v2_updates
   psql 'service=datamart_v2' -X -v ON_ERROR_STOP=1 -f docs/sql/weekly-cost-acceptance.sql
   ```

   Compare audit counts, source distribution, missing-price exceptions, and selected
   recipes against R365. An incomplete recipe is a published exception with NULL
   full cost, not an execution failure. Dry-run computes real aggregates in a
   repeatable-read, read-only transaction, including a restaurant-filtered preview.
   A midweek or otherwise unverifiable preview is explicitly labeled an estimate;
   it never permits frozen publication. Stale materialized views still fail preview.
   Acceptance SQL can be large; scope reports to a chosen `run_id` as history grows.

## Performance correction for existing installations

The initial implementation could spend tens of minutes evaluating the live
Purchasing and inventory conversion views before producing a weekly summary.
Bounded read-only probes on 2026-12-14 confirmed that both price stages exceeded
eight seconds. The deployed `r365.convert_uom` joined both item-equivalence views
even for identical-unit and same-measure conversions. The new migration moves
those lookups inside the cross-measure branch of CASE, preserving unit validation,
formula order, missing-value behavior, signature, stability and parallel safety.
No conversion or recursive expansion logic is added to Python.

On a bounded sample of 100 invoice inputs, the existing function took 30.608 ms;
the equivalent candidate SELECT took 1.396 ms, with zero result differences.
This is a small-query diagnostic, **not** a full-week performance guarantee. The
production function has not been replaced during development. Isolated PostgreSQL
tests compare 1,500 original/optimized conversion cases and explicitly make the
equivalence view raise an error to prove that same-unit/same-measure conversions
no longer access it. The complete costing tests also run with the optimized function.

If the weekly tables are already deployed, **do not rerun** their creation migration.
The database function owner should review and apply only this additional V2 migration:

```sh
psql 'service=datamart_v2' -X -v ON_ERROR_STOP=1 -f db_utils/schema/r365_convert_uom_fast_paths_migration.sql
.venv/bin/python -m src.refresh_reporting
.venv/bin/python -m src.update_weekly_recipe_costs --backfill --year 2026 --period 12 --week 1 --restaurant-id 1 --dry-run
.venv/bin/python -m src.update_weekly_recipe_costs --backfill --year 2026 --period 12 --week 1 --dry-run
```

The function definition is part of the source fingerprint, so a tracked refresh is
required after deployment. That refresh does not establish a frozen pre-cutoff
history; the sample commands explicitly request estimates. For a fresh installation,
apply this conversion migration after the weekly schema migration and before the
initial tracked refresh. CREATE OR REPLACE preserves existing function grants.
It changes the V2 conversion implementation used by other V2 reports; it does not
change the V1 database or a V1 function.

The costing module now flushes a week/cutoff message and source/calculation stage
timings immediately. Every SQL statement has a default **300-second timeout**;
for a reviewed larger workload, override it explicitly:

```sh
.venv/bin/python -m src.update_weekly_recipe_costs --backfill --year 2026 --period 12 --week 1 --dry-run --statement-timeout-seconds 600
```

A timeout reports its stage and leaves no partial week published. A publication
calculation timeout saves a FAILED audit row with SQLSTATE 57014 after rolling back
its detail inserts. Ctrl+C rolls back the current week and exits 130 with a concise
message; earlier committed weeks remain published. Interrupted dry-runs cannot
persist results. Source timings should be inspected before increasing the limit.

## Commands and selection

```sh
.venv/bin/python -m src.update_weekly_recipe_costs --dry-run
.venv/bin/python -m src.update_weekly_recipe_costs
.venv/bin/python -m src.update_weekly_recipe_costs --year 2026 --period 13 --week 1 --dry-run
.venv/bin/python -m src.update_weekly_recipe_costs --restaurant-id 1 --dry-run
.venv/bin/python -m src.update_weekly_recipe_costs --backfill --year 2026 --period 12 --dry-run
.venv/bin/python -m src.update_weekly_recipe_costs --backfill --year 2025 --dry-run
.venv/bin/python -m src.update_weekly_recipe_costs --backfill --year 2025 --period 1 2 13 --dry-run
```

The default chooses the most recently completed range from `core.calendar` using
America/New_York. It validates seven distinct days, consistent stored boundaries
and week index, and Wednesday/Tuesday endpoints. Period lengths and fiscal year
transitions come from calendar rows, including a fifth week. No week is generated
by date arithmetic. Explicit older weeks require `--backfill`. A whole fiscal
year or selected periods are supported; if the requested range includes any
unfinished/future week, the entire request fails before processing any week.
Restaurant filters are dry-run only. Publication always includes every active
restaurant whose `r365_guid` resolves to `r365.locations.id`, and every recipe
master regardless of menu assignment or sales history. Active restaurants without
a valid location are excluded. Closed restaurants are not reconstructed for backfills.

The runner retains frozen publication before source mutations, then recipe CSV,
menu CSV, mapping, optional budgets, reporting refresh and audit. The structured
daily entry point skips already-published weeks and reports ineligible non-Wednesday
publication as SKIPPED. It never implicitly corrects or backfills. Cost failure
no longer blocks independent imports or menu reporting; it remains visible in the
summary and returns a failed execution status. This deliberately preserves the
frozen composition policy rather than silently moving publication after imports.
See [daily orchestration](daily-manual-updates.md). No scheduling is added.

## Prices and completeness

The local source-precedence calculation is `selected_prices` in
`db_utils/weekly_costs/calculate.sql`; change that policy and increment
`CALCULATION_VERSION` for future weeks. The shared `company_prices.sql` stage runs
after local selection and is also used by audited corrections. Existing snapshots remain immutable.

Invoice prices use the latest eligible date no later than Tuesday and combine
**all vendors on that date** with sum(observation amount) / sum(observation quantity).
They use the existing Purchasing view's observation fields, not net quantities,
credits or its vendor-level averages. Purchasing owns exclusion of credit memos,
account-based invoices, transfers, and invalid conversions. No new purchasing
eligibility rules are introduced. A nonpositive daily quantity/amount is ineligible.

Inventory uses the latest completed, approved, completely valued and counted date
with valid inventory/reporting conversion flags and a finite positive
`unit_cost_reporting`. Zero count quantity is eligible. Different positive costs
from eligible counts on the same date produce `inventory_conflict=true` and NULL
inventory cost for that date, without silently choosing an older count. Equal costs
can be consolidated. A valid invoice can still price the ingredient; the conflict
remains visible in its status. An invalid/unapproved count does not displace an
older valid count.

Newer invoice dates win. Inventory wins ties or newer dates. Either source alone
is sufficient. Both prices/dates remain stored. Neither source means NULL, never
zero. A final company-average fallback now fills otherwise missing prices; see
[the fallback contract and deployment](company-average-ingredient-costs.md). Required purchased ingredients are included
even with no observations. Observed items not used in recipes are also retained
for the Invoice vs Inventory Price Variance report. UofM identity must match;
missing reporting UofM cannot produce a selected price.

Recipe quantities come directly from `r365.mv_recipe_item_quantities` and are cast
to PostgreSQL unconstrained `numeric` before multiplying by selected unit cost.
There is **no second recipe yield division**. Full cost is NULL for missing prices,
missing ingredients, invalid conversions, invalid component expansion, invalid yield,
or incomplete component calculation. Valid contributions remain in `known_subtotal`.
The components MV independently verifies expansion validity, including recipes with
no usable quantity rows. The source MVs currently contain double-precision quantities;
casting preserves their available precision, not precision already lost upstream.
Nothing is rounded for storage.

## Historical protection and schema design

The proposed four tables are implemented with their requested fiscal fields and
run links. Two small supporting tables are added:

- `weekly_cost_source_state` tracks source revision, last mutation, paired reporting
  refresh time/revision, and source fingerprint. Source statement triggers invalidate
  it for recipe, ingredient, purchase master, UofM, menu, mapping, restaurant, and
  location changes. Statement transition tables compare changed row sets once;
  identical upserts and statements affecting no rows do not invalidate provenance.
- `weekly_menu_recipe_assignment` freezes restaurant/Toast/menu/POS/recipe assignments,
  menu name, and active status for reporting without consulting current menus.

`weekly_cost_runs.source_document` shares the complete recipe masters, source lines,
expanded components, effective quantity rows, menu assignments, and conversion
provenance once per week across restaurants. Ordered JSON and an MD5 content
fingerprint identify the observed source version (MD5 is an identity check, not a
security claim). Conversion function and relevant view definitions are included.
Effective line quantities/UofMs and costs are also stored per restaurant in
`weekly_recipe_ingredient_cost` for direct reporting; unresolved lines get a line
ordinal so distinct missing identities are preserved. Cross-week deduplication is
not introduced: immutable run-local composition avoids additional lifecycle complexity.
No historical report needs current recipe definitions.

`FROZEN_WEEKLY_SNAPSHOT` means unchanged, tracked pre-cutoff source and reporting
composition captured in the Wednesday workflow. It does not assert a reconstruction
of recipe edits within that week. `CURRENT_RECIPE_HISTORICAL_PRICES` always has
`composition_verified=false`; it estimates older costs with current definitions,
conversions, restaurant eligibility and menu assignments. Basis/provenance apply to
all cost/detail rows through their immutable `run_id`. Backfills cannot recover
missing recipe history or menu-assignment history.

A PostgreSQL transaction advisory lock serializes publication and tracked reporting
refreshes. Publication uses source ACCESS SHARE locks to stabilize object definitions and a
shared lock on the source-state row to prevent changed source transactions from
committing until costing completes. Materialized-view reads retain PostgreSQL read
locks. Refresh uses source SHARE locks and records provenance in its transaction. A single
set-based statement calculates all restaurants and all recipes for one week, then
inserts snapshot details. A unique partial run index allows only one publication
per fiscal week; table grain constraints independently prevent duplicates.

A calculation failure rolls back its savepoint, including every detail insert,
then commits only a FAILED audit record with a sanitized error code. No partial
week is published. Earlier weeks in a backfill stay committed. Failure of the
connection or final commit rolls back the entire week; a database outage may
prevent a FAILED record from being written. Refused preflight validations and
idempotent skips print a result without creating run rows. Publication triggers
reject updates/deletes of snapshot details, changes to completed runs, inserts into
completed runs, and truncation. Administrators must not disable those protections.
Any published basis blocks any subsequent replacement, including replacing frozen
history with backfill estimates. There is intentionally no force/recompute flag.

## Permissions and operational limits

Use a migration owner with CREATE on `reporting`, ownership/trigger rights on the
tracked source tables, and access to referenced schemas. The invalidation trigger
is SECURITY DEFINER with fixed `pg_catalog` search_path and fully qualified target;
its owner must retain UPDATE on the state table. Existing ingestion roles do not
need new state-table write privileges. Keep CREATE on `reporting` restricted to
trusted owners. The source trigger must never depend on legacy connection settings.

The runtime role needs CONNECT to V2; USAGE on `core`, `r365`, `reporting`; SELECT
on calendar/restaurants/locations/mappings, recipe/ingredient/purchase/UofM sources,
the recipe MVs/equivalence and price views and their normal underlying permissions;
EXECUTE on `r365.convert_uom`; SELECT/INSERT on the five run/detail/assignment tables;
UPDATE on `weekly_cost_runs` and SELECT/UPDATE on `weekly_cost_source_state`.
Publication source locks require SELECT. The state-row shared lock also requires
UPDATE on that state table. Refresh source SHARE locks require a qualifying write
privilege (for example UPDATE) on the tracked source tables. It needs no DELETE/TRUNCATE on history or source tables, no sequence
permissions for the new tables, and no schema CREATE/ALTER rights. The existing
refresh command still requires MV ownership or a role allowed to refresh and
ANALYZE both MVs, plus state update rights for provenance. Dry-run needs only SELECT
and conversion-function execution. Runtime errors expose type/SQLSTATE, not driver
messages or connection settings.

Price ingestion can deliver older documents late. A publication uses eligible
business dates known at execution, then freezes them. It does not claim knowledge
of invoices not yet ingested. Materialized-view freshness must be tracked through
`src.refresh_reporting`; an external refresh cannot certify prior history. Changed
fingerprints or invalidated revisions fail closed. Source DDL/view/function changes
require a tracked refresh and must be deployed before cutoff to qualify as frozen.
Schema owners can bypass triggers and are outside the normal-run immutability
boundary. Operational clocks must be accurate. Historical reports must join only
PUBLISHED runs and honor snapshot_basis.

## Storage and performance

Let R = eligible restaurants, I = distinct observed/required ingredient-UofM keys
per restaurant, C = recipes, L = consolidated ingredient rows per recipe and M =
mapped menu items per restaurant. Annual rows for 52 weeks are approximately:

| Table | Annual rows | Approximate row bytes before indexes |
| --- | ---: | ---: |
| Ingredient | 52 × R × I | 350–600 |
| Recipe | 52 × R × C | 300–500 |
| Recipe ingredient | 52 × R × C × L | 180–300 |
| Menu assignment | 52 × R × M | 120–220 |
| Runs/source state | 52 plus failed attempts, one state | Shared JSON varies with definitions |

For R=20, I=1,000, C=1,500, L=8 and M=500, this is 1.04M ingredient, 1.56M
recipe, 12.48M detail and 0.52M assignment rows/year. Budget roughly **5–9 GB/year**
including indexes and shared compressed source JSON, excluding WAL, backups,
replicas and retained FAILED source documents. These are planning estimates;
measure `pg_total_relation_size` and actual JSON TOAST size after initial runs.
A 53-week year scales with calendar weeks. No production row counts were copied.

Unique grain indexes support fiscal restaurant lookups; run indexes/FKs support
run summaries and details. Invoice/inventory filtering happens once per week,
with latest-date grouping and joins reused by recipes. Existing underlying price
view indexes must be assessed with EXPLAIN on the deployed workload; this change
does not guess or add source indexes. Backfills commit one week at a time to bound
locks and memory. Source JSON generation and sorting can spill to PostgreSQL temp
storage for large definitions; review runtime/storage before a full-year backfill.

## Verification

```sh
.venv/bin/python -m unittest discover -s tests
.venv/bin/python -m compileall -q src/update_weekly_recipe_costs.py src/weekly_cost_source.py
```

PostgreSQL tests are opt-in and reject sockets outside `/tmp/weekly-cost-pg-*`.
They create distinct isolated databases and retain them for inspection; never use
a production socket. Example setup with installed PostgreSQL binaries:

```sh
mkdir -p /tmp/weekly-cost-pg-socket
initdb -D /tmp/weekly-cost-pg-data -A trust -U weekly_test --no-locale
pg_ctl -D /tmp/weekly-cost-pg-data -l /tmp/weekly-cost-pg.log -o '-k /tmp/weekly-cost-pg-socket -p 55449 -h ""' start
WEEKLY_COST_TEST_PG_SOCKET=/tmp/weekly-cost-pg-socket .venv/bin/python -m unittest discover -s tests -p test_weekly_recipe_costs.py
```

The fixture reuses the repository's captured recursive expansion/conversion SQL;
the costing tests supply a test-only aggregate of that expansion and synthetic
Purchasing observation/valuation relations. They validate integration against the
verified column contract, not a production dataset. Production acceptance remains
an operator step after migration. No dashboard code or scheduling is included.

Development validation on 2026-12-14: all 38 new costing tests passed against
isolated PostgreSQL 18.7, including limited runtime-role permissions, executable
read-only SQL, CLI variants and multiweek backfills. The ordinary local discovery
ran 463 tests successfully with 47 opt-in tests skipped. Every opt-in group was
also exercised: the complete enabled run before the last four costing tests had
455 passes and four failures/errors, all in `test_toast_selections_reference`.
Those same four parity checks also fail at baseline commit `529caf4` against the
available sibling `datamart-ingestion` checkout (changed selection structure,
workflow and missing `validate_partitions` API). They remain outside this change.
The four subsequently added costing tests passed in the final 38-test costing
run. Compile validation and `git diff --check` passed. The project virtual
environment currently runs Python 3.13; Python 3.14 was not available for testing.

Performance correction validation: 45 costing tests passed on isolated PostgreSQL,
including the original-versus-optimized conversion matrix, proof that fast paths
skip equivalence reads, timeout savepoint rollback/auditing, and Ctrl+C rollback.
Local unittest discovery passed 470 tests with 51 opt-in checks skipped; the 45
costing checks were also executed with their PostgreSQL tests enabled. Compilation
and diff whitespace validation passed. Full production-week timing remains an
operator validation after deploying the additional conversion migration.

## Incremental corrections for already published weeks

The initial migration, reporting refresh, and import have already been completed.
**Do not rerun the initial migration or bootstrap steps** for this deployment.
The database owner reviews and applies only this incremental migration to DataMart-V2:

```sh
psql 'service=datamart_v2' -X -v ON_ERROR_STOP=1 -f db_utils/schema/reporting_weekly_cost_corrections_migration.sql
```

No production migration or write is performed by development. The migration adds
an append-only correction audit and narrowly scoped publication function. It
preserves every existing row, key, run, menu mapping and reporting object. No
reporting refresh is needed for corrections. Grant the actual weekly runtime role
SELECT on `reporting.weekly_cost_corrections` and EXECUTE on
`reporting.publish_weekly_correction(uuid,uuid,text,jsonb)`. Do not grant INSERT,
UPDATE, DELETE or TRUNCATE on the audit table, or new direct UPDATE rights on the
snapshot tables. The SECURITY DEFINER function must be owned by the trusted table
owner; CREATE on reporting must remain restricted. Its search path is fixed.

```sh
.venv/bin/python -m src.update_weekly_recipe_costs --correct --year 2026 --period 13 --week 2 --restaurant-id 1 --dry-run
.venv/bin/python -m src.update_weekly_recipe_costs --correct --year 2026 --period 13 --week 2 --restaurant-id 1 --reason "Corrected vendor invoice pricing"
psql 'service=datamart_v2' -X -v ON_ERROR_STOP=1 -f docs/sql/weekly-cost-correction-acceptance.sql
```

Use the fiscal selectors actually stored in `core.calendar`; the example assumes
its week 2 ends December 15. Omit restaurant-id for all restaurants present in the
original snapshot, including restaurants that have since closed. Correction mode
requires all three fiscal selectors, an existing publication, and a nonblank
reason for writes. It cannot be combined with backfill. Dry runs are repeatable-read,
read-only transactions and require no reason. They show changed ingredients,
previous/proposed selected and invoice prices, sources, differences, inventory
masking conflicts, and affected recipe costs/completeness. Unchanged rows are skipped.

A Tuesday December 15, 2026 cutoff permits corrections Wednesday December 16
through Monday December 21 at 23:59:59 America/New_York (including fractional
seconds before midnight). Tuesday December 22 is locked. The database clock and
calendar enforce this again after advisory-lock waits and before publication
finishes. Calendar days, not elapsed 144-hour intervals, define the window.
Estimates and frozen snapshots have the same correction deadline; correction does
not upgrade an estimate's composition provenance.

Corrections reread the existing Purchasing daily observation view against corrected
V2 invoice data, aggregate all vendors on the latest eligible date, and exclude
purchases after the original Tuesday. They retain stored inventory valuations,
recipe lines, quantities, conversion validity, masters, component validity and menu
mappings. No current recipe fingerprint or refresh is required; normal publication
still enforces its original protections. Invoice observation eligibility and
reporting-unit normalization remain owned by the Purchasing view. This workflow
corrects prices, not historical recipe quantities or unit definitions. Observations
must match the stored item/reporting-unit identity; there is no cross-unit fallback.

When the eligible invoice price/date differs from the **original** publication,
the corrected invoice takes precedence over retained inventory. Otherwise the
original invoice/inventory date precedence applies. A retained inventory date at
least as recent as the changed invoice is explicitly reported as
`inventory_masks_corrected_invoice`. This is intentional: an old valuation must
not hide a corrected price. Comparing against the original rather than the last
correction keeps repeats stable. Reverting invoice data to its original price/date
restores original precedence. An invoice removal can fall back to stored inventory
or produce a missing-price exception. A change that leaves the daily aggregate
identical does not create a correction.

Each correction has a UUID, original run UUID, database timestamp, database login
operator, reason, transaction identity, and full previous/proposed values for each
changed ingredient, recipe and recipe line. JSON numeric values pass from PostgreSQL
to publication without Python float conversion. The first previous value preserves
the original publication; later entries form its revision history. Effective rows
are updated atomically in the existing tables, so existing reports return exactly
one effective cost without new joins or duplicate revisions. `run_id`,
`calculated_at`, source document, original run status and original run summary counts
remain the original publication metadata; use correction audit timestamps and
aggregate effective rows for current completeness counts. This explicitly extends
the original append-only detail policy solely for audited cost fields; composition
and assignments remain immutable.

Publication and correction share the existing transaction advisory lock. A waiter
compares the winner's effective values and skips an identical retry. Any stale
previous value, duplicated record, invalid field change, deadline violation or
failed row update rolls back the whole correction and audit insert. Failed
correction attempts are surfaced to the operator and do not leave a published audit
entry. Normal weekly reruns continue to skip an already published week and never
invoke correction implicitly. Retain backups and audit history; there is no force
option to bypass the deadline.

Correction validation (2026-12-15): 12 correction tests and all 45 existing weekly
costing tests passed against isolated PostgreSQL 18.7 with the project Python 3.14
environment. These cover the deadline, future purchases, historical composition,
invoice/inventory conflicts, unchanged and repeated corrections, transaction
rollback, concurrency, dry runs, missing-price completeness, runtime privileges,
exact numeric preservation and read-only acceptance SQL. Full local discovery ran
482 tests: 418 passed, 61 opt-in tests skipped, and three errors. The two budget
CSV/XLSX dtype errors and one empty bonus-card redemption error were reproduced on
an unchanged HEAD export with the same environment. No unrelated fixes were made.
Compilation, CLI help and diff whitespace checks passed. Full production-sized
correction performance remains an operator acceptance check; no production
migration, refresh or write was executed.
