# DataMart-V2 recipe and ingredient CSV refresh

The manual workflow updates `r365.recipe_items` and `r365.ingredients` in one
transaction using `/etc/datamart-scripts/datamart_config.json`. It never loads V1
credentials, changes reference purchase items, runs production DDL, modifies
reporting calculations, or writes historical weekly recipe cost snapshots.

## Verified schema and evidence

Production was inspected read-only on December 14, 2026. Ingredients has all ten
export fields plus `ingredient_line_id bigint`, `recipe_id uuid`, `item_id uuid`
and `item_type text`. The primary key is `ingredient_line_id`. Nonunique indexes
cover `recipe_id` and `item_id`. `ingredients_item_identity_check` requires the
item UUID and type to be both NULL or both populated, with type `purchase_item`
or `recipe`. There is no composite uniqueness requirement for ingredient names
or units. Recipe items retains its existing UUID primary key and columns.

**Identity metadata correction:** `information_schema.columns.column_default` is
NULL, but `is_identity = YES` and `identity_generation = BY DEFAULT`. A NULL
column default does not mean this production column lacks a generator. The
reference [schema](../db_utils/schema/r365_recipes.sql) reflects this verified
identity property. The importer also supports the originally supplied plain
bigint/no-default structure. It does not migrate either form automatically.

The available remote commit `529caf46a60943cfec613ee05db05f47bf58f315`
(`origin/feature/menu-item-review` / `origin/feature/weekly-recipe-costs`) contains
an identifier migration using BY DEFAULT identity, snapshot code, and
`docs/recipe-snapshot-sync.md`. That document records the user's December 11
confirmation that both exports are complete and unfiltered. The current task
also specifies a complete weekly ingredient snapshot. The older public-schema
workflow rebuilt current ingredients from the complete export. These establish
the intended completeness contract; no file-level metadata proves it for a
particular download.

The precise operation that originally assigned every existing ID is not
recoverable from the available repository history. IDs are therefore treated as
opaque and retained, never regenerated from order. Production had 12,525 lines,
all with parent and item UUIDs. No foreign keys or view column dependencies on
`ingredient_line_id` were found. External consumers outside PostgreSQL cannot
be exhaustively identified. Related cadashboard-v2 checkout documentation is
older than production; no additional ingredient ID contract was found in the
available datamart-ingestion checkout.

## Weekly export contract

Download **complete, unfiltered, mutually consistent** exports to:

- `downloads/RecipeItems.csv`: all recipe definitions, including inactive ones.
- `downloads/ingredients.csv`: every current ingredient line across all recipes.
- `downloads/MenuItems.csv` and `downloads/PosItems.csv` for subsequent runner steps.

The inspected ingredient export has exactly: `Recipe`, `Item`, `Qty`, `UofM`,
`Yield percent`, `Instructions`, `Created by`, `Created on`, `Modified by`,
`Modified on`. It supplies no stable source line ID, parent UUID or item UUID.
All original values are retained with the existing snake-case column names,
Decimal numeric precision, SQL NULL handling, and timezone-naive timestamps.
No name normalization, substitution, fuzzy matching or unit conversion is applied.
Repeated ingredient lines are valid and are never deduplicated.

Missing/duplicate headers, malformed field counts, invalid UUIDs, numeric or date
values, missing required name keys and empty snapshots fail before connection.
Recipe IDs must remain unique. Existing nullable quantities and other nullable
export fields remain nullable. Files are manual downloads; there is no freshness
marker, scheduling, or automatic acquisition.

## Identity and line matching

Parent recipes resolve against stored recipe masters overlaid with the current
recipe CSV. Ingredients resolve against both `r365.purchase_items(id, name)` and
`r365.recipe_items(id, name)`. Names match exactly and case-sensitively. Existing
recipe names, proven ingredient UUID/name associations, and the optional existing
`r365.recipe_reference_names` table supply historical aliases. An alias is valid
only when its typed UUID still exists in the masters. Multiple candidate UUIDs,
including a name shared between a purchase item and subrecipe, remain ambiguous;
no first/minimum record is chosen. Parent failures leave `recipe_id` NULL; item
failures leave both `item_id` and `item_type` NULL. Each exception is reported by
CSV row and field, with aggregate counts. The import does not overwrite original
exported names with master names.

The optional history table is read, not created or extended. Old names remain
usable while supported by existing associations/history. New aliases are not
persisted beyond those existing records: a rename no longer represented there
may become unresolved. Source IDs, if added to future exports, require an
explicit adapter update; changed headers are rejected today.

Within each resolved parent/item relationship (or exact unresolved name pair):

1. Match all ten exported fields first, retaining stored line IDs. Identical
   repeated lines are a multiset; they retain multiplicity and the existing ID
   set. When identical repeats shrink, the lowest existing IDs survive.
2. After exact matches, one remaining incoming and one remaining stored line can
   retain the ID through quantity, unit, yield, instruction or audit-field edits.
3. Multiple remaining old/new candidates are ambiguous and stop the transaction.
   The importer does not arbitrarily pair simultaneously edited repeated lines.
4. Unmatched new lines receive IDs; unmatched stored lines are removed. Moving a
   line to a different parent/item relationship is a removal plus addition. CSV
   row position is only a diagnostic location, never a persistent ID.

Production new IDs use its existing identity sequence. Sequence values must be
positive signed bigints and must not overlap stored IDs; a stale generator fails
with a diagnostic rather than changing the sequence. Sequence increments are
not transactional, so failed imports may leave harmless ID gaps even though
both source tables roll back.

For a plain bigint column with no generator, new IDs are random positive 63-bit
integers, checked against every current ID (including planned removals) and all
staged IDs while holding a table write lock. Historical deleted IDs cannot be
checked without a durable registry; accidental reuse across deleted history is
extremely unlikely but not mathematically excluded in this fallback. IDs are
opaque, not chronological. The production identity generator avoids this
fallback limitation under normal sequence operation.

## Transaction and safeguards

The importer locks recipe and ingredient tables against concurrent writers,
locks purchase references against changes, validates schema compatibility, and
builds the complete plan. A transaction-local staging table enforces production
nullability, CHECK constraints, and unique line IDs before source records change.
Recipes upsert by UUID; absent recipe masters remain unchanged. Ingredients
upsert by line ID, then an anti-join removes lines absent from the staged complete
snapshot. Table objects, constraints, indexes, ownership, grants and views are
preserved. Failure rolls back both source-table updates.

Reductions of more than 20% in recipe count or ingredient count, or removals of
more than 20% of stored ingredient lines, block the import. Exactly 20% is allowed.
The recipe baseline includes retained masters, so long-term retirements can
require explicit review. For verified intentional reductions only, pass
`--allow-large-reduction`. This never bypasses empty/malformed data, schema checks
or ambiguous line matching. A smaller or similarly sized filtered export can
still evade count checks. The operator must verify completeness every week.

The five existing views are checked for existence and query validity before
writes, and their definitions are compared afterward within the transaction:
`r365.v_recipe_ingredients`, `r365.v_inventory_count_details`,
`r365.v_item_equivalences`, `r365.v_item_transfers`, `r365.v_waste`.
Production `v_recipe_ingredients` already joins using UUID/type fields. Unit
normalization and costing expressions remain in the existing views unchanged.
No materialized view refresh or weekly costing work is added here.

## Commands and diagnostics

```sh
# Offline CSV checks, including menu/POS exports; no configuration or DB access.
.venv/bin/python -m src.run_v2_updates --dry-run

# Read-only production schema and five-view validation; no CSVs required.
.venv/bin/python -m src.run_v2_updates --validate-schema

# Authorized manual weekly execution (not executed during this development).
.venv/bin/python -m src.run_v2_updates

# Recipe-only invocation; optional file overrides remain available.
.venv/bin/python -m src.update_recipe_csvs --recipe-items-csv PATH --ingredients-csv PATH

# Only after verifying an intentional reduction:
.venv/bin/python -m src.run_v2_updates --allow-large-reduction
```

Normal order is recipes/ingredients, menu/POS, menu mapping, then optional
`--budget-year YEAR`. Each runner step has its own transaction. Failures skip required dependents while independent menu work continues.
Runner dry-run now includes a read-only database-backed menu preview; it is not
entirely offline. Use the import modules directly for offline CSV validation.
See [daily utility](daily-manual-updates.md).
Dry-run and schema validation are separate, mutually exclusive modes. Neither
proves that a full import will succeed or predicts production identity matches.

Output reports recipe/ingredient CSV counts, planned recipe upserts, ingredient
before/after counts, additions/updates/removals, resolved/unresolved parents,
purchased items, subrecipes, unresolved ingredients, ambiguous identities and
repeated source lines. Counts before the final committed message describe a
**plan**, not successful writes. PostgreSQL failures expose SQLSTATE and a safe
constraint identifier where available, never raw driver messages, row DETAIL,
credentials or connection strings.

Run [read-only post-import verification SQL](../db_utils/schema/r365_recipe_post_import_verify.sql)
using the V2 connection. Compare counts with the committed import output. Queries
report missing/orphaned identities, repeated lines for review (not errors), and
view validity/definition fingerprints. Preserve fingerprints before and after
an import when independently auditing view preservation.

Do not rerun the historical
`db_utils/schema/r365_csv_datetime_migration.sql` on current production: timestamps
are already correct, and dependent views can block ALTER TYPE. It is not an
ingredient identity migration. No production DDL or import was executed for this
change.

## Verification during development

Offline unit tests cover matching, duplicate preservation, reductions, ID
stability, runner order and V1 isolation. Disposable PostgreSQL tests cover both
identity/plain-bigint schemas, decimal precision, staging, rollback after a recipe
upsert, idempotency, schema discrepancies and source object preservation. Test
views are intentionally simple dependency fixtures; production view definitions
were separately inspected and successfully validated read-only.

A read-only plan using the December 14 local exports resolved all 12,525 parents
and ingredients: 9,769 purchase lines and 2,756 subrecipe lines, with zero ambiguous
identities. It proposed one new line, five updated lines and one removed line.
These are preview findings only, not an executed import.

Executed checks:

```sh
.venv/bin/python -m unittest discover -s tests -p 'test_v2*.py'
.venv/bin/python -m unittest discover -s tests -p 'test_ingredient_snapshot.py'
.venv/bin/python -m unittest discover -s tests -p 'test_r365_csv*.py'
.venv/bin/python -m unittest discover -s tests -p 'test_r365_pos_menu_csv_sync.py'
RECIPE_TEST_PG_SOCKET=/tmp/recipe-review/pgsocket .venv/bin/python -m unittest discover -s tests -p test_ingredient_snapshot_postgres.py
```

These ran 64 passing tests (including 10 against a disposable PostgreSQL 18.7
instance listening only on a local Unix socket). Changed Python modules compiled
successfully; `git diff --check`, the actual offline runner, and production
read-only schema validation passed.

The additional `test_budget_update.py` suite ran 8 tests, with two failing
CSV/XLSX subcases in `test_exports_and_offline_dry_run` and one skipped integration
test. Unchanged `src/budget-update.py:70` assigns integer `2026` to a pandas string
column, raising TypeError. Both the budget module and its tests match `main`;
this unrelated optional-budget issue was left outside the recipe task.
