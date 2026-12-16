# DataMart-V2 recipe and ingredient snapshots

> Historical design: the production-compatible importer and its offline dry run are
> documented in [recipe CSV refresh](recipe-csv-refresh.md). The December 14
> reconciliation supersedes this document’s importer, retirement, and migration
> instructions. The manual runner now publishes weekly costs before imports.

`src.run_v2_updates` is the centralized manual/CSV update entry point. Its order
remains recipes and ingredients, menu/POS exports, menu mappings, optional budget
import, reporting materialized view refresh, then read-only recipe exception audit.
Execution failure stops subsequent steps; audit configuration warnings are advisory.
No API ingestion schedules or V1 commands are changed.

## Source contract and identity

The user confirmed that both recipe exports are complete and unfiltered on
2026-12-11. Every future import must also use complete exports, including inactive
recipe definitions where applicable. Row counts and guards cannot prove that a
plausible-looking export was not filtered. Do not supply an incremental export.

`RecipeItems.csv` has an `ID` UUID and a mutable `Name`. `ingredients.csv` has
`Recipe`, `Item`, `Qty`, `UofM`, `Yield percent`, `Instructions` and audit fields;
it has **no ingredient or recipe UUID**. These actual headers remain unchanged.

The authoritative identities are:

| Relationship | Identity |
| --- | --- |
| Parent recipe | `ingredients.recipe_id` → `recipe_items.id` |
| Purchased ingredient | `ingredients.item_id`, `item_type = 'purchase_item'` → `purchase_items.id` |
| Nested prep recipe | `ingredients.item_id`, `item_type = 'recipe'` → `recipe_items.id` |
| Stored ingredient line | Generated `ingredient_line_id`, not a fabricated source UUID |

`recipe` and `item` remain descriptive text, updated from the resolved masters.
Purchase items remain API-managed and are never modified by this workflow.
Names are compared exactly; there is no fuzzy matching or concept stripping.

Before changing either source table, the importer captures existing recipe
UUID/name pairs, ingredient UUID associations, and the purchase item master.
It resolves incoming names against current masters and previously proven names.
`r365.recipe_reference_names` retains exact historical names with their UUID and
type across successful imports. Multiple identities can share a name in this
history: they cause an exception report rather than an arbitrary selection.
A name reused by another UUID blocks synchronization, including when the old
name was recorded several imports ago. Review such conflicts with the source
owner; do not erase alias history merely to bypass a conflict.

## Snapshot reconciliation

Both files are parsed and validated before a database connection opens.
Structural checks reject changed/duplicate headers, malformed rows, invalid IDs,
invalid numbers/dates, missing keys/names/quantities, and empty snapshots.
Recipe UUIDs must be unique. Ingredient source lines are **not deduplicated**.
The legacy ingredient reader still rejects duplicate text conflict keys; only
the new V2 snapshot adapter allows repeated lines.

The importer reads V2 in a repeatable-read transaction, locks recipe/ingredient
tables during writes, and builds the full reconciliation plan before modifying
source records. A temporary ingredient staging table holds every planned line.
Existing lines are matched as a multiset using parent UUID, typed item UUID, and
their data: exact matches first, then matching UofM, then remaining lines for the
same stable relationship. Identical repeated lines keep their multiplicity;
reordering them is a no-op. Without a source line identifier, the pairing of
multiple simultaneously edited lines for the same item is deterministic within
the read state, not an inferred business identity.

Synchronization upserts recipes by UUID, updates matching ingredient lines,
inserts new lines, and deletes stored lines absent from the complete composition.
Quantities, UofMs, yields, instructions and audit fields follow the source.
Reappearing old display names cannot leave parallel stale lines behind.

Recipe masters absent from the complete export are retained with `active = false`,
not physically deleted. Existing foreign-key references and known menu recipe
references are checked and included in the report. This preserves dependencies
such as inventory/equivalence reporting and avoids cascading deletion. Their
composition is still reconciled to the complete ingredient snapshot. A returning
recipe UUID receives the current exported attributes, including `active`.
Proven references to retained inactive prep masters keep their UUIDs and appear
in the dependency report. If their composition is absent, the unchanged recursive
reporting logic exposes missing recipe ingredients rather than inventing a link.

Unresolved ingredient identities remain NULL and are reported. Ambiguity or an
unresolved parent blocks **all** source changes. Nonempty purchase master data is
required. All recipe, ingredient, and name-history writes commit together; errors
roll back the entire step. Other runner steps have independent transactions.

Unexpected count reductions or ingredient-line removals over 20% block the run.
The recipe-count baseline excludes already-retired, absent inactive masters.
For a verified intentional reduction, review the plan before explicitly using:

```sh
.venv/bin/python -m src.run_v2_updates --dry-run --allow-recipe-reduction
.venv/bin/python -m src.run_v2_updates --allow-recipe-reduction
```

This override never permits empty files, malformed data, ambiguous identities or
unresolved parents. It is not a substitute for complete exports.

## Preview and exception report

```sh
.venv/bin/python -m src.run_v2_updates --dry-run
```

Recipe preview now needs a **read-only V2 connection**, because it compares the
files with authoritative masters and existing relationships. It works before
the identifier migration for initialization review. It creates no staging tables
and executes no INSERT, UPDATE, DELETE, REFRESH or ANALYZE. Local report files may
be written. Menu preview remains read-only and the final reporting step displays
planned SQL. A blocked recipe preview returns nonzero and stops the runner.

`output/v2_recipe_snapshot_review.json` includes counts and planned changes for
new/changed/renamed recipes, new/changed/renamed/removed ingredient lines,
retired recipes, unresolved and ambiguous names, candidate UUIDs, and dependencies.
Changed lines include before/after field values. Source row numbers include the
CSV header. Unresolved items have no fabricated identifiers. The report describes
the plan, not proof of commit: check the final committed message and exit status.
On initialization, populating UUID fields counts existing source lines as changed.

## Reviewed migration and initialization

No production migration or cleanup was executed during development. Obtain a
restorable backup of `r365.recipe_items`, `r365.ingredients`, their schema/grants,
and the reporting definitions before applying migrations. On later deployments
also back up `r365.recipe_reference_names`. Use the connection specified by
`/etc/datamart-scripts/datamart_config.json`; do not target the legacy database.

1. Download matching complete recipe and ingredient exports. Run the runner dry
   run and inspect the JSON plan and exception counts. Pre-migration preview is
   supported; normal writes require the new schema.
2. Review and apply
   [`r365_ingredient_identifiers_migration.sql`](../db_utils/schema/r365_ingredient_identifiers_migration.sql)
   to V2. It adds nullable relationship columns, a generated line primary key,
   nonunique UUID indexes and exact-name history. The inspected legacy text
   primary key is replaced because it prohibits repeated source lines. No unique
   `(recipe_id, item_id)` constraint is added. Unexpected primary keys or dependent
   constraints fail safely; no `CASCADE` or dependent-view drops are used.
   Check the V2 import role's access to the new history table and identity object;
   existing source-table and view permissions are not changed.
3. Run `.venv/bin/python -m src.run_v2_updates --dry-run` again, review the plan,
   then `.venv/bin/python -m src.run_v2_updates`. This initializes IDs and removes
   only ingredient lines absent from the complete source. Recipe and ingredient
   writes are one transaction; source table identities, permissions and dependent
   objects are preserved. Existing source schemas use this migration; new installs
   use the updated `r365_recipes.sql` definition.
4. Separately review and apply
   [`r365_recipe_ingredients_uuid_view_migration.sql`](../db_utils/schema/r365_recipe_ingredients_uuid_view_migration.sql).
   It uses `CREATE OR REPLACE VIEW`, preserving the inspected 19 output columns,
   order, types, calculation status flags, view identity and grants. Joins use the
   populated UUID/type fields exclusively. Unresolved IDs do not fall back to
   name matching. UofM lookup and recipe yield logic are unchanged. The migration
   refreshes and analyzes `r365.mv_recipe_components` in the same transaction.
   It refuses to switch reporting while any ingredient parent UUID is unpopulated.
   Then run `.venv/bin/python -m src.refresh_reporting` to refresh components and
   dependent `r365.mv_recipe_item_quantities` in order before auditing reporting.
5. Confirm row counts, resolution flags, and recursive calculation exceptions.
   Subsequent runner executions automatically refresh reporting after all imports
   and optional budgets succeed. The recursive view and `r365.convert_uom` are not
   modified. See [reporting refresh](reporting-refresh.md).
   The subsequent [recipe exception audit](recipe-audit.md) summarizes configuration
   issues without modifying recipes or failing the run for configuration warnings.

Use `psql` with `-v ON_ERROR_STOP=1` and `-f PATH_TO_MIGRATION` on the intended V2
connection so SQL failures cannot be overlooked. Schema migrations, especially
primary-key replacement, require operator review before execution.

Read-only validation on 2026-12-11 found 6,901 recipes and 12,512 incoming lines,
all resolving without ambiguity. The database held 12,595 ingredient lines. The
plan removed 83 stale lines, including all 25 `OTHER Butter Honey` lines, while
retaining the 25 `OTHER Honey Butter` source lines. There is no special-case name
mapping in the implementation. This is a validated plan, not a production cleanup.

After initialization, verify the rename using:

```sql
SELECT item, COUNT(*) AS lines, COUNT(DISTINCT recipe_id) AS recipes
FROM r365.ingredients
WHERE item IN ('OTHER Butter Honey', 'OTHER Honey Butter')
GROUP BY item;
```

For the reviewed exports the expected result is 25 lines in 25 recipes for the
current name, and no rows for the old name. Any legitimate future repeated source
lines should be evaluated against the new complete export rather than deleted
solely because their display names repeat.

## Recovery

Validation or write failure leaves the recipe step unchanged; correct the files
or references and rerun through the centralized runner. If a later runner module
fails, earlier successful steps remain committed; reporting refresh will not run
until the preceding steps succeed. The report file alone does not establish commit.

If incorrect complete exports were committed, recover source records and name
history from the pre-run backup into an isolated database first. Review the exact
restoration SQL and dependent reporting before applying a recovery transaction to
V2. Do not truncate production tables or restore with drop/cascade options.
The generated line key supports repeated lines, so reverting automatically to
the legacy text key may be impossible and is not attempted.

For an emergency reporting rollback only,
[`r365_recipe_ingredients_name_view_rollback.sql`](../db_utils/schema/r365_recipe_ingredients_name_view_rollback.sql)
contains the inspected prior view definition and a dependent materialized refresh.
It restores name-based relationships and their limitations; review explicitly
before use. Keeping the additive ID schema avoids dropping dependent objects.
Restore source/history data and validate calculations before returning to the
UUID reporting view. No recovery script runs automatically.
