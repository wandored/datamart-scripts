# Toast / R365 menu-item mapping

## DataMart-V2

`src.menu-mapping` uses shared functions in `src/menu_item_matching.py` with an
explicit DataMart-V2 connection from `/etc/datamart-scripts/datamart_config.json`.
It never loads legacy credentials. Run a preview or insert new mappings with:

```sh
.venv/bin/python -m src.menu-mapping --dry-run
.venv/bin/python -m src.menu-mapping
```

This command writes by default. Its default report is
`output/v2_menu_mapping_review.csv`; override it with `--report PATH`.
Preview reads the V2 database but does not require the mapping table to exist.
For writes, apply `db_utils/schema/core_menu_item_mapping.sql` to V2 first.
Source tables and restaurant links must already exist in V2.

Use one command for the complete workflow after downloading fresh
`RecipeItems.csv`, `ingredients.csv`, `MenuItems.csv`, and `PosItems.csv` into
`downloads/`:

```sh
.venv/bin/python -m src.run_v2_updates
```

`src.run_v2_updates` imports recipe CSVs, then menu/POS CSVs, then runs this
mapping command to insert new mappings and print the missing-category-2 list.
Optional budget imports run next, followed by the
[reporting materialized view refresh](reporting-refresh.md) and read-only
[recipe exception audit](recipe-audit.md).
Each step commits independently. Mapping still runs after unrelated failures;
failed CSV imports produce an explicit previously-imported-data warning. See
[daily orchestration](daily-manual-updates.md) for dependencies and options.
`--dry-run` propagates to each step: CSV validation is offline; mapping uses a
read-only V2 transaction. A dry run validates CSVs without importing them, so
its review reflects the currently stored tables. Toast data must already be
current through ingestion.

The legacy `src.menu-item-map` command is archived at
`archive/src/menu-item-map.py`; use the V2 workflow above.

## Source data and reports

The mapping step uses current `toast.menu_items` catalog records. Historical
sales for GUIDs absent from that catalog do not create mapping candidates or
Category 2 findings, so inactive Toast items are ignored. Stale catalog coverage
is reported explicitly because missing configuration ingestion can hide active
items. No Toast source tables are written. See the
[regression diagnosis](daily-manual-updates.md#regression-diagnosis-and-validation).

The mapping step links each restaurant-scoped Toast menu-item UUID to the
concept-level R365 menu-item UUID and numeric POS item ID. It reads imported
V2 tables; the runner handles the preceding R365 CSV imports.

Restaurant identity comes from `toast.menu_items.restaurant_id =
core.restaurants.toast_guid`. The mapping stores `core.restaurants.id` and uses
`core.restaurants.concept` to build the R365 name (`Casual - Burger`, for example).
Restaurants must have both a Toast GUID and R365 GUID configured.

Each run overwrites the reports. The mapping report includes all Toast rows,
statuses, candidate IDs, and existing decisions; it is a preview of matching,
not an audit of committed inserts. The printed inserted count follows commit.
Mapping does not modify source tables. New mappings commit in one transaction;
database errors propagate and roll back the insert batch.

## Recipe and category review

The V2 mapping command also exports Toast-matched R365 items needing setup.
The default setup report is `output/v2_menu_items_needing_setup.csv`; override it
with `--items-report PATH`. `--report` and `--items-report` must name different
files. Both reports are generated during normal runs and previews.

The missing-setup console list contains only name-matched R365 items without Category 2.
Name-change evidence is CSV-only; other diagnostics remain in the actions CSV.
Empty actionable sections are omitted.
See the issue #33 section below for identity replacement and baseline behavior.

## Active menu items

For an existing V2 installation, apply
[`r365_menu_items_active_migration.sql`](../db_utils/schema/r365_menu_items_active_migration.sql)
before running the CSV importer or mapping command. This adds the non-null
`is_active` boolean with a default of true; it does not delete data or change keys.
New installations get this column from `r365_pos_menu_items.sql`.

`MenuItems.csv` must be a **complete export of active items**, without category or
location filters. On each nonempty import, present UUIDs are upserted as active;
previously active UUIDs absent from the export become inactive. A returning UUID
reactivates even if its name changed. Omission defines inactivity for this workflow;
the export does not supply an explicit archived flag. POS rows are not deactivated.
An empty menu or POS export fails before connecting; neither table changes.

Menu/POS upserts and menu status changes commit together. The importer reports
how many menu rows became inactive and lists their names/IDs after commit.
Historical menu rows and existing mappings remain intact. Matching rules remain
unchanged; the setup CSV retains inactive items with an `is_active` column,
while the stdout missing-category list excludes them. A standalone mapping run
uses the last imported status, so run `src.run_v2_updates` after downloading a
fresh complete export. A dry run validates CSVs without changing stored status.

## Setup review fields

The setup review uses `r365.menu_items` fields imported from `MenuItems.csv` and
restaurant-scoped Toast items already in the database. It does not change recipes
or categories in R365. The former API discovery command is preserved in
`archive/src/menu-item-mapping.py`.

An item appears when its concept-prefixed name matches Toast and `recipe_id` is
blank or **any** of `category_1`, `category_2`, `category_3` is blank (including
whitespace). `missing_fields` identifies the work needed. The report includes the
recipe-assignment flag, recipe ID, current categories, R365 name/ID, and Toast and
restaurant identities. Existing ID mappings and missing/ambiguous POS links do not
exclude setup work. Multiple R365 candidates remain visible for manual review;
they are never automatically chosen for mapping. Rows retain restaurant scope
and distinct Toast/R365 IDs, so shared names can appear more than once.

The old discovery exclusions remain: names listed in repository `specialty.txt`,
prefixes `No `, `Seat `, `& `, `Splash `, and suffixes ` Allergy`, `for Salad`,
`for Steak`, `for Sand`, `for Taco`, ` Catering`, `for Cali-Club`, `for Edge`.
These exclusions apply only to the setup review, not to mapping inserts. The old
`--start_date` API scan is no longer needed; the review uses current imported data.
Each run overwrites both review files, including headers when there are no rows.

## Matching rules

1. Resolve the Toast restaurant to exactly one company restaurant.
2. Prefix the Toast name with that restaurant's concept and ` - `.
3. Normalize case and whitespace only. Require one matching `r365.menu_items.name`.
4. Require one `r365.pos_items.menu_item` matching that R365 menu name.
5. Store the company restaurant ID, Toast UUID, R365 menu UUID, and numeric POS ID.

No fuzzy matching, punctuation removal, global name deduplication, or fallback
across concepts is performed. Missing restaurant links, blank concepts/names,
unmatched names, and multiple candidates remain unresolved. Toast types and R365
types are retained in their source tables; this script does not assume the two
systems use equivalent type labels.

## Existing and manual mappings

The primary key is `(restaurant_id, toast_menu_item_id)`. Repeated imports insert
only new keys. All existing mappings are preserved, including automatic, manual,
and future API mappings. If a new candidate differs from an existing decision,
the report says `existing_conflict`. If source names no longer resolve, the report
uses `existing_unmatched_menu`, `existing_ambiguous_pos`, etc.; the stored mapping
is retained and needs review. Existing mappings whose Toast source row has been
removed are also retained, but do not appear in the source-driven report.

Use the candidate ID columns to investigate unresolved rows. Approved manual
mappings can be inserted or updated in `core.menu_item_mapping` with
`match_method = 'manual'`. The report is not an automatic manual-override input.
A future API identifier link can populate the same table with `match_method =
'api'`; conflicting existing mappings should still be reviewed.

## Reporting joins

Link Toast items to their mappings with both restaurant and item identity:

```sql
SELECT restaurant.name AS restaurant, item.name AS toast_name,
       mapping.r365_menu_item_id, mapping.r365_pos_item_id
FROM toast.menu_items AS item
JOIN core.restaurants AS restaurant ON restaurant.toast_guid = item.restaurant_id
LEFT JOIN core.menu_item_mapping AS mapping
  ON mapping.restaurant_id = restaurant.id
 AND mapping.toast_menu_item_id = item.id;
```

R365 sales use `core.restaurants.r365_guid = r365.sales_details.location_id`
and `mapping.r365_pos_item_id = r365.sales_details.pos_item_id`. Always scope
that join by restaurant. Multiple Toast UUIDs at one restaurant can resolve to
the same R365 POS record; a direct sales-to-mapping join can therefore multiply
sales rows. For filtering, use `EXISTS` against the mapping, or deduplicate mapping
keys at the intended reporting grain before joining. Mapping IDs does not define
how R365 aggregate sales should be allocated between multiple Toast UUIDs.

## Identity and name review (issue #33)

`--menu-item` imports CSVs, reconciles mapping and setup findings, then refreshes reporting.
The missing list starts with active R365 menu items that have an exact concept-prefixed
Toast name match (existing case/whitespace normalization, no fuzzy matching), excludes
`specialty.txt` and established modifier exceptions, then excludes every item with
Category 2 assigned. Recipe or other category omissions and mapping status do not add
categorized items to this list. Conflicting saved mappings do not hide uncategorized
name-matched candidates. Restaurant copies are grouped by R365 identity.
For example, `Steakhouse - Abacus XXIV Cabernet` with Category 2 assigned is excluded
even if a POS mapping needs maintenance. Those diagnostics remain in the CSV.
Name-change evidence is CSV-only. Open Food/Open Liquor sales labels are normal business
usage and must not generate a console name-change list.
The actionable review is `output/v2_menu_items_needing_setup_actions.csv`; existing
mapping and setup CSVs remain available. Name-change CSV rows include source, previous/current
name, recipe status, Category 2, mapping status and evidence. CSV rows retain full
Toast GUID, Toast restaurant GUID, restaurant ID/name, R365 menu/POS IDs and saved
versus candidate identities. Equivalent restaurant findings are grouped on the console.

R365 creates a **new menu UUID** when an imported Toast name does not match an existing
R365 menu item. A Toast rename can therefore leave the saved mapping pointing to the
old R365 UUID while a new name-matched R365 UUID needs setup. The review inspects BOTH
the saved target and the new candidate, including the candidate's recipe/Category 2
fields. It never transfers or replaces an existing mapping just because a name changed.
A reused name with a new UUID is an identity conflict, not proof of a same-ID rename.

Issue #33's `Casual - Tomahawk Steak` → `Casual - Tomahawk Steak 32oz` was missed because
the importer emitted aggregate insertion/update counts without identity-level findings,
and the console review suppressed conflicts with existing mappings. The user confirmed Category 2 was
missing when the script ran and was assigned manually afterward. Read-only inspection
found the old and new R365 names under different UUIDs and the Toast GUID still mapped
to the old UUID. The later Category 2 value is not evidence that the item was configured
when the failure occurred. The replacement UUID is now actionable even if the old
mapped UUID already has a category and recipe.

For actual same-ID changes, CSV imports compare old R365 menu names (menu UUID) and
POS names (POS item ID) before upsert, in the same transaction. A failed import rolls
back its name events as well as both CSV imports. Toast is compared using
`(restaurant GUID, menu-item GUID)` against `core.menu_name_observations`, independent
of datamart-ingestion's catalog refresh. The first observation is a silent baseline;
it does not label all existing items as renamed. Subsequent differences are retained
in `core.menu_name_changes`. Latest change evidence remains in the CSV while it matches
the current name; resolving setup does not erase the audit evidence.

Reconciliation also considers recorded published R365 names and, on initial Toast
baseline creation, differing sales display labels from the previous 30 calendar days.
Sales display labels are explicitly labeled as historical evidence requiring review,
not asserted to be an earlier catalog name. This bounded lookup uses restaurant/date
identities and does not recreate missing catalog history. Older differences remain
findable via saved mapping conflicts; absent historical names are left blank.
Read-only investigation confirmed Toast transaction selections retain display names
and business dates with a restaurant/date index. An unbounded name search timed out;
the application uses the bounded comparison instead.

Existing mapped-but-absent/inactive items, name mismatches, ambiguous/replacement
identities, and missing recipes remain reviewable in the detailed CSV. Missing Category 2
is the sole setup criterion for the console list described above. Specialty names
and established prefix/suffix exclusions remain. Gift Card setup does not demand a
recipe. An R365 `is_recipe_assigned=false` flag by itself does not establish an
intentional exception; unassigned items are marked for review, never automatically
assigned. A valid ID mapping is retained regardless of its display name.

Apply `db_utils/schema/menu_name_review_migration.sql` manually to DataMart-V2 before
using these workflows. See [weekly deployment instructions](weekly-recipe-costs.md)
for grants, validation and the paired costing migration. No ingestion repository or
production database writes were made during this implementation.
