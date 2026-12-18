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

The command also prints a short list of matching R365 item names with null or
blank `category_2` and `is_active = true` to standard output. Each full
concept-prefixed name appears once, even when matched at multiple restaurants.
Ambiguous or conflicting matches are secondary diagnostics, not automatic assignments.
An explicit no-action message or report-unavailable message is always shown.
Items missing only a recipe or
other categories remain in the CSV review without appearing in this list.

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
