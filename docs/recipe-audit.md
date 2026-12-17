# DataMart-V2 recipe configuration audit

`src.run_v2_updates` is the centralized manual update entry point. Its order is
recipe/ingredient imports, menu/POS imports, menu mappings, optional budgets,
`src.refresh_reporting`, then `src.audit_recipes`. Refresh and audit run once.
Refresh analyzes `r365.mv_recipe_components` before refreshing and analyzing
`r365.mv_recipe_item_quantities`. Both must succeed before the audit runs.
A failed or skipped reporting refresh prevents the audit. Unrelated weekly-cost
failure does not. Menu findings are independent; API ingestion schedules are unchanged.

The audit only reads V2. It uses `load_database_parameters` from
`/etc/datamart-scripts/datamart_config.json` and explicitly supplies the parameters
to `DatabaseConnection`. All queries share a repeatable-read, read-only
transaction. There is no legacy credential fallback, schema change, recipe edit,
ingredient substitution, conversion estimate, or other automatic correction.
R365 remains authoritative for configuration corrections.

## Reporting sources and checks

The following reporting sources must be deployed and readable:

- `reporting.v_recipe_calculation_exceptions`: groups propagated materialized
  component failures by parent recipe, ingredient, UofM and calculation status.
- `r365.mv_recipe_item_quantities`: supplies stored item inventory/reporting
  conversion validity and ingredient path counts for each affected recipe.
  The audit selects rows where either conversion validity flag `IS NOT TRUE`,
  preserving the filter from `reporting.v_recipe_conversion_exceptions`. That
  exception view currently reads dynamic quantities, so the audit reads the
  materialized quantities directly to avoid repeating UofM calculations. It uses
  the same stored flags for affected component counts. No conversion or recipe
  calculation logic, or deployed view definition, is changed.

The audit preserves calculation statuses such as `invalid_ingredient`,
`conversion_failed`, `missing_recipe_ingredients`, `circular_recipe`, and
`maximum_depth_exceeded`. It supplements those summaries with the resolution and
yield flags in `r365.v_recipe_ingredients`, identifying missing parent/ingredient
IDs, unresolved ingredient definitions, missing quantities, invalid recipe or
ingredient yields, and unresolved UofMs. Definition issues are attached to the
matching invalid calculation group where possible. Missing parents can otherwise
disappear from recursive results, so definition checks also report standalone
exceptions. Yield errors caused solely by a missing parent are not presented as
an additional independent recipe yield problem.

Active `r365.menu_items` with a recipe UUID or an assignment flag are checked
against `r365.recipe_items`, source ingredient definitions, and the materialized
component records. Repeated menu assignments to the same recipe are consolidated.
The report distinguishes a missing assigned recipe ID, a recipe with no source
components, and a recipe with source lines but no reporting components (for
example, all lines excluded by the existing reporting logic). The audit does not
change that logic or silently treat missing reporting components as valid.

Conversion exceptions are grouped by item identity and target UofM across
recipes. Inventory and reporting targets sharing a UofM are combined so their
paths are not counted twice within the group. Flags identify upstream invalid
calculations or incomplete recipes; a failed conversion does not automatically
prove an item equivalence factor is missing. No factor is inferred or substituted.

## Counts and output

Normal runs print:

- Distinct affected recipe UUIDs, with unresolved recipe-name groups counted
  separately. Identical display names never collapse known recipe UUIDs.
- Affected **reporting component paths**: materialized rows with invalid
  calculations or affected recipe/item conversions. An `EXISTS` query counts
  each path once across calculation failures and materialized conversion failures,
  including when both flag it. Healthy materialized quantity rows are excluded.
- Source definition exception line counts and assigned recipe exception group
  counts, which are separate from materialized component paths.
- Counts by calculation status and the first 20 grouped configuration problems,
  prioritized to show missing assignments and definition issues before propagated
  calculation/conversion failures.

Group counts may overlap: the same underlying configuration problem can affect
both calculation and target conversion reporting. Do not add these group/path
counts to derive a global total. A missing assigned recipe can have zero
materialized paths and still require correction.

`output/v2_recipe_exceptions.csv` contains **all** groups, including parent/item
IDs, names, UofM, calculation status, reasons, counts, conversion target roles,
affected recipe names, and menu assignment names. Conversion groups span recipes;
their recipe name column is blank and the affected recipe names are listed
separately. Parent/item types or IDs unavailable in a source view are not invented.
The existing grouped calculation view provides affected root names/counts, while
the materialized lookup supplies exact global UUID/path counts.

With no exceptions, the command prints only:

```text
Recipe audit passed: no recipe configuration exceptions.
```

It still writes a header-only CSV so a previous exception file cannot be mistaken
for the current result.

## Execution and dry run

Use the centralized workflow after downloading the complete exports:

```sh
.venv/bin/python -m src.run_v2_updates
.venv/bin/python -m src.run_v2_updates --budget-year 2026
```

The final audit sees the refreshed reporting data. For independent read-only
diagnosis, using the currently materialized data:

```sh
.venv/bin/python -m src.audit_recipes
.venv/bin/python -m src.audit_recipes --limit 50 --report output/recipe_audit.csv
```

An independent audit does not refresh anything. If source data changed since the
last refresh, materialized exceptions may be stale. Use the normal runner to
refresh both views after successful imports, or run
`.venv/bin/python -m src.refresh_reporting` before an independent audit.

```sh
.venv/bin/python -m src.run_v2_updates --dry-run
.venv/bin/python -m src.audit_recipes --dry-run
```

Audit dry-run displays the planned reads only. It does not load credentials,
connect, refresh data, or write a CSV. This avoids presenting stale materialized
results as a preview of imports that were not performed. The runner forwards
`--dry-run` to every step; existing recipe/menu mapping previews retain their
read-only behavior.

## Exit status and corrections

Configuration exceptions are advisory: the audit returns **0**, including when
recipes are unresolved or yields/conversions are invalid. The runner therefore
completes successfully with an actionable report. Correct configuration in R365,
download fresh complete exports, and rerun manual updates.

Database/configuration errors return **1**, including missing views, permission
failures, and connection failures. Report-file errors also return 1. Driver error
details are sanitized; failure type and SQLSTATE are shown. Such failures mean
the audit could not complete, not that the configuration was clean, and the runner
returns nonzero. Earlier import/refresh steps remain committed.
