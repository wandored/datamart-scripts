# Daily manual DataMart-V2 maintenance

**The daily manual update utility must always provide a clear, reliable report of outstanding menu items requiring R365 categorization or mapping attention, independently of unrelated recipe maintenance and costing operations.**

The existing runner is `src/run_v2_updates.py`, executed from the repository root
with the project environment. There is no `run_v2_update.py` and no new scheduler.

## Daily commands

Download complete R365 exports to `downloads/RecipeItems.csv`, `ingredients.csv`,
`MenuItems.csv`, and `PosItems.csv`. Use the original headers, without filtering
by restaurant, category, or changed records. MenuItems must contain the complete
active set. Missing, malformed, duplicate-key, or empty menu/POS files abort both
imports before connecting. An incomplete but syntactically valid export cannot
be detected reliably; omitted menu UUIDs become inactive under the existing rule.

```sh
.venv/bin/python -m src.run_v2_updates
.venv/bin/python -m src.run_v2_updates --only menu-mapping
.venv/bin/python -m src.run_v2_updates --only update-menu-csvs,menu-mapping
.venv/bin/python -m src.run_v2_updates --skip weekly-recipe-costs
.venv/bin/python -m src.run_v2_updates --list-modules
.venv/bin/python -m src.run_v2_updates --verbose
.venv/bin/python -m src.run_v2_updates --dry-run
.venv/bin/python -m src.run_v2_updates --validate-schema
```

Normal mapping inserts new uniquely resolved mappings. Use `--dry-run` for no
production writes: recipe/menu CSV validation is offline, mapping and weekly-cost
previews read V2, and reporting/audit describe their work. Local mapping review
CSVs are still written. A preview cannot reflect CSV changes that were not imported.
`--validate-schema` runs only the existing read-only recipe/view validation.
`--budget-year YEAR` still enables Excel budget import; `--allow-large-reduction`
and its `--allow-recipe-reduction` alias retain the existing recipe safeguards.
Module-specific file overrides remain available through the independent CLIs.

Configuration is exclusively `/etc/datamart-scripts/datamart_config.json`, loaded
through `load_database_parameters` and passed explicitly to `DatabaseConnection`.
This applies to the V2 runner. The separate V1 runner and implicit database
connections use `.env/pgdb_config.json` for the original DataMart.

## Registry, dependencies, and transaction boundaries

`src/maintenance_registry.py` declares order, entry point, enabled state,
dependencies, and expected reports. Each module exports `run_module(options)` and
returns `ModuleResult`; its existing `main()` remains independently executable.

| Order | Identifier | Module | Required successful steps in this run |
| --- | --- | --- | --- |
| 20 | `update-recipe-csvs` | `src.update_recipe_csvs` | None |
| 30 | `update-menu-csvs` | `src.update_menu_csvs` | None |
| 35 | `update-inventory-templates` | `src.update_inventory_templates` | None; optional CSV |
| 40 | `menu-mapping` | `src.menu-mapping` | None; labels current or previously imported CSV data |
| 50 | `budget-update` | `src.budget-update` | Disabled unless `--budget-year` is supplied |
| 60 | `refresh-reporting` | `src.refresh_reporting` | Recipe import, menu import, mapping; budget if selected |
| 65 | `weekly-recipe-costs` | `src.update_weekly_recipe_costs` | Reporting refresh |
| 70 | `audit-recipes` | `src.audit_recipes` | Reporting refresh |

Weekly costing uses current composition, so it follows imports and reporting
refresh. Its failure does not prevent independent menu reporting or recipe audit.

Selections do not automatically expand dependencies. `--only menu-mapping` uses
previously imported R365 tables and reports that fact. If an import is selected
but fails, mapping still reads the prior committed tables and warns prominently.
A selected module with an omitted, disabled, removed, failed, or skipped required
dependency is skipped with an explicit reason and a nonzero overall exit code.
For example, skipping recipe imports also skips refresh/audit; independent menu
work continues. Weekly costing is not a dependency of refresh or menu reporting.

Each module owns its SQL, validation and transaction. A failure cannot roll back
an earlier module's committed work. Runner status is SUCCESS, WARNING, FAILED or
SKIPPED; business findings and source warnings do not alone cause nonzero exit.
Missing required dependencies and execution failures do. Cancellation returns 130.

The runner holds a nonblocking local file lock under `/tmp` for this checkout.
Independent CLIs retain database transaction locks: recipe/menu source snapshots,
mapping insertion, reporting refresh, and weekly publication/correction remain
serialized where necessary. The local lock is not a distributed lock across hosts;
PostgreSQL locks and constraints protect those module transactions. Do not run
competing full workflows from different hosts expecting one global snapshot.

## What the menu report means

The missing-setup console report includes only active R365 items with an exact
concept-prefixed Toast name match, excluding specialty/modifier items and every item
with Category 2 assigned. Mapping conflicts do not hide candidates missing Category 2.
Name-change evidence is CSV-only. Recipe-only omissions, saved/candidate
identity conflicts and inactive/absent mapped items remain in the detailed CSV.
Both sides of a replacement UUID are reviewed. Existing mappings are never
reassigned solely because their display names change. Specialty exclusions remain.
See [menu identity review](menu-item-mapping.md#identity-and-name-review-issue-33).
Full CSV details remain available; equivalent business findings are grouped across
restaurants on the console. No empty actionable sections are printed.

Sources verified against DataMart-V2:

- `toast.menu_items`: restaurant-scoped item UUID, name, `last_synced_at`.
- `core.restaurants`: Toast/R365 restaurant links and concept.
- `r365.menu_items`: UUID, active flag, Category 2 and recipe linkage from MenuItems.
- `r365.pos_items`: numeric `pos_item_id`, `pos_item_name`, and text `menu_item`.
- `core.menu_item_mapping`: primary key `(restaurant_id, toast_menu_item_id)`.

Only current Toast catalog items enter matching. Historical sales for items absent
from `toast.menu_items` do not create candidates, including inactive Cheese Mash
and Rentals. Mapping SQL is bounded to 300 seconds per statement. The runner
prints progress every 15 seconds.

An empty Toast or R365 menu source, query failure, or timeout produces an unavailable
report, not a zero count. Missing or over-two-day-old catalog coverage at active
restaurants generates a warning. This threshold is a diagnostic, not an inference
that ingestion succeeded. Refresh upstream Toast configuration ingestion before
treating a clean report as complete.

Reports (overwritten after successful source reads):

- `output/v2_menu_mapping_review.csv`: all mapping candidates/statuses.
- `output/v2_menu_items_needing_setup.csv`: detailed category/recipe setup review.
- `output/v2_menu_items_needing_setup_actions.csv`: identity/name/setup evidence.
- `output/v2_recipe_exceptions.csv`: independent recipe audit findings.

If execution fails, old report files may remain; use the current terminal status,
not a prior CSV's existence, to establish whether today's report completed.

## Regression diagnosis and validation

Read-only inspection on December 16, 2026 found:

- `Steakhouse - The BT Chocolate Icebox Pie`, R365 UUID
  `4e3584bf-2e06-45bf-b538-5536f86a16ad`, was active with no Category 2 or recipe.
- POS ID `88752` pointed to the exact same menu name.
- The item was absent from `toast.menu_items`; that table's latest sync was December 1.
- Toast sales contained item GUID `a151f8db-927a-45de-88d7-0593bf0d8420`, exact
  display name `The BT Chocolate Icebox Pie`, with sales December 11–14.

The old discovery queried Toast directly. The newer matcher relied exclusively
on the stale catalog. Separately, the old runner's fail-fast costing step could
prevent the entire menu report. A December 16 read-only preview with historical
sales supplementation identified the pie plus three other category exceptions,
inspecting 60,941 Toast identities. The current matcher again uses only the Toast
catalog, so this historical example does not describe current source coverage.
No production writes, migrations or ingestion changes were performed.

Historical standard output from that preview (showing one verified finding):

```text
[1/2] Menu CSV Update: starting
[1/2] Menu CSV Update            SUCCESS  1.8s
[2/2] Menu Mapping: starting
[2/2] Menu Mapping               WARNING  25.0s

MENU ITEMS REQUIRING ATTENTION
Toast items matched to R365 without Category 2: 1
WARNING: Toast catalog is missing or over two days old ...
Toast item | R365 menu item | Category 2
The BT Chocolate Icebox Pie | Steakhouse - The BT Chocolate Icebox Pie | MISSING
ACTION REQUIRED: 1 MENU ITEMS NEED CATEGORY 2 ASSIGNMENT
```

Empty actionable sections are suppressed. Warnings and failures remain explicit;
failed/skipped modules never claim a clean menu report. `--verbose` shows successful
module details. Driver values are not echoed because they can contain private data.

## Weekly costing and recipe safeguards

Weekly calculations use current recipes at prices capped by Eastern today and week
end. Every started fiscal week can be recalculated. No frozen-publication schedule,
correction window or published-week skip remains. See [weekly costs](weekly-recipe-costs.md).

Recipe and ingredient refresh continues to use `ingredient_snapshot` and schema
validation: stable line IDs, UUID resolution, exact-name history, repeated lines,
renames, safe removals, reduction checks, nested relationships and transactional
rollback are preserved. Additional metrics describe changed recipe values; they
do not change matching or costing logic.

## Extending and troubleshooting

To add a module, keep its CLI, implement `run_module(RunOptions) -> ModuleResult`,
and add one `ModuleSpec`. Put its dependencies and order in the registry. Optional
`Report` objects declare their own title, columns, rows, empty message and priority;
the runner requires no module-specific rendering changes. Empty or unavailable reports are omitted; module failures and dependency reasons
remain visible. Disable through
`enabled=False` or remove the spec; unrelated modules continue, dependent modules
skip explicitly. The optional budget adapter calls the existing V2 CLI path only;
no legacy V1 budget behavior was changed.

For a missed item, inspect both review CSVs, imported R365 Category 2/active status,
Toast catalog freshness, concept/restaurant links, source exclusions and ambiguity
statuses. Refresh upstream configuration ingestion for new unsold Toast items;
this repository does not take ownership of that ingestion. Redownload complete
R365 exports after fixing Category 2, then rerun the menu-only import/mapping pair.
For query failures, check SELECT access to the verified source columns and run the
standalone preview with temporary report paths:

```sh
.venv/bin/python -m src.menu-mapping --dry-run \
  --report /tmp/v2-mapping-review.csv --items-report /tmp/v2-menu-setup.csv
```

The paired manual database migrations are required before deploying this version.
See [deployment and verification](weekly-recipe-costs.md#database-deployment).
Tests use the project virtual environment and disposable PostgreSQL Unix sockets;
never point acceptance tests at production. See the repeatable-cost validation report
for executed tests and unrelated broad-suite failures.

## Optional execution monitoring

Set `DATAMART_MAINTENANCE_MONITORING=1` for persistent manual runner/job metadata
using the existing V2 database configuration and a separate connection. It is
disabled by default and independent of ingestion's `ETL_MONITORING`. Dry runs,
schema validation, help/list and invalid selections are not monitored. Monitoring
failures cannot change maintenance results or return codes. See
[manual monitoring activation, outcomes and limitations](manual-maintenance-monitoring.md)
and the [read-only verification queries](sql/manual-maintenance-monitoring.sql).

## Repeatable weekly costing update

The default execution order is:
Recipe CSV Update → Menu CSV Update → Inventory Template CSV Update → Menu Mapping →
Reporting Refresh → Weekly Recipe Costs → Recipe Audit. Weekly calculations include
recipe changes imported in this execution. Each module retains its independent
transaction; failed recipe/menu/mapping prerequisites block refresh and therefore
costs. Independent modules continue, and dependency reasons remain visible.

Both the daily runner and standalone weekly module support `--current-week`,
`--year YYYY`, `--year YYYY --period P [P ...]`, and
`--year YYYY --period P --week W`. Default selection uses Eastern today minus three
days. Future weeks are excluded and historical weeks need no special permission flag.

`--recipe-update` imports recipes, refreshes, recalculates the selected weekly costs
and audits. `--menu-item` imports menu/POS CSVs, reports identity/name/setup findings,
and refreshes; the typo alias `--meuu-item` remains accepted. `--freeze` is deprecated:
it refreshes and recalculates weekly costs AFTER any selected imports, without freezing
anything. Combining all named flags follows recipe import → menu import → mapping →
refresh → weekly costs → audit. The standalone current-cost helper remains available
for existing callers but is no longer the named recipe-update costing step.

Successful detail blocks are quiet by default. `--verbose` displays captured module
output and full successful metrics. Progress, elapsed times, heartbeats, nonempty
findings, warnings, failures, dependency skips and the final summary remain visible.
Failures are repeated prominently immediately before the summary. CSV/ModuleResult
metrics and the existing monitoring status/timing history are retained.

See [weekly-recipe-costs.md](weekly-recipe-costs.md) for the required manual database
migration and [menu-item-mapping.md](menu-item-mapping.md) for issue #33 handling.
