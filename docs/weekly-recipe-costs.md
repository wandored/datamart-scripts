# Repeatable weekly recipe costs

The costing method is **current recipe composition at historical ingredient prices**.
Any started fiscal week may be recalculated, including previously published weeks.
Current recipes, ingredients, yields and menu assignments are used; the business
creates new recipe IDs for major composition changes. A historical calculation is
not a reconstruction of historical recipe composition.

## Selection and prices

The default target date is the current `America/New_York` date minus three calendar
days. Resolve that date through `core.calendar`, never by constructing fiscal periods:

| Execution day | Default fiscal week |
| --- | --- |
| Wednesday, Thursday, Friday | Previous week |
| Saturday, Sunday, Monday, Tuesday | Current week |

`--current-week` selects today's fiscal week. Fiscal weeks are Wednesday–Tuesday;
the complete authoritative calendar definition is required even for an in-progress
week. Five-week periods and fiscal-year transitions follow the calendar.

```bash
.venv/bin/python -m src.update_weekly_recipe_costs
.venv/bin/python -m src.update_weekly_recipe_costs --current-week
.venv/bin/python -m src.update_weekly_recipe_costs --year 2026
.venv/bin/python -m src.update_weekly_recipe_costs --year 2026 --period 11 12 13
.venv/bin/python -m src.update_weekly_recipe_costs --year 2026 --period 13 --week 1
.venv/bin/python -m src.update_weekly_recipe_costs --year 2026 --period 13 --week 1 --dry-run
```

The same selectors are accepted by `src.run_v2_updates`. Future weeks are excluded
from year/period selections. A selection containing only future weeks fails clearly.
`--week` requires a year and exactly one period. `--current-week` cannot be combined
with explicit fiscal selectors. Restaurant-only calculation remains a read-only
`--restaurant-id ID --dry-run` diagnostic, preventing partial company publication.

Every price source uses `min(today_eastern, fiscal_week_end)`, recorded as
`weekly_cost_runs.price_cutoff`. Invoice prices retain same-day quantity weighting;
latest eligible local inventory wins a same-day tie with an invoice. Invalid inventory
observations remain excluded. Missing local prices may use the existing company
average: the equally weighted mean of one independently selected valid local price
per eligible active restaurant, for the identical ingredient UUID and UofM UUID.
Donors obey the same cutoff. Fallback results never become donors. Local prices always
win over fallback, and fallback cannot repair invalid recipe quantities/conversions.
Fallback donor count, min/max prices and date range, plus `contains_estimated_prices`,
remain available. Recipe costing arithmetic and unit conversions are unchanged.

The company-average SQL was carried forward from the existing
`feature/company-average-ingredient-cost` branch: those fields were already deployed
to DataMart-V2 but were absent from `main` when this work began.

## Publication contract

Each attempt gets a new run UUID. Result tables retain rows by run UUID; completed
result rows remain immutable. Successful runs retain `execution_status='PUBLISHED'`.
Exactly one successful run per fiscal year/period/week has `is_current=true`, enforced
by a unique partial index. This is the authoritative reporting version; prior
successful executions and failed executions remain available for audit.

The existing advisory transaction lock serializes publication and reporting refresh.
Source fingerprint/revision/freshness validation remains mandatory. New rows are
staged and validated, then published in foreign-key order. Only after those inserts
succeed does the transaction switch the current publication. Failure rolls back the
savepoint, keeps the prior current publication and its rows, and records a failed
calculation attempt. A process interruption rolls back its transaction. Validation
failures before a calculation run is created remain visible in the runner's execution
history. Fiscal ranges commit independently by week; an earlier successful week is
not rolled back because a later week fails.

`CURRENT_RECIPE_HISTORICAL_PRICES` is now the normal snapshot basis.
`composition_verified=false` means historical composition is not asserted; it does
not mean current-source provenance validation was bypassed. Legacy frozen results
retain their original metadata until superseded. Existing estimate indicators remain
compatible with downstream reports.

## Deprecated interfaces

`--backfill` is a no-op. `--correct` now requests the same complete recalculation as
normal execution; it no longer patches prices in place. `--reason` is accepted but
is not required or stored as a correction reason. These flags print a deprecation
warning. No weekday publication restriction, six-day window, recipe-change cutoff,
refresh-date cutoff, or published-week skip remains in the active Python path.

The old `db_utils/weekly_costs/correct.sql` and correction acceptance SQL are retained
as legacy reference files and are not called. The replacement database trigger
rejects mutation of completed results. `check_weekly_correction_window` becomes a
retired-interface error, disabling legacy correction publishers without deleting
correction audit history. Do not reapply either older weekly migration after the new
migration. No scripts have been archived as part of this change.

## Database deployment

No production database changes are performed by the application or by this work.
Review and apply manually as the DataMart-V2 schema owner, with manual maintenance
paused:

1. Review `db_utils/schema/reporting_weekly_cost_recalculation_migration.sql` against
   the installed schema. It requires the original weekly schema; the correction
   migration is optional. It retains existing rows, adds missing fallback columns,
   changes result uniqueness to include run UUID, and adds `is_current`/`price_cutoff`.
   Existing current-cost tables receive missing fallback columns if present.
2. Apply that migration in its single transaction. It takes the existing advisory
   lock. Directly dependent reporting views are recreated with their existing column
   order and extensions, changing the `PUBLISHED` filter to also require `is_current`.
   This avoids replacing deployed Cost of Goods/fallback contracts with older
   repository definitions. Inspect the affected view definitions in validation.
3. Apply `db_utils/schema/menu_name_review_migration.sql` and grant the existing V2
   runtime role SELECT/INSERT/UPDATE on `core.menu_name_observations`, SELECT/INSERT
   on `core.menu_name_changes`, and USAGE/SELECT on its identity sequence. Existing
   weekly SELECT/INSERT and run UPDATE grants remain sufficient; no result-table
   DELETE or UPDATE grants are required. The supersede helper is security invoker.
4. Deploy the Python/SQL changes together. Use `/etc/datamart-scripts/datamart_config.json`
   through `load_database_parameters`; there is no legacy-credential fallback.
5. Run `docs/sql/weekly-recalculation-validation.sql` and
   `docs/sql/menu-name-review-validation.sql` (read-only). Run the daily runner with
   `--dry-run`, then perform the normal manual update after reviewing its inputs.
   Recalculate an already-published historical week twice and verify one current run,
   two additional successful history entries, unchanged sales totals and expected
   cost changes. The automated failure/concurrency tests run only in disposable DBs.

Do not deploy the old application over this schema: it assumes publication is unique
across all execution history. If application rollback is required, pause weekly
writes and review a forward repair; never delete execution history to recreate the
old constraints.

## Reporting impact

Menu Engineering's recipe/ingredient history views and daily sales join must filter
`is_current`. Cost of Goods views that directly read runs receive the same filter;
views reading Menu Engineering inherit it. This prevents duplicate sales/costs after
recalculation. Run-ID joins preserve matching ingredients, recipes and assignments.
Reporting consumers that query raw weekly tables must join runs and select current
publications explicitly; querying raw rows is now an execution-history operation.

System Status continues to use the existing maintenance run/job monitoring contract.
Monitoring history is not deleted or reset. Weekly costs now execute after reporting
refresh; repeated successful runs are normal successes rather than `ALREADY_PUBLISHED`
or weekday-ineligible skips. The runner preserves ModuleResult metrics, CSV details,
monitoring transitions, heartbeats and failure classifications. Monitoring currently
stores status/timing/classification, not arbitrary ModuleResult payloads; that existing
privacy contract is unchanged.
