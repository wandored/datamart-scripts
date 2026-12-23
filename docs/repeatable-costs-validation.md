# Repeatable costing and menu review — validation

Implemented on `fix/repeatable-weekly-costs-menu-review`, based on main `64bcd14`.
AGENTS.md and GitHub issue #33 were reviewed before editing. Main was synchronized
with origin. Validation did not modify production databases.

## Results (2026-12-23)

| Validation | Result |
| --- | --- |
| Relevant weekly, fallback, menu, daily workflow, console and monitoring-unit suite | 361 tests passed |
| Monitoring PostgreSQL acceptance | 7 tests passed |
| Existing active-menu migration/reactivation/rollback acceptance | 1 test passed |
| Complete offline suite | 800 tests; 270 opt-in skips; 3 pre-existing errors |
| Clean-main offline baseline | 598 tests; 83 opt-in skips; the same 3 errors |
| Python compilation and `git diff --check` | Passed |
| Runner module listing / standalone weekly CLI help | Passed |
| Menu-CSV-only runner dry run using available exports | Passed; quiet success, no DB connection |

The three unrelated errors are the empty bonus-card redemption export and budget
CSV/XLSX dtype conversion. They reproduce on a clean archive of main using the same
project environment. Those application paths were left unchanged. The complete
offline suite blocks external HTTP/database access and substitutes synthetic config.
Opt-in skips in that suite are expected; relevant PostgreSQL tests were run separately.

The integration suite covers repeated publication, concurrent serialization, preserved
old results on failed calculation and on failure after the current-run switch, source
freshness, current/historical price boundaries including company-average donors,
recipe mathematics/conversions, retained history, and migration preservation of
extended reporting views. Fiscal selector tests cover all seven weekdays, current-week
override, fiscal years, multiple periods, five-week periods and future exclusion.

Menu tests cover R365 same-ID rename, Toast same-GUID rename, changes in both systems,
new R365 UUID after Toast rename (issue #33), new identity reusing an old name, retained
valid mappings, missing category/recipe review, inactive mappings, specialty rules,
restaurant grouping, historical-label reconciliation and initial baseline creation.
The real CSV import/mapping tests verify transaction boundaries and persisted evidence.

One intermediate integration run exhausted `/tmp` because legacy fixtures retained
all created databases. Only this task's disposable cluster was removed and rebuilt.
The affected fixtures now clean up their own test databases, and the final 361-test
run passed with bounded temporary storage. An intermediate reporting-view test also
caught PostgreSQL's omission of aliases in simple view definitions; the migration
now handles both qualified and unqualified publication predicates.

## Reproducing tests

Use the existing `.venv`. The complete offline command is:

```sh
.venv/bin/python tests/run_offline.py
.venv/bin/python -m compileall -q src tests
```

For PostgreSQL cases, initialize disposable clusters only; never provide production
credentials or connection strings. The established test conventions are:

- `WEEKLY_COST_TEST_PG_SOCKET=/tmp/weekly-cost-pg-...`, port 55449, role `weekly_test`.
- `MONITORING_TEST_PG_SOCKET=/tmp/maintenance-monitoring-...`, port 55459, role `monitoring_test`.
- `MENU_TEST_PG_SOCKET=/tmp/menu-items-pg-...`, port 55441, role `menu_test`.

The relevant suite includes `test_weekly*.py`, `test_company_average_costs.py`,
`test_repeatable_selection_output.py`, `test_menu_name_review.py`,
`test_daily_maintenance*.py`, `test_v2_menu_updates.py`, `test_menu_item*.py`,
`test_named_workflows.py`, `test_maintenance_monitoring.py`, and
`test_r365_pos_menu_csv_sync.py`. Run the monitoring and active-menu PostgreSQL modules
with their respective socket variables as well. Some test classes intentionally reuse
and inherit the shared costing acceptance cases.

## Deployment requirements and limitations

Review and manually apply these migrations to **DataMart-V2** before deploying the
changed application together with its SQL files:

1. `db_utils/schema/reporting_weekly_cost_recalculation_migration.sql`
2. `db_utils/schema/menu_name_review_migration.sql`

See [deployment, grants and reporting impacts](weekly-recipe-costs.md#database-deployment).
Read-only acceptance queries are in `docs/sql/weekly-recalculation-validation.sql`
and `docs/sql/menu-name-review-validation.sql`. The migration retains old result rows
and correction history. Direct raw-table consumers must explicitly join the current
published run; supplied reporting-view filters are migrated in place while retaining
deployed extensions. No new publication status is introduced.

Read-only live investigation confirmed the Tomahawk old/new R365 UUID conflict,
existing Toast mappings, deployed fallback fields, and available historical-name
sources. The Category 2 observed during investigation was assigned by the user after
the original failure; it does not describe the failed run's setup state. An unbounded
historical-name query timed out; the implementation uses a bounded initial-history
lookup and persistent observations. Sales labels are evidence for review, never
fabricated earlier catalog names. Production performance of the new workflow remains
to be checked after the reviewed migration; production recalculation was not run.

## Category 2 console follow-up

The missing-setup list now excludes categorized items, including Abacus XXIV Cabernet,
regardless of recipe/POS diagnostics. Name-matched replacement UUIDs missing Category 2
remain visible despite saved mapping conflicts. Other diagnostics stay in CSV;
evidenced renames retain a separate console section.

Validation: 65 focused menu/daily/console tests passed, including disposable PostgreSQL
import and reconciliation tests. After adding an end-to-end mocked Abacus console/CSV
regression, all 12 menu-update tests passed (66 distinct tests across these runs).
Python compilation and git diff whitespace checks passed. No production changes and
no additional migration are required for this console correction.

## CSV-only name evidence follow-up

Name-change findings are now omitted from standard output in both the CSV importer
and mapping command. Evidence remains in the actions CSV and import monitoring
metrics. This supersedes the separate name-change console section described above.
The missing Category 2 list is unchanged. All 54 focused offline regressions passed,
including an Open Food historical-label CSV/console check. PostgreSQL tests were not
rerun for this presentation-only change; no schema or production changes were made.
