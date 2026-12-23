# B.6.19 — Manual maintenance execution monitoring

Monitoring is opt-in and applies only to `src.run_v2_updates`. It adds execution
metadata to the existing PostgreSQL monitoring contract; it does not change
maintenance results, costing, CSV rules, dependencies, reporting, or schedules.
Standalone modules and legacy V1 utilities remain independent and unmonitored.

## Workstation activation and rollback

Use the existing project `.venv` and secure
`/etc/datamart-scripts/datamart_config.json`. The confirmed manual target is
`datamart`, with login/effective role `wandored`; these values are supplied by the
existing V2 loader, not hardcoded or replaced by new credentials. Monitoring
uses the same configured target as V2 maintenance, on its own connection.

For an operator-approved maintenance run on a Linux workstation:

```sh
DATAMART_MAINTENANCE_MONITORING=1 .venv/bin/python -m src.run_v2_updates --menu-item
```

This command performs real maintenance. Only run it when the ordinary workflow
is intended. To opt in for the current terminal session, use
`export DATAMART_MAINTENANCE_MONITORING=1`. No shell profile modification or
systemd installation is needed or performed. Only the exact value `1` enables
monitoring. The ingestion application's `ETL_MONITORING` flag has no effect here.

Rollback is independent: `unset DATAMART_MAINTENANCE_MONITORING`, or prefix the
next command with `DATAMART_MAINTENANCE_MONITORING=0`. Maintenance then behaves as
before, without monitoring configuration reads or connections. Existing records
remain untouched. Changing another shell's environment does not disable an
already-running invocation.

`--help`, `--list-modules`, `--validate-schema`, `--dry-run`, invalid arguments,
invalid selections and empty selections create no monitoring connections or
records. Existing dry-run/schema-validation module behavior is retained; those
modules may still perform their previously documented read-only database work.
Do not use a preview as evidence that monitoring writes or permissions work.

## Architecture and lifecycle

`src/maintenance_monitoring.py` owns the separate connection and parameterized,
schema-qualified statements. It uses `load_database_parameters()` and explicit
`DatabaseConnection(connection_parameters=...)`; there is no legacy fallback,
new credential source, or dependency on datamart-ingestion.

Each monitored invocation generates one Python UUID and records:

- `runner='datamart-scripts'`
- `schedule_name='manual-maintenance'`
- `trigger_kind='manual'`
- timezone-aware UTC `requested_at`, captured during protected monitoring
  initialization after argument validation and final workflow selection
- `expected_jobs=len(resolved_modules)`, never an estimate or zero

The final registry/workflow order determines 1-based job positions and canonical
`ModuleSpec.identifier` names. Explicit exclusions have no records. Selected
jobs blocked by dependencies or skipped by their module do have records. Named
workflows use their resolved specs. Repeatable weekly costing follows selected
source imports and reporting refresh.

Before attempting the existing nonblocking file lock, one waiting parent and all
pending jobs are inserted in a single transaction. Lock rejection skips those
jobs with `LOCK_UNAVAILABLE` and fails the parent without setting its start time.
The existing rejection message and exit code 1 remain unchanged.

After the lock is acquired, the parent becomes running. Eligible jobs become
running immediately before execution. Each start and completion commits
immediately; no monitoring transaction remains open during module work. Parent
completion occurs after the maintenance report and freeze-specific exit decision.
Parent success means the runner returned 0, including legitimate optional skips
and warnings. Errors/dependency failures and a skipped `--freeze` return 1 and
produce a failed parent. Console durations, heartbeats, verbose logs, metrics,
warnings, errors and findings remain unchanged.

Every INSERT/UPDATE must affect exactly one row. UPDATE predicates include the
expected previous status. Timestamps are UTC and clamped against the preceding
transition if the system clock moves backward. This preserves chronology but is
not a substitute for host clock synchronization.

## Outcome mapping

`ModuleResult.outcome_code` is an optional, backward-compatible controlled marker.
Classification never parses human-readable messages. Only allowlisted values
are persisted; names come from the resolved spec, not a module's arbitrary output.

| Existing outcome | Monitoring status | error_code |
| --- | --- | --- |
| SUCCESS | success | NULL |
| WARNING | success | MODULE_WARNING |
| FAILED | failed | MODULE_FAILED |
| Dependency-blocked SKIPPED | skipped | DEPENDENCY_BLOCKED |
| Missing optional template CSV | skipped | OPTIONAL_INPUT_MISSING |
| Ineligible weekly publication | skipped | NOT_ELIGIBLE |
| Structured already-published result | success | ALREADY_PUBLISHED |
| Structured no-work result | success | NO_CHANGE |
| Other nonfatal SKIPPED | skipped | MODULE_SKIPPED |
| Active job interrupted | interrupted | INTERRUPTED |
| Pending jobs after interruption | skipped | INTERRUPTED |
| Active job after fatal runner error | failed | MODULE_FAILED |
| Pending jobs after fatal runner error | skipped | MODULE_FAILED |
| Pending jobs after lock rejection | skipped | LOCK_UNAVAILABLE |

A specific `ALREADY_PUBLISHED` or `NO_CHANGE` marker takes precedence over the
generic warning marker for a successful job; the original console warning is
still displayed. If a module returns one of those markers with SKIPPED, the job
remains skipped. No skip is converted into executed work for monitoring purposes.

If a module returns SKIPPED after starting, its final UPDATE clears `started_at`
to NULL and sets `finished_at`, as required by the deployed constraint. The actual
elapsed duration remains in console output; it is not stored in a new column.

## Permissions, bounds and failure isolation

The configured database identity needs CONNECT to the target, USAGE on
`monitoring`, INSERT and UPDATE on `monitoring.etl_runs` and
`monitoring.etl_job_runs`, and SELECT on columns used by UPDATE predicates and
expressions. Operators running the verification queries need SELECT on both
tables. UUIDs are generated in Python, so no sequence permissions are needed.
Existing RLS, triggers or additional policies must permit the transitions. The
reported schema USAGE check alone does not prove INSERT/UPDATE rights. This
implementation neither changes grants nor creates or alters tables or views.

Monitoring uses a 5-second connection timeout, 5-second statement timeout,
1-second lock timeout and 5-second idle-in-transaction timeout. These settings
apply only to the monitoring connection. Modules retain their own connections,
transactions and timeouts. Network/OS failures and uninterruptible I/O can still
limit best-effort cleanup; this is not a guaranteed process-level wall-clock bound.

UUID creation, timestamp generation, outcome classification and lifecycle state
updates are inside the monitoring-only failure boundary, not just the SQL calls.
Disabled monitoring returns before those operations; it creates no UUID, reads
no monitoring timestamp and does not inspect module outcomes. Cleanup still
releases already-open monitoring resources and restores its own signal handler
if monitoring was disabled during an invocation. Maintenance work is never
executed inside this exception-isolation boundary, and `KeyboardInterrupt`,
`SystemExit` and SIGTERM are not swallowed as ordinary monitoring errors.

On ordinary initialization, classification, timestamp, configuration, connection,
INSERT, UPDATE, row-count or COMMIT failure,
monitoring rolls back where possible, closes its resources, emits one sanitized
warning with the run UUID (or `unavailable` if UUID generation failed) and a fixed
stage name, and disables further writes for
that invocation. It does not reconnect or retry. Maintenance execution, reporting,
ordering, dependency decisions and return codes are unaffected. No parent success
is written after a lost transition. A failed COMMIT can have an uncertain outcome;
the stored history may be absent or remain open and must not be treated as proof
of maintenance failure or success.

Only execution metadata and controlled codes are stored. CSV contents/paths,
credentials, source entities, metrics, findings, raw logs, SQL and raw exception
messages are not stored or printed by monitoring diagnostics.

## Interruption and reporting limitations

The existing module-loop KeyboardInterrupt path still returns 130. Catchable
interruptions mark the active job interrupted, pending jobs skipped and the parent
interrupted, preserving completed jobs. KeyboardInterrupt outside that existing
handler retains its original propagation. Catchable fatal errors receive analogous
failed cleanup and then propagate unchanged. Lock/file cleanup remains intact.

When running in the main thread with the default SIGTERM handler, monitoring
installs a temporary handler to unwind Python cleanup and attempt bounded metadata
updates, then restores and re-delivers SIGTERM. The process still terminates by
SIGTERM (shell status normally 143), rather than converting it to exit 130 or 0.
Custom/ignored handlers are never replaced, and worker-thread runs do not install
signal handlers. Hard crashes, SIGKILL, repeated termination signals, failures
inside cleanup or long-running extension code can leave waiting/running records.
Previous history is never automatically repaired.

The existing `monitoring.v_run_history` can classify a successful parent with
skipped jobs as **incomplete**, even when the manual runner correctly returns 0
for optional missing inputs or weekly ineligibility. That view is unchanged.
A separate PostgreSQL manual-maintenance reporting contract should distinguish
legitimate skips using the controlled codes above, retain dependency failures as
failures, and filter `runner='datamart-scripts'`. Open records may represent a live
run, a crash or lost monitoring; do not silently rewrite them based on age alone.
Legitimate manual skips must be evaluated separately from automated ETL
completeness reporting. Do not apply an automated expectation that every selected
job must succeed to an optional or ineligible manual step.

## Verification and acceptance

Read-only pgAdmin queries are in
[manual-maintenance-monitoring.sql](sql/manual-maintenance-monitoring.sql).
Every query filters the manual runner, preventing ingestion records from being
mistaken for manual maintenance. Detailed metrics remain console-only.
In pgAdmin, highlight any complete individual SELECT statement and execute it
independently; include the entire `WITH ... SELECT` block for the recent-run
module query. The SELECTs are read-only without the enclosing BEGIN/ROLLBACK.
Executing the full script instead uses an explicit read-only transaction and
ends with ROLLBACK. If only BEGIN was executed, finish that transaction with
ROLLBACK when done.

Recommended production verification sequence, performed separately by an operator:

1. Review the configured target and confirm the existing role's table permissions
   without printing credentials. Do not apply the test fixture to production.
2. Enable monitoring for the next independently authorized maintenance workflow.
   Observe the existing report and any sanitized monitoring warning.
3. Run the recent-execution and per-module read-only queries. Check exact selected
   job count/order, UTC timestamps, and parent status against the runner exit code.
4. Confirm legitimate skips have NULL job start times and controlled reason codes.
   Review warnings and open executions using the supplied queries.
5. Disable monitoring in the workstation session if desired; no deployment,
   ingestion, database writes or permission changes are part of this review.

Offline commands:

```sh
.venv/bin/python tests/run_offline.py
.venv/bin/python -m unittest discover -s tests -p test_maintenance_monitoring.py
ruff check --select E4,E7,E9,F src/maintenance_monitoring.py src/maintenance_results.py src/run_v2_updates.py src/update_inventory_templates.py src/update_weekly_recipe_costs.py tests/test_maintenance_monitoring.py tests/test_maintenance_monitoring_postgres.py tests/run_offline.py
.venv/bin/python -m compileall -q src/maintenance_monitoring.py src/maintenance_results.py src/run_v2_updates.py src/update_inventory_templates.py src/update_weekly_recipe_costs.py tests/test_maintenance_monitoring.py tests/test_maintenance_monitoring_postgres.py tests/run_offline.py
```

The full offline harness supplies synthetic configuration, blocks unmocked HTTP
and PostgreSQL calls, and disables integration-test flags. It does not read real
credentials. Existing tests are preserved. Separate PostgreSQL tests require
`MONITORING_TEST_PG_SOCKET=/tmp/maintenance-monitoring-...`, port 55459 and local
role `monitoring_test`. They create a new uniquely named disposable database and
load `tests/fixtures/maintenance_monitoring.sql`, reproducing the supplied
constraints. They never read V2 credentials or connect to production. This fixture
is test infrastructure, not a migration. Stop the disposable server after testing.

### Review validation results

Validated on `feature/manual-maintenance-monitoring` against `origin/main`
`24fefc4`, using the existing Python 3.14 virtual environment:

- Monitoring unit/runner suite: **29 tests passed**, including a real subprocess
  SIGTERM exit check, UUID/clock/classification failure isolation, disabled
  lifecycle no-ops, continued module ordering and unchanged successful/failed
  exit codes. No maintenance modules performed live work.
- Disposable PostgreSQL **18.7**: **7 tests passed**, including the exact supplied
  skipped-after-start constraint, pre-lock failure, interruption, transaction
  independence in both directions, and parsing/execution of all verification SQL.
- Full offline suite: **598 tests run, 83 skipped, 3 errors**. The same three errors
  reproduce with the same offline harness on unmodified `origin/main` (562 tests,
  76 skipped). They are existing regressions, not a passing full-suite claim:
  `test_bonus_card_redemption.test_empty_redemption_export` raises on converting
  an empty string sum to an integer; `test_budget_update.test_exports_and_offline_dry_run`
  fails its CSV and XLSX subcases when assigning integer year 2026 into a pandas
  string column. No tests or CSV/reporting rules were changed to hide these errors.
- Changed-file Ruff (`E4,E7,E9,F`), compilation and `git diff --check`: **passed**.
- Validation performed no production database access, live maintenance,
  schema/grant changes or deployment. Production table permissions and
  transitions remain for separately authorized operator verification.

## Repeatable weekly costs

Weekly costs now run after imports and reporting refresh. Previously published weeks
are recalculated normally; `ALREADY_PUBLISHED` and `NOT_ELIGIBLE` remain recognized
legacy outcome codes but are no longer emitted by the weekly module. `--freeze` is
a deprecated recalculation workflow name. Existing run/job history, failure isolation
and System Status status/timing contracts are retained. Successful console detail
blocks are hidden unless `--verbose`; monitoring transitions are unaffected.
