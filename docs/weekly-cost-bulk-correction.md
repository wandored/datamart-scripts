# Weekly cost correction publication incident

The company-average pricing calculation is unchanged. The old correction
publisher sent all changed records as one JSON SQL parameter, expanded that JSON
for every row in the snapshot trigger, and issued an UPDATE per record. PostgreSQL
could log the entire statement repeatedly and spill temporary files. The
incremental migration stages changed rows once, creates a unique indexed
authorization table, writes the append-only audit once, and updates each of the
three snapshot tables with one set-based statement. The protection trigger still
checks each old/new row against the indexed authorization and the current audit
transaction. It retains the original-run and six-day deadline checks. No direct
UPDATE grant, trigger disablement, global memory change, or logging change is
required. The command prints comparison and publication times, affected-row
counts, and per-stage publication times.

Only changed records are staged or included in the optional dry-run report.
The ordinary preview prints at most ten sample records; use `--changes-report`
for a full JSON Lines review. This reduces client memory and keeps the audit
payload out of SQL statements in PostgreSQL logs.

## Production deployment

These steps are for the database owner and operator. They are **not** run by
development. Deploy the application revision containing this change before the
retry. The company-average schema and contract migrations must **already** be
applied; do not rerun them or any earlier migration. Confirm free disk space for
PostgreSQL temporary files, WAL, and the audit row before proceeding. Use the
existing DataMart-V2 `service=datamart_v2` connection and configuration.

```sh
git fetch origin
git switch feature/company-average-ingredient-cost
git pull --ff-only origin feature/company-average-ingredient-cost
psql 'service=datamart_v2' -X -v ON_ERROR_STOP=1 -f docs/sql/weekly-cost-bulk-correction-validation.sql
umask 077
psql 'service=datamart_v2' -X -A -t -v ON_ERROR_STOP=1 -c "SELECT pg_get_functiondef(p.oid) FROM pg_proc p WHERE p.oid IN ('reporting.publish_weekly_correction(uuid,uuid,text,jsonb)'::regprocedure, 'reporting.protect_weekly_cost_snapshot()'::regprocedure) ORDER BY p.proname" > /tmp/weekly-cost-correction-functions-before.sql
psql 'service=datamart_v2' -X -v ON_ERROR_STOP=1 -f db_utils/schema/reporting_weekly_cost_bulk_correction_migration.sql
psql 'service=datamart_v2' -X -v ON_ERROR_STOP=1 -f docs/sql/weekly-cost-bulk-correction-validation.sql
```

The migration is one transaction, replaces only two functions, and preserves
their signatures and existing grants. Its `lock_timeout` is five seconds; if it
cannot obtain the required lock, it rolls back. Keep the saved function definitions
for emergency rollback. Do not retry the old publisher after rollback.

## Safe week 416 retry

First inspect the read-only validation output. Confirm week 415 has no correction
and week 416 has no successfully published correction from the failed attempts.
Compare week 415's run ID, source revision, and correction count before and after
the retry; all three must remain unchanged. The protection triggers should report
`tgenabled = O` before and after deployment.
If week 416 already has a correction, reconcile its audit and effective snapshot
before any new attempt. Confirm the deadline query still returns `true`. Week 416
ends 2026-12-15 and its existing correction window closes at midnight New York
time on 2026-12-22. The command and database both enforce this window.

```sh
.venv/bin/python -m src.update_weekly_recipe_costs --correct --year 2026 --period 13 --week 2 --dry-run --statement-timeout-seconds 1800 --changes-report /tmp/week-416-correction-review.jsonl
.venv/bin/python -m src.update_weekly_recipe_costs --correct --year 2026 --period 13 --week 2 --reason 'Apply reviewed company-average ingredient fallback for week 416' --statement-timeout-seconds 1800
psql 'service=datamart_v2' -X -v ON_ERROR_STOP=1 -f docs/sql/weekly-cost-bulk-correction-validation.sql
psql 'service=datamart_v2' -X -v ON_ERROR_STOP=1 -f docs/sql/company-average-post-deployment.sql
```

Review the JSON Lines report and summary before issuing the publication command.
The retry recomputes against the current source data; its changed-row count may
differ from an earlier preview. If the deadline has passed, or the correction
already exists, stop. Do not extend the window or bypass the trigger. Week 415
is outside its window and must remain untouched.

## Rollback

If the new function definitions cause a problem before publication, stop the
retry and restore the saved definitions as the database owner:

```sh
psql 'service=datamart_v2' -X -v ON_ERROR_STOP=1 -1 -f /tmp/weekly-cost-correction-functions-before.sql
```

The old publisher caused the incident, so do **not** use it for another bulk
correction. Revert the application to its preceding revision only after stopping
correction attempts. If the new publication committed, its audit and snapshot
changes are intentional, append-only historical records; restoring function
definitions does not undo them. A failed publication rolls back its audit and
updates atomically. Do not delete audit rows or manually update snapshots.

## Isolated performance check

`tests/test_weekly_cost_bulk_correction.py` is opt-in and runs only against a
disposable PostgreSQL instance. It changes 20,000 historical invoice prices,
runs the real correction comparison, and publishes the resulting corrections,
checks the complete audit and effective prices, then verifies an invalid retry
rolls back. It reports comparison time, publication time, PostgreSQL temporary
bytes, staged table sizes, backend memory high-water mark, and server log growth.
The isolated session uses the incident's logging thresholds; production settings
are not changed.

The disposable PostgreSQL 18.7 run with 20,000 changed records completed the real
comparison in **21.576 s** and publication in **3.684 s**. PostgreSQL reported
**1,409,024 temporary bytes**, the log grew **16,342 bytes**, and the backend
memory high-water mark was **420,192 KiB**. The two staged relations occupied
**85,925,888 bytes**. The audit contained exactly 20,000 records; all effective
ingredient costs matched the proposed values; an invalid retry left the audit
count unchanged. These are local measurements, not production guarantees.
