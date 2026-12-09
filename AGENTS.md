# datamart-scripts

This repository contains Python data integration, ETL, reporting, and analytics code primarily involving Toast, Restaurant365 (R365), PostgreSQL, pandas, and SQLAlchemy.
This repository is going to be deprecated and replaced with multiple new repositories including datamart-ingestion.

## Database migration policy

* Before creating any new database-writing script, always ask the user which
  database it should write to. The intended default is `DataMart-V2` using
  `/etc/datamart-scripts/datamart_config.json`. Always confirm the target
  with the user before creating the script.
* For DataMart-V2, use `db_utils.v2_config.load_database_parameters` and pass the result explicitly
  to `DatabaseConnection(connection_parameters=...)`. Never fall back to legacy credentials.
* Legacy writers to `toast` and `r365` were test ingestion code, superseded by
  datamart-ingestion, and are authorized for archival. Keep legacy `public`
  schema writers active until the user authorizes retiring the legacy database.
  Explicit DataMart-V2 writers remain active, including V2 `r365` imports.
* Track script reviews and conversions in `docs/script-migration-tracker.md`.
  A copied script remains active; copying does not authorize archiving.
* Move scripts into `archive/` only when the user explicitly authorizes their
  archival, either by name or by a clearly defined category such as the legacy
  `toast`/`r365` test writers. Preserve shared helpers required by active scripts.
* Register future converted manual updates in `src/run_v2_updates.py`.
  CSV downloads and the weekly update command remain manual; do not schedule them.

## Runtime and Stack

* Python 3.14
* PostgreSQL
* pandas
* SQLAlchemy
* psycopg2
* Toast APIs
* Restaurant365 APIs
* Scripts are generally executed as modules from the repository root:

  `python -m src.<module>`

Follow the existing virtual environment and project configuration rather than creating a new environment.

## Python Environment

- This project uses the `.venv` virtual environment.
- When running Python commands, tests, or project scripts, use the project's
  virtual environment.
- Prefer `.venv/bin/python` if the active interpreter is uncertain.

## General Development Rules

* Inspect existing modules and shared utilities before creating new implementations.
* Prefer extending shared database/API utilities over duplicating logic across scripts.
* Preserve existing command-line arguments unless explicitly asked to change them.
* Do not rename database columns, CLI arguments, tables, schemas, or API fields without checking their consumers.
* Keep API retrieval, transformation, and database-write concerns reasonably separated.
* Prefer explicit DataFrame transformations that make expected columns and types obvious.

## Debugging

When investigating failures:

1. Identify the actual failing data or code path.
2. Inspect upstream data before patching the failing statement.
3. Check whether empty API responses, empty DataFrames, missing columns, null values, or changed API response structures are involved.
4. Avoid fixes that merely suppress an exception while leaving invalid data downstream.

When useful, add concise diagnostic output temporarily, but remove excessive debugging output once the issue is understood.

## pandas

* Expect API responses to occasionally return no rows.
* Code should handle empty DataFrames without crashing.
* Do not assume a column exists if an empty API response can prevent it from being created.
* Drop invalid rows intentionally rather than allowing malformed records to propagate.
* Be explicit about null handling before database writes.
* Convert pandas-specific missing values such as `pd.NA` to database-compatible values when necessary.
* Avoid chained assignment.
* Avoid deprecated pandas behavior and resolve warnings when practical rather than suppressing them.

## PostgreSQL

PostgreSQL is the authoritative analytical/database layer for this project.

* Prefer parameterized SQL.
* Qualify database objects with their schema when practical.
* Use transactions for multi-step database changes.
* Roll back transactions on failure.
* Do not silently swallow database exceptions.
* Do not use `if_exists="replace"` on established production tables unless explicitly requested.
* Do not automatically drop, truncate, or recreate established tables.
* Do not execute destructive SQL without explicit instruction.
* Preserve existing primary keys, indexes, constraints, and column types unless the task specifically concerns them.

For data synchronization, prefer inserts/upserts that update existing records rather than replacing entire tables.

### R365 Data

* R365 source records generally use the R365 `id` as the primary key.
* Repeated API synchronization should update existing records and insert new records.
* Do not truncate and reload an R365 table merely because the API was queried again.
* Preserve fields supplied by the API unless there is an intentional normalization rule.

## Toast Data

* Toast identifiers such as GUIDs should remain stable identifiers where available.
* Do not assume menu-item names are globally unique.
* Be aware that the same conceptual menu item may have different names or concept prefixes across locations.
* Business-date logic may differ from ordinary midnight-to-midnight calendar dates; preserve the project's established Toast business-date handling.
* Handle locations with no sales or no returned API records without treating that condition as an application failure.

## API Code

* Reuse existing API clients and authentication handling.
* Do not print authentication headers, bearer tokens, security IDs, tenant IDs, or credentials.
* Respect API pagination.
* Do not assume a single API page contains all records.
* Preserve server-provided identifiers.
* Treat API response fields as potentially nullable unless documentation or existing validation proves otherwise.

## Database Writes

Before changing database-write behavior:

* Find existing shared database utilities.
* Determine the table's primary key or conflict key.
* Determine whether the intended operation is append, insert/update, full refresh, or snapshot.
* Do not convert an incremental table into a full-refresh table without explicit instruction.

When implementing synchronization, report useful counts when practical, including:

* rows fetched
* rows inserted
* rows updated/upserted
* rows skipped or rejected

## Schema and Reporting

The repository contains operational source data as well as company-defined reporting structures.

Do not assume API source schemas and reporting schemas serve the same purpose.

When changing a table, view, or shared field:

* Search for downstream consumers.
* Check Python code, SQL views, reports, and other references before renaming or removing it.
* Prefer backward-compatible changes where practical.

## External Effects

Routine read-only inspection and local static analysis are allowed.

Before running commands that could materially modify production data, schemas, external systems, or large datasets, describe the operation first unless the user has explicitly requested that operation.

Never execute:

* destructive SQL
* schema drops
* mass deletes
* credential changes
* production deployment actions

unless explicitly requested.

## Completion Checklist

Before considering a code change complete:

1. Review the files that were changed.
2. Run the most relevant safe verification command available.
3. Check for tracebacks, warnings, and obvious regressions.
4. Review `git diff`.
5. Confirm that unrelated code was not modified.
6. Summarize what changed and note anything that could not be verified.
