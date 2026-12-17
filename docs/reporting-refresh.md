# DataMart-V2 reporting refresh

`src.run_v2_updates` is the authoritative entry point for manual and CSV-based V2
updates. It runs recipe imports, menu/POS imports, menu mappings, optional budgets
(`--budget-year YEAR`), then `src.refresh_reporting` and the read-only
[`src.audit_recipes`](recipe-audit.md) exactly once each. Failed or unselected required recipe/menu/mapping/budget steps prevent refresh;
weekly costing failure does not. A failed refresh of either view makes the runner return
nonzero and prevents the audit.
Menu mapping findings remain available independently; see [daily utility](daily-manual-updates.md). No ingestion schedules are modified.

Recursive recipe components are materialized in `r365.mv_recipe_components` so
reporting queries can read the expanded components without repeating recursive
recipe traversal. Refreshing after successful manual imports makes that stored
result reflect the updated source data. Aggregated recipe quantities in
`r365.mv_recipe_item_quantities` depend on the materialized components and must
refresh second. The audit runs only after both refreshes commit successfully.

With the project virtual environment active, refresh independently with:

```sh
python -m src.refresh_reporting
```

Display the planned operations without credentials or a database connection:

```sh
python -m src.refresh_reporting --dry-run
```

Use `.venv/bin/python` instead of `python` when the environment is not active.
The normal operations, in order, are:

```sql
REFRESH MATERIALIZED VIEW r365.mv_recipe_components;
ANALYZE r365.mv_recipe_components;
SELECT COUNT(*) AS row_count FROM r365.mv_recipe_components;
REFRESH MATERIALIZED VIEW r365.mv_recipe_item_quantities;
ANALYZE r365.mv_recipe_item_quantities;
SELECT COUNT(*) AS row_count FROM r365.mv_recipe_item_quantities;
```

The explicit ordered `MATERIALIZED_VIEWS` tuple in `src/refresh_reporting.py`
contains schema/name pairs. Append future materialized views in dependency order
as CADashboard V2 reporting contracts are developed. Each view is refreshed,
analyzed, and counted before proceeding to the next. Identifiers are quoted with
`psycopg2.sql.Identifier`.

Only `/etc/datamart-scripts/datamart_config.json` supplies database parameters,
through `load_database_parameters` and an explicit `DatabaseConnection` argument.
There is no V1 credential fallback. Both existing materialized views and appropriate
refresh, analyze, and SELECT permissions are required. This command creates no
database objects. Standard refresh can block readers; concurrent refresh is not
used because its required unique index has not been established.

INFO logs record each view's refresh start and, after the transaction commits,
completion with elapsed seconds and resulting row count. Elapsed time includes
refresh, analyze, and count for that view. All views share a transaction; errors
propagate from the reusable function and roll back its work. The CLI logs the
failure type and SQLSTATE without exposing raw driver messages, and returns 1.
Earlier imports commit independently and remain committed if refresh fails.
After correcting a refresh failure, the standalone command can be retried, then
the independent audit can read the refreshed data. The runner skips audit when
refresh fails. Audit configuration exceptions are advisory; database execution
errors return nonzero.

Runner `--dry-run` forwards to every module. Menu CSV validation and reporting refresh
are offline; recipe reconciliation and mapping read V2 in read-only transactions and
write local review files. No database refresh or analyze runs in dry-run mode.

The UUID-based [recipe ingredient view migration](recipe-snapshot-sync.md) preserves
the recursive calculation and purchasing conversion logic. It refreshes the
component materialized view after replacing the ingredient relationship joins.
After that migration, run `python -m src.refresh_reporting` to refresh both views
in dependency order before running the independent audit.
