# Manual budget imports

`src/budget-update.py` supports legacy V1 and DataMart V2. No database schema
changes, scheduling, deletion, or full refresh are performed. Budgets absent from
an export remain untouched. Download exports manually before each import.

## Configuration and destinations

V1 remains the default (`--target v1`), using the legacy `DatabaseConnection()`
configuration. It writes `public.budgets`, maps names to
`public.restaurants.locationid` (retaining the legacy `email IS NOT NULL` scope),
and validates GL numbers against `public.glaccount.glaccountnumber`.

V2 requires `--target v2`. It uses
`db_utils.v2_config.load_database_parameters()` and passes those parameters
explicitly to `DatabaseConnection`. The existing JSON configuration at
`/etc/datamart-scripts/datamart_config.json` must contain nonblank string settings
`HOST_SERVER`, `PSYCOPG2_DATABASE`, `PSYCOPG2_USER`, and `PSYCOPG2_PASS` pointing to
DataMart-V2. There is no fallback to V1 credentials. Keep credentials outside the
repository and do not include them in command output or test fixtures.

V2 writes `core.budgets`, resolves exact restaurant names against
`core.restaurants.name`, uses `core.restaurants.id` as `restaurant_id`, and checks
GL numbers against `core.gl_accounts.gl_number`. This matches the V2 budget
foreign keys. Each name must resolve to exactly one non-null ID; no fuzzy matching
or automatic restaurant creation is performed.

## Export formats and review

CSV exports require `Location`, `glaccountnumber`, `Account`, and `Period 01`
through `Period 13`. Excel `.xlsx` exports use the active worksheet's B2 location,
headers on row 3, and `Account` formatted as `GL number - Account name`. Account
names may contain additional ` - ` separators. Excel numeric GL cells cannot
recover leading zeroes absent from the source; retain GL identifiers as text in
exports. Excel formulas require cached numeric results.

The selected fiscal year labels all 13 periods, overriding any export year field
as in the original script. Supply `--year` or answer the existing prompt. Choose
the correct export folder and year together. Only the 13 explicit period columns
are expanded; other report metadata is ignored.

Start with local validation, which opens no database connection:

```bash
.venv/bin/python -m src.budget-update --target v2 --format csv --year 2026 --dry-run
.venv/bin/python -m src.budget-update --target v2 --format xlsx --year 2026 --dry-run
```

Defaults are `--format xlsx`, `--folder ./downloads/budgets`, and `--output ./output`.
All files of the selected extension in the folder are combined. An empty folder,
missing required columns, or an empty import fails. The consolidated
`output/2026budgets.csv` contains `name,gl_number,account_name,year,period,amount`.
It is retained even when row validation fails; structural errors can prevent
consolidation. Inspect it and correct restaurant names or source data as needed.
Re-running consolidation overwrites that year's review CSV. To use an edited
review CSV without rebuilding it:

```bash
.venv/bin/python -m src.budget-update --target v2 --year 2026 --consolidated-csv output/2026budgets.csv --dry-run
```

After review, run the same command without `--dry-run` to import. V1 uses the same
formats and options with `--target v1`. No import runs automatically during tests.

The manual V2 runner registers Excel budgets as an opt-in step:
`.venv/bin/python -m src.run_v2_updates --budget-year 2026`.
Add `--dry-run` for validation. Without `--budget-year`, its existing recipe,
menu and mapping steps still run. Reporting materialized views refresh after the
optional budget import succeeds, followed by a read-only recipe exception audit.
For CSV budgets or an edited review CSV,
use the standalone budget command above. No schedule is configured.

## Validation and transaction behavior

Identifiers remain strings, including leading zeroes and literal `NA`. Blank or
null names, account names, and GL identifiers fail validation. Years must be
four-digit integers matching the selected fiscal year; periods must be integers
1–13. Amounts must be finite decimal numbers. Comma thousands separators and
parenthesized negative amounts are accepted. Blank cells, `NaN`, infinity,
currency symbols, and unparseable amounts are rejected, never converted to zero.
Use explicit `0` for a zero budget. Duplicate keys reject every member of the
duplicate group, including duplicates across files or after name resolution.

Local dry runs cannot validate live references or classify database changes.
Imports validate all restaurant/GL references before staging any records. A
transaction-local temporary staging table and the upsert share one connection and
transaction. V2 conflicts on `(restaurant_id, gl_number, account_name, year,
period)`; V1 uses `location` instead. Conflicts update only changed amounts.
Unchanged values cause no update. No permanent staging objects are created.

The importer takes a `SHARE ROW EXCLUSIVE` lock on budgets before comparing and
writing, so concurrent budget writes wait and counts remain consistent. Run when
this brief table-level write lock is acceptable. Foreign keys and database
constraints remain authoritative. Any validation or SQL failure rolls back the
entire transaction; there is no partial success or swallowed database error.

A successful, committed import prints inserted, updated, unchanged and rejected
counts (rejected is zero on success). Validation failures print zero committed
counts and the number of identified invalid long-format records. Other otherwise
valid records are withheld when the batch fails. Structural failures have no
record count and report rejected=0. Connection/SQL failures report failure rather
than misleading success counts. Error messages omit connection details.

## Safe verification

Run file validation and unit tests without database credentials:

```bash
.venv/bin/python -m unittest discover -s tests -p test_budget_update.py -v
.venv/bin/python -m compileall -q src/budget-update.py
```

The PostgreSQL integration test is skipped unless `BUDGET_TEST_DSN` is explicitly
set to an **empty disposable database**, with permission to create test tables in
`core` and `public`. Never set it to a production or existing application database.
It verifies both V1 and V2 inserts, changed/unchanged amounts, string GL keys,
invalid mappings/references and rollback after a SQL error. Discard that test
database afterward; the test deliberately does not issue destructive cleanup SQL.
