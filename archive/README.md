# Archived legacy schema writers

On 2026-12-08 the user authorized archival of all test ingestion writers to the
legacy DataMart `toast` and `r365` schemas, now superseded by datamart-ingestion.
The exact 36 Python files are recorded in
[the migration tracker](../docs/script-migration-tracker.md).

Original relative paths are preserved under this directory. This includes
`src/r365-api-update.py`, `src/toast-api-update.py`, the dedicated R365 sync
modules, and the dedicated Toast sync modules. Internal imports and retained
regression tests now use the `archive.src` namespace. These are historical
implementations, excluded from active update runners; do not use them for
ongoing ingestion. No database objects or data were changed by archival.

Active dependencies retained outside the archive:

- `src/r365_sync/writing.py`: generic upsert helper used by V2 recipe/menu imports.
- `src/toast_sync/locations.py`: read-only restaurant scope used by reports.
- `db_utils/toast_utils.py`: API client and read-only employee fetch used by reports.

Legacy public-schema writers and the `src.run_all_updates` runner remain active.
Explicit DataMart-V2 writers, core/reporting writers, read-only reports, shared
API clients, CSV validators, and SQL definitions remain outside this archive.
Future archival requires explicit user authorization by name or category.

On 2026-12-10 the user also authorized archival of `src/menu-item-mapping.py`
after consolidating its discovery workflow into `src/menu-item-map.py` and the
V2 wrapper `src/menu-mapping.py`. The active commands review imported R365 menu
fields for missing recipe/category setup and retain the specialty/modifier
exclusions. The historical API scan is preserved under `archive/src/`;
its regression tests now import that archived module.

On 2026-12-11 the user authorized archival of the legacy mapping command
`src/menu-item-map.py`, now preserved at `archive/src/menu-item-map.py`.
Shared matching and reporting functions live in `src/menu_item_matching.py`;
the active V2 command does not import archived code. Use `src.run_v2_updates`
to import CSVs, insert new V2 mappings, and print items missing category 2.
