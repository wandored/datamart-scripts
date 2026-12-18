# R365 inventory template CSV synchronization

CADashboard V2 B.6.12 uses `r365.inventory_templates` as an independent expected-count reference master. The API child table `r365.inventory_count_templates` is not changed. No COGS views are introduced.

Apply `db_utils/schema/r365_inventory_templates_migration.sql` to DataMart V2 before importing. The migration checks the integer restaurant key, creates the foreign key and restaurant/active/recurrence index, and inherits ownership from `r365.inventory_counts`. Inspection of V2 confirmed integer restaurant IDs and existing R365 ownership by `wandored`. The migration intentionally fails if the target table already exists; it does not replace existing data.

Place the downloaded export at `downloads/InventoryCountTemplates.csv`. Use the existing `.venv` and explicit V2 configuration at `/etc/datamart-scripts/datamart_config.json`. There is no legacy credential fallback.

## Source timestamps

The inspected export includes `Created On` and `Modified On` in `MM/DD/YYYY hh:mm:ss AM/PM` format without any timezone or offset. The existing R365 CSV adapters preserve timezone-naive values. The user confirmed the export timezone as `America/New_York`, which is the importer default. It converts source wall times to UTC instants for timestamptz storage using the applicable daylight-saving offset. `R365_CSV_TIMEZONE` or `--source-timezone` can override this for exports with a separately verified timezone. Minutes-only timestamps are also supported, matching existing adapters. Ambiguous/nonexistent DST times and malformed timestamps are validation exceptions.

Older five-column exports remain supported without a timezone setting. Omitted or blank source timestamps preserve existing values; new records use NULL. Source timestamps never use import time. Both source fields, including `modified_on`, participate in value comparisons. `first_imported_at` is immutable; `last_synced_at` changes only when a row changes or becomes inactive.

## Manual commands

Using the confirmed `America/New_York` default:

```bash
.venv/bin/python -m src.update_inventory_templates --dry-run
.venv/bin/python -m src.update_inventory_templates
```

`--csv /path/to/InventoryCountTemplates.csv` selects another export. Dry runs query V2 mappings and observations but do not write; they can preview the first import before the migration is applied.

Only a verified complete replacement may deactivate missing IDs. Independently verify its row count in R365, then run (35 is the current export count, not a permanent requirement):

```bash
.venv/bin/python -m src.update_inventory_templates --complete-export --expected-count 35 --dry-run
.venv/bin/python -m src.update_inventory_templates --complete-export --expected-count 35
```

Ordinary imports never deactivate omitted records. Complete imports require a matching expected count, reject empty/invalid files, and reject deactivation exceeding 20% of the active set (one removal is permitted for small sets). There is no mass-deactivation override. A genuinely larger retirement requires a separately reviewed change. A CSV alone cannot prove completeness; the flag asserts operator verification. Inactive records remain stored and returning IDs reactivate.

The existing runner is plural, `src.run_v2_updates`:

```bash
.venv/bin/python -m src.run_v2_updates --only update-inventory-templates
```

The module has no dependencies and nothing depends on it. A missing file is skipped; its failures do not block unrelated modules. Runner imports are upsert-only and use `R365_CSV_TIMEZONE`. No scheduling is introduced.

## Mapping, GL evidence and transactions

CSV locations match exact `r365.locations.name` values, joined through `core.restaurants.r365_guid`. Unknown or ambiguous mappings reject the entire import; display names, fuzzy matching and hardcoded restaurant IDs are not used.

GL classification matches restaurant and exact template name against completed/approved headers in `r365.v_inventory_counts`. The latest business date with a non-null GL flag wins when unanimous. Historical conflicts are reported; conflicting latest-date values provide no new classification. Existing verified flags survive missing/ambiguous evidence for the same restaurant/name. Renamed or relocated templates require evidence for the new identity; otherwise their flag becomes NULL. Recurrence never determines the GL flag.

All validation and writes occur before transaction commit. A table lock serializes importers. ID-based UPSERTs are issued only for changed records; repeated input and unchanged evidence cause no writes. New count evidence can update GL classifications even when the CSV itself is unchanged. Any failure rolls back all changes.

## Verification

Read-only inspection of the supplied export against V2 found 35 templates, 15 restaurants, 34 weekly, one daily, 34 weekly GL-affecting templates, zero unknown GL flags, zero mapping failures, zero duplicate IDs and zero GL conflicts. All source timestamp strings matched the documented format. After confirmation of `America/New_York`, the production import inserted all 35 templates with zero updates, deactivations or validation exceptions. The target table already existed empty with the required columns, foreign key, composite index and `wandored` ownership; the create migration stopped with DuplicateTable and rolled back without changes. The importer used the verified existing table. A second production run reported 35 unchanged templates and zero inserts/updates/deactivations; full before/after snapshots, including synchronization timestamps, were identical.

```bash
.venv/bin/python -m unittest discover -s tests -p 'test_inventory_templates.py'
```

`test_inventory_templates_postgres.py` is opt-in via `INVENTORY_TEST_PG=1` and requires an isolated local PostgreSQL cluster on `/tmp`, port 55449, with role `inventory_test`. It creates a uniquely named test database and covers migration, insert/update, idempotence, rollback, timestamp preservation, deactivation/reactivation and read-only previews. Never point it at production.
