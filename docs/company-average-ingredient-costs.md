# Company-average ingredient cost fallback

For installations where the company-average migrations are already applied,
use the [incremental bulk correction migration and safe week-416 retry](weekly-cost-bulk-correction.md).
Do not rerun the migrations below for the production incident.

DataMart-V2 calculation version `weekly-cost-v3-company-average` retains current
recipes at historical prices, existing local source precedence and snapshot
publication rules. The shared `db_utils/weekly_costs/company_prices.sql` stage
runs after local selection for weekly/current costing and audited corrections.
It does not modify actual COGS, inventory valuation or inventory reporting contracts.

## Pricing and completeness

A missing local selected price can use the arithmetic mean of independently
selected local prices from eligible active restaurants with valid R365 locations.
The donor pool includes restaurants without an assigned recipe and is not narrowed
by a restaurant preview filter. Each restaurant contributes at most once per
purchase-item UUID and exact Reporting UofM UUID. Different UofMs are not mixed or
converted again. Names never determine identity, and no substitutes are used.

Existing invoice/inventory eligibility, historical cutoff, same-day invoice
weighting, inventory conflict handling and local precedence remain unchanged.
Both local sources remain stored. Only a missing selected price receives a fallback.
Donors come exclusively from the local selection stage, never from stored company
estimates or newly estimated recipients. A single donor is enough. Each week uses
its own cutoff. No age cap is introduced for infrequently purchased ingredients.
Historical dates mean eligible source business dates known when calculation runs;
late-ingested historical documents retain the existing explicit correction policy.

COMPANY_AVERAGE can satisfy a missing ingredient price but cannot repair invalid
quantities, conversion failures, component expansion or recipe yields. Full recipe
cost remains NULL whenever any existing completeness check fails. A recipe's
`contains_estimated_prices` flag is independent of `recipe_complete` and snapshot
basis; even a frozen composition can contain estimated prices.

## Storage and reporting contract

`weekly_ingredient_cost` and `current_ingredient_cost` gain:

| Field | Meaning for COMPANY_AVERAGE |
| --- | --- |
| `fallback_restaurant_count` | Number of independent local donor restaurants |
| `fallback_min_unit_cost` | Minimum selected donor cost in this Reporting UofM |
| `fallback_max_unit_cost` | Maximum selected donor cost in this Reporting UofM |
| `fallback_oldest_price_date` | Oldest selected donor observation date |
| `fallback_newest_price_date` | Newest selected donor observation date |

All five are NULL for local or missing prices. For company averages, `price_age_days`
uses the oldest selected donor date conservatively. Invoice/inventory dates are
still local dates, not replaced with donor dates. The existing inventory-conflict
indicator and status remain visible even when a company estimate supplies a price.

Weekly/current recipe tables gain nullable `contains_estimated_prices`. New
calculations set true or false; old untouched snapshots retain NULL (not evaluated
under this calculation version). No historical values are backfilled by migration.
Recipe ingredient rows retain their existing grain and expose price source and
fallback metadata through the matching run/restaurant/item/UofM ingredient row.

The additive contract migration appends fields to `v_menu_ingredient_history`,
`v_menu_recipe_ingredients`, `v_menu_recipe_history`, `v_menu_daily`, and B.6.12's
`v_cogs_theoretical_menu_weekly`. It preserves each installed view's existing SQL,
column order, grants and dependencies. B.6.12's theoretical recipe amounts retain
their formulas; no actual COGS or inventory view is changed. Consumers should display
`contains_estimated_prices` separately from composition `snapshot_basis`. The
existing `menu_engineering().includes_estimate` continues to describe historical
composition; ingredient-estimate detail is available through the extended views.

## Deployment

Use the confirmed DataMart-V2 configuration at
`/etc/datamart-scripts/datamart_config.json`. Apply migrations manually as the
reporting owner during a maintenance window. The `datamart_v2` PostgreSQL service
must target that same database. Production deployment was not executed during development.
The pushed implementation is on `feature/company-average-ingredient-cost`. After
reviewing that branch, deploy its exact commit before running these migrations.

Existing prerequisites are the weekly-cost, weekly-correction, current-cost and
Menu Engineering schemas, plus the deployed B.6.12 theoretical menu weekly view.
For a fresh installation, create those original contracts **before** the additive
migrations below; their original `SELECT *` column layouts must already be resolved.
Do not rerun original view-creation scripts after this extension without reconciling
new column positions. These incremental migrations are single-use and transactional.
The contract migration fails closed if a required view is absent.

```sh
git fetch origin
git switch feature/company-average-ingredient-cost
git pull --ff-only origin feature/company-average-ingredient-cost
psql 'service=datamart_v2' -X -v ON_ERROR_STOP=1 -f docs/sql/weekly-cost-schema-discovery.sql
psql 'service=datamart_v2' -X -v ON_ERROR_STOP=1 -f docs/sql/company-average-pre-deployment.sql
psql 'service=datamart_v2' -X -v ON_ERROR_STOP=1 -f db_utils/schema/reporting_company_average_costs_migration.sql
psql 'service=datamart_v2' -X -v ON_ERROR_STOP=1 -f db_utils/schema/reporting_company_average_contracts.sql
.venv/bin/python -m src.validate_company_average_costs --week-index 415 416 --output /tmp/company-cost-validation.json
```

The runtime keeps explicit V2 connections. No extra runtime write grants are
needed. New fields use existing table/view SELECT privileges. The existing
SECURITY DEFINER correction publisher retains its signature and grants, extends
only its cost-field allowlist, and records the new calculation version in each
correction audit. Original run version/source revision remain immutable; inspect
the correction audit for the effective recalculation version.

## Controlled recalculation and publication

The validation command is read-only, including for already-published or locked
weeks. Its before/after passes share one repeatable-read transaction and the same
recipe engine; before disables only the final fallback. It checks source freshness
and reports any altered valid local costs. See [validation results](company-average-cost-validation.md).

Normal publication and backfill still skip any already-published week. Existing
snapshots can change only through the established explicit correction workflow,
with a reason and within six calendar days after the week end. Corrections use
frozen composition, quantities, conversion validity, restaurant scope and inventory
observations; corrected historical invoices remain subject to the existing invoice
correction precedence. Thus a correction preview can include unrelated legitimate
invoice corrections as well as new company averages. Review every proposed change.
Company averages use all independent donors within the frozen restaurant scope,
even for a restaurant-filtered correction. When a donor changes, preview/correct
the entire week to keep dependent recipients consistent.

On 2026-12-18, week index 416 is 2026/13/2, ending December 15, and is eligible
through December 21 New York time. After migration, preview and then explicitly
publish the reviewed correction:

```sh
.venv/bin/python -m src.update_weekly_recipe_costs --correct --year 2026 --period 13 --week 2 --dry-run
.venv/bin/python -m src.update_weekly_recipe_costs --correct --year 2026 --period 13 --week 2 --reason 'Apply reviewed company-average ingredient fallback'
psql 'service=datamart_v2' -X -v ON_ERROR_STOP=1 -f docs/sql/company-average-post-deployment.sql
```

The post-deployment SQL reports week 415's unchanged run and correction count,
week 416's audited correction version, effective fallback provenance, recipe
completeness, sales coverage and theoretical recipe costs. Its exception queries
should be empty. Compare actual COGS and inventory view-definition hashes with
the pre-deployment baseline; those view definitions are not changed by
either migration. The unchanged Menu Engineering columns and function are also
checked. Inspect the complete week-416 dry-run output before the publishing command.

Week index 415 is 2026/13/1, ending December 8. Its correction window closed on
December 14. The existing workflow cannot republish it now. Keep its validation
as an estimate; changing this locked snapshot would require a separately authorized
historical-republication policy. Do not delete runs, disable triggers, alter clocks,
or relabel a backfill to bypass the protection. This change adds no override.

For an affected **unpublished** historical week, use the existing backfill after
reviewing the preview (substitute the calendar's year/period/week):

```sh
.venv/bin/python -m src.update_weekly_recipe_costs --backfill --year YEAR --period PERIOD --week WEEK --dry-run
.venv/bin/python -m src.update_weekly_recipe_costs --backfill --year YEAR --period PERIOD --week WEEK
```

No automatic correction, backfill or scheduling is added. The shared current-cost
refresh gains the fallback naturally but does not touch weekly snapshots.
