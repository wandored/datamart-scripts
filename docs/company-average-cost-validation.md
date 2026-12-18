# Company-average ingredient cost validation

Read-only DataMart-V2 validation on 2026-12-18. Both passes used one repeatable-read
transaction, identical current recipe definitions and historical prices bounded by
each fiscal week end. “Before” disables only the company fallback; it is a recomputed
baseline, not a claim that live source data still equals the published snapshot.
No migration, source refresh, correction, or publication was executed in production.

Sales use `toast.v_daily_item_sales`, joined once per restaurant/Toast item to the
current menu assignment. Sales-weighted coverage is net sales with a complete recipe
divided by all net sales in the week (including unmapped sales). Known theoretical
cost sums sold quantities × known subtotals; complete theoretical cost sums sold
quantities × complete recipe costs. These are diagnostic recipe-cost metrics, not
actual COGS. Monetary display is rounded to cents; stored calculations are unrounded.

## Week 415 — 2026-12-02 through 2026-12-08

Company-wide

| Metric | Before | After |
| --- | ---: | ---: |
| Complete recipe records | 10,217 | 26,729 |
| Incomplete recipe records | 23,286 | 6,774 |
| Missing ingredient prices | 19,473 | 5,619 |
| Company-average ingredient prices | 0 | 13,854 |
| Sales-weighted coverage | 67.68% | 83.88% |
| Known theoretical recipe cost | $601,081.13 | $606,082.66 |
| Complete theoretical recipe cost | $471,575.59 | $587,459.98 |

Restaurant 17 — Chophouse 47

| Metric | Before | After |
| --- | ---: | ---: |
| Complete recipe records | 896 | 1,958 |
| Incomplete recipe records | 1,568 | 506 |
| Missing ingredient prices | 1,420 | 481 |
| Company-average ingredient prices | 0 | 939 |
| Sales-weighted coverage | 55.36% | 72.89% |
| Known theoretical recipe cost | $58,323.69 | $58,654.87 |
| Complete theoretical recipe cost | $40,679.26 | $58,394.50 |

The filet changes from incomplete (8/10 priced lines; known subtotal $41.750649) to complete (10/10; recipe cost $42.098952), with `contains_estimated_prices=true`.

Cinnamon changes from missing to COMPANY_AVERAGE at $11.84 per **Bottle (18 oz-wt)**. All 12 donors contribute $11.84; min=max=$11.84. Selected donor dates span 2026-06-17 through 2026-12-07.

Changed valid local ingredient prices or local source metadata: **0**.

## Week 416 — 2026-12-09 through 2026-12-15

Company-wide

| Metric | Before | After |
| --- | ---: | ---: |
| Complete recipe records | 10,226 | 26,730 |
| Incomplete recipe records | 23,277 | 6,773 |
| Missing ingredient prices | 19,463 | 5,618 |
| Company-average ingredient prices | 0 | 13,845 |
| Sales-weighted coverage | 66.40% | 82.78% |
| Known theoretical recipe cost | $658,723.74 | $665,030.09 |
| Complete theoretical recipe cost | $516,874.29 | $645,675.90 |

Restaurant 17 — Chophouse 47

| Metric | Before | After |
| --- | ---: | ---: |
| Complete recipe records | 898 | 1,958 |
| Incomplete recipe records | 1,566 | 506 |
| Missing ingredient prices | 1,419 | 481 |
| Company-average ingredient prices | 0 | 938 |
| Sales-weighted coverage | 47.76% | 65.28% |
| Known theoretical recipe cost | $68,323.77 | $68,659.16 |
| Complete theoretical recipe cost | $46,649.61 | $68,282.07 |

The filet changes from incomplete (8/10 priced lines; known subtotal $41.483249) to complete (10/10; recipe cost $41.846974), with `contains_estimated_prices=true`.

Cinnamon changes from missing to COMPANY_AVERAGE at $11.84 per **Bottle (18 oz-wt)**. All 12 donors contribute $11.84; min=max=$11.84. Selected donor dates span 2026-06-17 through 2026-12-10.

Changed valid local ingredient prices or local source metadata: **0**.

The filet UUID is `e69a1375-6baf-4ec6-8f50-a2f826f7d934`. Cinnamon purchase-item UUID
is `81c2921d-219c-e911-a81e-000d3a948061`, and its Reporting UofM UUID is
`a8405bba-d599-e911-a81e-000d3a948061`. Names are used only for these diagnostic
selections; the costing engine joins UUIDs.

Cinnamon donors in both weeks are restaurants 1, 2, 4, 5, 7, 8, 11, 12, 14, 21,
25 and 85. The week-specific date range changes because restaurant 5 has a newer
eligible invoice in week 416. Future observations never enter either week's pool.

Reproduce using the read-only validator:

```sh
.venv/bin/python -m src.validate_company_average_costs --week-index 415 416 --output /tmp/company-cost-validation.json
```

The JSON includes per-week source fingerprint, calculation version, metrics,
focused recipe/item rows and independently selected cinnamon donor observations.
The validator now also verifies refreshed source provenance and records its revision.
See [deployment and controlled recalculation](company-average-ingredient-costs.md).

## Automated verification

72 costing tests passed against an isolated PostgreSQL instance, including the
company-fallback cases, publication protections, correction audit, late donor
invoices, current-cost persistence, and additive reporting-contract migration
against both existing and newly created Menu Engineering views.
Two recipe-line publication tests and one restaurant-scope test also passed.
Compilation and `git diff --check` passed. No production migration or snapshot
publication was part of verification.
