# Script migration tracker

All existing scripts and supporting Python modules start with **Needs review** unless a conversion is documented below. No prior move to datamart-ingestion has been assumed complete. Tests and SQL definitions are outside this script inventory.

**Needs review** means destination, callers, dependencies, and any equivalent in datamart-ingestion must be checked. **Copied; active** means a new implementation exists while the original remains active. **Archived** requires an explicit user request naming the script; record that decision here before moving it into `archive/`.

All future scripts target `DataMart-V2` using `/etc/datamart-scripts/datamart_config.json` unless explicitly instructed otherwise. Run converted manual updates with `.venv/bin/python -m src.run_v2_updates` after downloading the CSVs. No automated schedule is configured.

The recipe conversions preserve raw R365 export fields and upsert both tables together. They do not copy the legacy ingredient costing/reporting transformations or remove missing rows. The user confirmed a successful live DataMart-V2 update on 2026-12-07.

| Script/module | Status | Replacement / review notes |
| --- | --- | --- |
| `db_utils/__inti__.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `db_utils/config.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `db_utils/dbconnect.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `db_utils/fiscal_calendar.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `db_utils/r365_csv_importers.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `db_utils/r365_importers.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `db_utils/r365_utils.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `db_utils/recreate_views.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `db_utils/toast_utils.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `db_utils/v2_config.py` | New; active | DataMart-V2 manual update support. |
| `src/bonus_card_redemption.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/budget-update.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/bulk-table-update.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/calendar-update.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/holiday_table_update.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/item-conversion-update.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/menu-engineering-online.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/menu-engineering.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/menu-item-map.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/menu-item-mapping.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/menu-item-table-update.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/odata-table-update.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/profit_and_loss_store_report.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/profit_loss_comparison.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/purchase-item-update.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/r365-api-request.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/r365-api-update.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/r365_sync/__init__.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/r365_sync/daily_sales.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/r365_sync/dates.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/r365_sync/dispatcher.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/r365_sync/employee_map.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/r365_sync/employees.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/r365_sync/gl_accounts.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/r365_sync/inventory_counts.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/r365_sync/invoice_details.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/r365_sync/invoices.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/r365_sync/item_categories.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/r365_sync/jobs.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/r365_sync/locations.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/r365_sync/purchase_items.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/r365_sync/sales_account.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/r365_sync/sales_details.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/r365_sync/sales_payments.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/r365_sync/sales_ticket_taxes.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/r365_sync/sales_tickets.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/r365_sync/transactions.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/r365_sync/units_of_measure.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/r365_sync/users.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/r365_sync/values.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/r365_sync/vendor_invoice_details.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/r365_sync/vendor_invoices.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/r365_sync/vendor_items.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/r365_sync/vendors.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/r365_sync/writing.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/receiving-by-purchased-item.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/recipe-ingredient-update.py` | Copied (source import); active | `src.update_recipe_csvs` → `r365.ingredients`; legacy costing/reporting transformations still need review. |
| `src/recipe-ingredients-flat.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/recipe-table-update.py` | Copied; active | `src.update_recipe_csvs` → `r365.recipe_items`; legacy reporting consumers still need review. |
| `src/run_all_updates.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/run_v2_updates.py` | New; active | DataMart-V2 manual update support. |
| `src/stockcount_category_totals.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/suggested_gratuity.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/suggested_gratuity_toast.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/toast-analytics.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/toast-api-update.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/toast-kitchen.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/toast-menu-items.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/toast_check_item_details.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/toast_employee_duplicates.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/toast_payments.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/toast_product_mix.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/toast_r365_employee_review.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/toast_sync/__init__.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/toast_sync/configuration.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/toast_sync/dates.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/toast_sync/labor.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/toast_sync/locations.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/toast_sync/orders.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/toast_sync/restaurants.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/toast_sync/selections.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/toast_sync/values.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/toast_sync/writing.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/uofm-update.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/update_recipe_csvs.py` | New; active | DataMart-V2 manual update support. |
| `src/upload_csv_to_db.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |
| `src/weekly-item-base-cost.py` | Needs review; active | Review callers, destination, and any datamart-ingestion replacement. |

No scripts are approved for archival. Add future scripts to this inventory and update status only from reviewed evidence or explicit archive instructions.
