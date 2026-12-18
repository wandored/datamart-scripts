# Manual DataMart V2 workflows

Review and apply db_utils/schema/reporting_current_costs.sql once after the existing weekly migrations. Use the reporting owner. The V2 script role needs SELECT, DELETE and INSERT on the two current tables, database TEMP and SELECT on the weekly snapshot tables for staging. Keep existing publication grants and triggers. No production changes have been applied by this branch.

Run from the project root with .venv/bin/python -m src.run_v2_updates and one or more switches.

* --menu-item (alias --meuu-item) imports menu and POS exports, runs the established mapping and missing category review, then refreshes reporting. It does not import recipe CSVs or publish costs.
* --recipe-update imports recipes and ingredients, refreshes reporting, replaces reporting.current_ingredient_cost and reporting.current_recipe_cost together as of today Eastern, and audits recipes. The as_of_date is the pricing cutoff. week_end is the calendar boundary. These provisional rows never feed closed-week reports. Dry run validates inputs without calculating against uncommitted CSVs.
* --freeze publishes the latest completed week under existing Wednesday and source verification rules. Run before any Wednesday source updates. Already published weeks retain their existing values. A combined command stops dependent imports on failure or skip.
* --freeze --menu-item --recipe-update runs the three workflows with one reporting refresh. Use --verbose for individual stage times.
* No flags retains the legacy daily sequence including automatic Wednesday publication. Use named modes for explicit control. Registry filters and budget commands remain separate.

Use the existing standalone --backfill for old or unverifiable weeks. Each publication stages all four projected datasets in one calculation statement then writes each table separately in the same transaction. The statement timeout applies to each stage. Review the last timed stage if it fails. Allow space for temporary rows. Do not disable integrity triggers. Confirm PUBLISHED in reporting.weekly_cost_runs before accepting results. Corrections remain explicit and audited.

Acceptance checks

1. Compare current table counts, run IDs and as_of_date after --recipe-update. Each table should have one matching batch. Confirm weekly counts did not change.
2. Test --menu-item independently and check the missing category report and mapping rows.
3. On a test database run a backfill, inspect timings and reconcile recipe lines. Retry and verify zero duplicate publications. Verify rollback on a forced failure. No live database performance claim is made.

## Restaurant scope

Current and new weekly runs cost each distinct explicitly assigned recipe per restaurant using core.menu_item_mapping and r365.menu_items. Retained assignments remain eligible even without sales. Nested purchased ingredients come from the existing expansion. All mapping rows remain available for reporting. Retain additional local purchase and count observations for price comparisons. Backfills use current mappings as estimates. Previously published snapshots stay unchanged. Compare recipe counts and staged line counts before and after deployment. A restaurant without assignments has no recipe lines.
