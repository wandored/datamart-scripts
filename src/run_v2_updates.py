"""Run centralized manual V2 updates, refresh reporting, and audit recipe configuration."""

import argparse
import subprocess
import sys
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]
MODULES = ("src.update_weekly_recipe_costs", "src.update_recipe_csvs", "src.update_menu_csvs",
           "src.menu-mapping", "src.refresh_reporting", "src.audit_recipes")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--validate-schema", action="store_true", help="Read-only recipe schema/view validation only")
    mode.add_argument("--dry-run", action="store_true", help="Preview weekly costs read-only and validate CSVs offline; skip menu mapping")
    parser.add_argument("--budget-year", help="Also import Excel budgets for this fiscal year (manual opt-in)")
    parser.add_argument("--allow-large-reduction", "--allow-recipe-reduction", action="store_true", help="Allow reviewed recipe snapshot reductions above 20%%")
    args = parser.parse_args(argv)
    modules = list(MODULES)
    if args.budget_year:
        modules.insert(modules.index('src.refresh_reporting'), 'src.budget-update')
    if args.validate_schema:
        modules = ("src.update_recipe_csvs",)
    for module in modules:
        if args.dry_run and module == "src.menu-mapping":
            print("Skipping database-backed menu mapping during offline dry run.")
            continue
        print(f"Starting {module}", flush=True)
        command = [sys.executable, "-m", module]
        if module == "src.budget-update":
            command.extend(["--target", "v2", "--year", args.budget_year])
        if args.validate_schema:
            command.append("--validate-schema")
        if module == "src.update_recipe_csvs" and args.allow_large_reduction:
            command.append("--allow-large-reduction")
        if args.dry_run:
            command.append("--dry-run")
        result = subprocess.run(command, cwd=PROJECT_ROOT)
        if result.returncode:
            print(f"Stopped: {module} failed.", file=sys.stderr)
            return 1
    print("DataMart-V2 schema validation completed." if args.validate_schema else
          "All DataMart-V2 updates completed successfully.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
