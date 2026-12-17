import subprocess
import sys
from datetime import datetime

from db_utils.dbconnect import DatabaseConnection
from db_utils.legacy_config import CONFIG_PATH

# List of modules to run (in order)
MODULES = [
    "src.odata-table-update",
    "src.uofm-update",
    "src.purchase-item-update",
    "src.recipe-table-update",
    "src.item-conversion-update",
    "src.toast-menu-items",
    "src.menu-item-table-update",
    "src.recipe-ingredients-flat",
    "src.weekly-item-base-cost",
    "src.recipe-ingredient-update",
    # "src.menu-engineering-online",
]


def verify_legacy_target():
    """Reject a misconfigured target before any V1 writer or API request runs."""
    with DatabaseConnection() as db:
        db.execute("SET TRANSACTION READ ONLY")
        db.execute("""SELECT to_regclass('public.glaccount') IS NOT NULL AS glaccount,
                           to_regclass('public.unitsofmeasure') IS NOT NULL AS unitsofmeasure""")
        tables = db.fetchone()
    if not tables or not tables["glaccount"] or not tables["unitsofmeasure"]:
        raise ValueError("Legacy target is missing V1 public.glaccount or public.unitsofmeasure")


def run_module(module: str) -> bool:
    """Run a module via subprocess and stream output live."""
    print(f"\n{'=' * 80}")
    print(f"🚀 Starting {module} at {datetime.now():%Y-%m-%d %H:%M:%S}")
    print(f"{'=' * 80}\n")
    result = subprocess.run(
        [sys.executable, "-m", module],
        text=True,
        capture_output=False,
    )
    print(f"\n{'-' * 80}")
    if result.returncode == 0:
        print(f"✅ Completed {module} successfully.")
        return True
    else:
        print(f"❌ {module} failed with return code {result.returncode}.")
        return False


def main():
    try:
        verify_legacy_target()
    except (ConnectionError, ValueError) as error:
        print(f"V1 target check failed: {error}. Check {CONFIG_PATH}; no modules started.",
              file=sys.stderr)
        return 1
    print("\n🧠 DataMart Update Orchestrator\n")
    print(f"Start time: {datetime.now():%Y-%m-%d %H:%M:%S}")
    print(f"Python executable: {sys.executable}")
    print("\nModules to run in order:")
    for m in MODULES:
        print(f"  • {m}")
    print("\n")

    for module in MODULES:
        success = run_module(module)
        if not success:
            print(f"\n⚠️ Stopping execution — {module} failed.")
            return 1  # stop on first failure

    print("\n🎉 All modules executed successfully!")
    print(f"End time: {datetime.now():%Y-%m-%d %H:%M:%S}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
