"""Manually upsert R365 menu and POS exports into DataMart-V2."""

import argparse

import psycopg2

from db_utils.dbconnect import DatabaseConnection
from db_utils.r365_csv_importers import DOWNLOADS, get_menu_items_csv, get_pos_items_csv
from db_utils.v2_config import ConfigurationError, load_database_parameters
from src.r365_sync.writing import write_to_db


def update_menu_csvs(menu_items_path, pos_items_path, *, dry_run=False):
    # Validate both exports before changing either table.
    menus = get_menu_items_csv(menu_items_path)
    positions = get_pos_items_csv(pos_items_path)
    print(f"CSV rows validated: menu_items={len(menus):,}; pos_items={len(positions):,}.")
    if dry_run:
        print("Dry run complete; no database connection opened.")
        return
    parameters = load_database_parameters()
    with DatabaseConnection(connection_parameters=parameters) as db:
        menu_count = write_to_db(menus, "menu_items", "r365", db=db)
        pos_count = write_to_db(positions, "pos_items", "r365", db=db)
    print(f"DataMart-V2 committed: menu_items upserted={menu_count:,}; "
          f"pos_items upserted={pos_count:,}.")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--menu-items-csv", default=DOWNLOADS / "MenuItems.csv")
    parser.add_argument("--pos-items-csv", default=DOWNLOADS / "PosItems.csv")
    parser.add_argument("--dry-run", action="store_true", help="Validate CSVs without database access")
    args = parser.parse_args(argv)
    try:
        update_menu_csvs(args.menu_items_csv, args.pos_items_csv, dry_run=args.dry_run)
    except ConfigurationError as error:
        parser.exit(1, f"Menu CSV configuration error: {error}\n")
    except (OSError, ValueError, ConnectionError, psycopg2.Error):
        parser.exit(1, "Menu CSV update failed; verify both exports, configuration, database "
                    "access and table definitions. No partial update was committed.\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
