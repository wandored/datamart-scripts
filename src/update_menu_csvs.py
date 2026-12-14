"""Sync complete R365 menu and POS exports to V2, retaining inactive menu history."""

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
    # A nonempty, complete MenuItems export defines the current active set.
    menus['is_active'] = True
    deactivated = []
    parameters = load_database_parameters()
    with DatabaseConnection(connection_parameters=parameters) as db:
        # Serialize menu snapshots so concurrent imports cannot mix active sets.
        db.execute('LOCK TABLE r365.menu_items IN SHARE ROW EXCLUSIVE MODE')
        menu_count = write_to_db(menus, "menu_items", "r365", db=db)
        pos_count = write_to_db(positions, "pos_items", "r365", db=db)
        if not menus.empty:
            db.execute('''
                UPDATE r365.menu_items
                SET is_active = FALSE
                WHERE is_active AND NOT (id = ANY(%s::uuid[]))
                RETURNING id, name
            ''', (menus['id'].tolist(),))
            deactivated = db.fetchall()
        else:
            print('Empty MenuItems export; active status reconciliation skipped.')
    print(f"DataMart-V2 committed: menu_items upserted={menu_count:,}; "
          f"pos_items upserted={pos_count:,}; menu_items marked inactive={len(deactivated):,}.")
    for row in sorted(deactivated, key=lambda row: (row['name'] or '', str(row['id']))):
        print(f"  Marked inactive: {row['name']} ({row['id']})")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--menu-items-csv", default=DOWNLOADS / "MenuItems.csv",
                        help="Complete active-menu export; omitted IDs become inactive")
    parser.add_argument("--pos-items-csv", default=DOWNLOADS / "PosItems.csv")
    parser.add_argument("--dry-run", action="store_true", help="Validate CSVs without database access")
    args = parser.parse_args(argv)
    try:
        update_menu_csvs(args.menu_items_csv, args.pos_items_csv, dry_run=args.dry_run)
    except ConfigurationError as error:
        parser.exit(1, f"Menu CSV configuration error: {error}\n")
    except (OSError, ValueError, ConnectionError, psycopg2.Error):
        parser.exit(1, "Menu CSV update failed; verify both exports, configuration, database "
                    "access and table definitions (including the menu is_active migration). "
                    "No partial update was committed.\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
