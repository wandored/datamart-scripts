"""Sync complete R365 menu and POS exports to V2, retaining inactive menu history."""

import argparse

import psycopg2
from psycopg2 import sql

from db_utils.dbconnect import DatabaseConnection
from db_utils.r365_csv_importers import DOWNLOADS, get_menu_items_csv, get_pos_items_csv
from db_utils.v2_config import ConfigurationError, load_database_parameters
from src.r365_sync.writing import write_to_db


def change_counts(db, label, table, frame, *, changes=None):
    """Compare the locked snapshot; count changed values separately from upsert attempts."""
    db.execute(sql.SQL('SELECT {} FROM {}').format(
        sql.SQL(', ').join(map(sql.Identifier, frame.columns)), sql.Identifier('r365', table)))
    old = {row['id']: dict(row) for row in db.fetchall()}
    if changes is not None:
        from src.menu_item_matching import observe_names
        name_column = 'name' if table == 'menu_items' else 'pos_item_name'
        id_column = 'id' if table == 'menu_items' else 'pos_item_id'
        changes.extend(observe_names(db, 'R365 menu' if table == 'menu_items' else 'R365 POS',
            [(r[id_column], '', r[name_column]) for r in frame.to_dict('records')],
            previous={(str(r[id_column]), ''): r[name_column] for r in old.values()}))
    added = updated = unchanged = 0
    for row in frame.to_dict('records'):
        previous = old.get(row['id'])
        if previous is None:
            added += 1
        elif any(row[column] != previous[column] for column in frame.columns):
            updated += 1
        else:
            unchanged += 1
    return {f'{label} records inserted': added, f'{label} records updated': updated,
            f'{label} records unchanged': unchanged}


def update_menu_csvs(menu_items_path, pos_items_path, *, dry_run=False, name_changes=None):
    # Validate both exports before changing either table.
    menus = get_menu_items_csv(menu_items_path)
    positions = get_pos_items_csv(pos_items_path)
    print(f"CSV rows validated: menu_items={len(menus):,}; pos_items={len(positions):,}.")
    if menus.empty or positions.empty:
        raise ValueError('Both complete menu/POS exports must be nonempty; no updates performed')
    counts = {'Menu CSV rows validated': len(menus), 'POS CSV rows validated': len(positions)}
    if dry_run:
        print("Dry run complete; no database connection opened.")
        return counts
    # A nonempty, complete MenuItems export defines the current active set.
    menus['is_active'] = True
    deactivated = []
    changes = []
    parameters = load_database_parameters()
    with DatabaseConnection(connection_parameters=parameters) as db:
        # Serialize menu snapshots so concurrent imports cannot mix active sets.
        db.execute('LOCK TABLE r365.menu_items, r365.pos_items IN SHARE ROW EXCLUSIVE MODE')
        for label, table, frame in (('Menu', 'menu_items', menus), ('POS', 'pos_items', positions)):
            counts.update(change_counts(db, label, table, frame, changes=changes))
        menu_count = write_to_db(menus, "menu_items", "r365", db=db)
        pos_count = write_to_db(positions, "pos_items", "r365", db=db)
        db.execute('''
            UPDATE r365.menu_items
            SET is_active = FALSE
            WHERE is_active AND NOT (id = ANY(%s::uuid[]))
            RETURNING id, name
        ''', (menus['id'].tolist(),))
        deactivated = db.fetchall()
    from src.menu_item_matching import recipe_review_status
    menu_by_id = {str(r['id']): r for r in menus.to_dict('records')}
    for change in changes:
        menu = menu_by_id.get(change['source_id'], {})
        change.update(recipe_status=recipe_review_status(menu),
                      category_2_status=menu.get('category_2') or 'MISSING',
                      mapping_status='Review mapping reconciliation',
                      r365_menu_item_id=change['source_id'] if change['source_system']=='R365 menu' else None)
    if name_changes is not None:
        name_changes.extend(changes)
    print(f"DataMart-V2 committed: menu_items upserted={menu_count:,}; "
          f"pos_items upserted={pos_count:,}; menu_items marked inactive={len(deactivated):,}.")
    for row in sorted(deactivated, key=lambda row: (row['name'] or '', str(row['id']))):
        print(f"  Marked inactive: {row['name']} ({row['id']})")
    return {**counts, 'Menu rows upserted': menu_count, 'POS rows upserted': pos_count,
            'Menu rows marked inactive': len(deactivated)}

def run_module(options):
    from src.maintenance_results import ModuleResult
    changes = []
    counts = update_menu_csvs(DOWNLOADS / 'MenuItems.csv', DOWNLOADS / 'PosItems.csv',
                              dry_run=options.dry_run, name_changes=changes)
    # Mapping produces the enriched review after import; retain import evidence in monitoring.
    return ModuleResult('update-menu-csvs', metrics={**counts, 'Name changes': changes})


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
