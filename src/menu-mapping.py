"""Insert new Toast/R365 menu mappings in DataMart-V2; --dry-run previews only."""

import argparse
from collections import Counter
from importlib import import_module
from pathlib import Path

import psycopg2

from db_utils.dbconnect import DatabaseConnection
from db_utils.v2_config import ConfigurationError, load_database_parameters


# Reuse the established matching, reporting and insert-only rules.
matching = import_module("src.menu-item-map")


def update_mapping(report_path, *, dry_run=False,
                   items_report_path=Path('output/v2_menu_items_needing_setup.csv')):
    parameters = load_database_parameters()
    with DatabaseConnection(connection_parameters=parameters) as db:
        db.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ' +
                   (', READ ONLY' if dry_run else ''))
        toast_items, menus, positions, existing, exists = matching.read_sources(db)
        if not dry_run and not exists:
            raise ValueError('Apply db_utils/schema/core_menu_item_mapping.sql to DataMart-V2 first')
        proposed, report = matching.build_mapping(toast_items, menus, positions, existing)
        item_review = matching.write_review_reports(
            report_path, items_report_path, report, toast_items, menus,
        )
        inserted = matching.write_mappings(db, proposed) if not dry_run else 0
    print(f"DataMart-V2: Toast rows={len(toast_items):,}; new matches={len(proposed):,}; "
          f"inserted={inserted:,}.")
    print(', '.join(f'{status}={count:,}' for status, count in
                    sorted(Counter(row['status'] for row in report).items())))
    print(f"{'Read-only preview' if dry_run else 'Write complete'}; report: {report_path}")
    print(f'Recipe/category review rows={len(item_review):,}; report: {items_report_path}')
    matching.print_missing_category_2(item_review)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dry-run', action='store_true', help='Read V2 sources and report without database writes')
    parser.add_argument('--report', type=Path, default=Path('output/v2_menu_mapping_review.csv'))
    parser.add_argument('--items-report', type=Path, default=Path('output/v2_menu_items_needing_setup.csv'))
    args = parser.parse_args(argv)
    try:
        update_mapping(args.report, dry_run=args.dry_run, items_report_path=args.items_report)
    except ConfigurationError as error:
        parser.exit(1, f'Menu mapping configuration error: {error}\n')
    except (OSError, ValueError, ConnectionError, psycopg2.Error):
        parser.exit(1, 'Menu mapping failed; verify DataMart-V2 configuration, source tables, '
                    'core.menu_item_mapping schema and report path. No mappings were committed.\n')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
