"""Insert new Toast/R365 menu mappings in DataMart-V2; --dry-run previews only."""

import argparse
from collections import Counter
from pathlib import Path

import psycopg2

from db_utils.dbconnect import DatabaseConnection
from db_utils.v2_config import ConfigurationError, load_database_parameters
from src import menu_item_matching as matching


def update_mapping(report_path, *, dry_run=False,
                   items_report_path=Path('output/v2_menu_items_needing_setup.csv'),
                   check_freshness=True):
    parameters = load_database_parameters()
    with DatabaseConnection(connection_parameters=parameters) as db:
        db.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ' +
                   (', READ ONLY' if dry_run else ''))
        db.execute("SET LOCAL statement_timeout = '300s'")
        if not dry_run:
            db.execute('LOCK TABLE core.menu_item_mapping IN SHARE ROW EXCLUSIVE MODE')
        toast_items, menus, positions, existing, exists = matching.read_sources(db)
        if not toast_items or not menus:
            raise ValueError('Toast or R365 menu source is empty; report unavailable')
        warnings = matching.source_warnings(db) if check_freshness else []
        if not dry_run and not exists:
            raise ValueError('Apply db_utils/schema/core_menu_item_mapping.sql to DataMart-V2 first')
        historical = matching.historical_name_evidence(db)
        recorded = matching.read_name_changes(db)
        recorded_keys = {(r['source_system'],r['source_id'],r['restaurant_key']) for r in recorded}
        historical = [r for r in historical if (r['source_system'],r['source_id'],r['restaurant_key']) not in recorded_keys]
        if not dry_run:
            for change in historical:
                db.execute('''INSERT INTO core.menu_name_changes
                    (source_system,source_id,restaurant_key,previous_name,current_name,evidence)
                    VALUES (%(source_system)s,%(source_id)s,%(restaurant_key)s,
                            %(previous_name)s,%(current_name)s,%(evidence)s)''', change)
        observed = matching.observe_names(db, 'Toast',
            [(t['toast_menu_item_id'],t['toast_restaurant_id'],t['toast_name']) for t in toast_items],
            dry_run=dry_run)
        proposed, report = matching.build_mapping(toast_items, menus, positions, existing)
        item_review = matching.write_review_reports(
            report_path, items_report_path, report, toast_items, menus, positions,
        )
        actions = matching.build_action_review(toast_items, menus, positions, existing, report,
            [*recorded, *historical, *observed],
            matching.SPECIALTY_PATH.read_text(encoding='utf-8').splitlines())
        action_path = Path(items_report_path).with_name(Path(items_report_path).stem + '_actions.csv')
        with action_path.open('w', encoding='utf-8', newline='') as stream:
            import csv
            writer = csv.DictWriter(stream, fieldnames=matching.ACTION_COLUMNS, extrasaction='ignore')
            writer.writeheader()
            writer.writerows(actions)
        inserted = matching.write_mappings(db, proposed) if not dry_run else 0
    print(f"DataMart-V2: Toast rows={len(toast_items):,}; new matches={len(proposed):,}; "
          f"inserted={inserted:,}.")
    print(', '.join(f'{status}={count:,}' for status, count in
                    sorted(Counter(row['status'] for row in report).items())))
    print(f"{'Read-only preview' if dry_run else 'Write complete'}; report: {report_path}")
    print(f'Recipe/category review rows={len(item_review):,}; report: {items_report_path}')
    for warning in warnings:
        print(f'WARNING: {warning}')
    result = matching.mapping_result(toast_items, menus, positions, report, item_review,
                                     inserted, dry_run=dry_run, warnings=warnings)
    result.findings[0].notes.append(f'Full review CSV: {action_path}')
    result.metrics['Action review CSV'] = str(action_path)
    result.metrics['Action review rows'] = len(actions)
    result.metrics['Mapping review CSV'] = str(report_path)
    result.metrics['Menu setup CSV'] = str(items_report_path)
    return result


def run_module(options):
    result = update_mapping(Path('output/v2_menu_mapping_review.csv'), dry_run=options.dry_run)
    imported = options.previous_results.get('update-menu-csvs')
    current = imported and imported.status == 'SUCCESS' and not options.dry_run
    result.findings[0].notes.append('Using current-run R365 CSV imports.' if current else
                                   'Using previously imported R365 CSV data; this step does not import CSV files.')
    if imported and imported.status == 'FAILED':
        warning = 'Menu CSV import failed; findings reflect previously imported R365 data.'
        result.warnings.append(warning)
        result.findings[0].notes.append('WARNING: ' + warning)
        if not result.findings[0].rows:
            result.findings[0].empty_message = ('No Category 2 findings in available data; current R365 CSV update failed. '
                                               'Review source freshness warnings before treating this as complete.')
        result.status = 'WARNING'
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dry-run', action='store_true', help='Read V2 sources and report without database writes')
    parser.add_argument('--report', type=Path, default=Path('output/v2_menu_mapping_review.csv'))
    parser.add_argument('--items-report', type=Path, default=Path('output/v2_menu_items_needing_setup.csv'))
    args = parser.parse_args(argv)
    try:
        result = update_mapping(args.report, dry_run=args.dry_run, items_report_path=args.items_report)
        print('Using previously imported R365 CSV data.')
        for report in result.findings:
            if report.rows:
                print(report.title)
                for row in report.rows:
                    print(' | '.join(str(value) for value in row))
    except ConfigurationError as error:
        parser.exit(1, f'Menu mapping configuration error: {error}\n')
    except (OSError, ValueError, ConnectionError, psycopg2.Error):
        parser.exit(1, 'Menu mapping failed; verify DataMart-V2 configuration, source tables, '
                    'core.menu_item_mapping schema and report path. No mappings were committed.\n')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
