"""Publish weekly DataMart-V2 costs; explicitly audit price corrections within six days."""

import argparse
from datetime import datetime
from decimal import Decimal
import json
from pathlib import Path
import sys
from time import perf_counter
from uuid import uuid4
from zoneinfo import ZoneInfo

import psycopg2
from psycopg2.extras import Json

from db_utils.dbconnect import DatabaseConnection
from db_utils.v2_config import ConfigurationError, load_database_parameters
from src.weekly_cost_source import LOCK_KEY, SOURCE_SQL, SQL_ROOT

CALCULATION_VERSION = 'weekly-cost-v3-company-average'
DEFAULT_STATEMENT_TIMEOUT_SECONDS = 300
CORRECTION_SAMPLE_LIMIT = 10
FROZEN = 'FROZEN_WEEKLY_SNAPSHOT'
ESTIMATE = 'CURRENT_RECIPE_HISTORICAL_PRICES'


def load_cost_sql(name):
    return (SQL_ROOT / name).read_text().replace(
        '\n-- COMPANY_PRICES\n', (SQL_ROOT / 'company_prices.sql').read_text())


CALCULATE_SQL = load_cost_sql('calculate.sql')
SUMMARY_SQL = (SQL_ROOT / 'summary.sql').read_text()
PUBLISH_SQL = (SQL_ROOT / 'publish.sql').read_text()
SOURCE_TABLE_LOCK = '''LOCK TABLE r365.recipe_items, r365.ingredients, r365.purchase_items,
    r365.units_of_measure, r365.menu_items, core.menu_item_mapping,
    core.restaurants, r365.locations IN ACCESS SHARE MODE'''
CALENDAR_SQL = '''
 SELECT year, period, week, MIN(week_index) AS week_index,
        MIN(date) AS week_start, MAX(date) AS week_end, COUNT(*) AS days,
        COUNT(DISTINCT date) AS distinct_days, COUNT(DISTINCT week_index) AS indexes,
        BOOL_AND(week_start IS NOT NULL AND week_end IS NOT NULL
                 AND date BETWEEN week_start AND week_end) AS valid_bounds,
        MIN(week_start) = MIN(date) AND MAX(week_start) = MIN(date)
          AND MIN(week_end) = MAX(date) AND MAX(week_end) = MAX(date) AS matching_bounds
 FROM core.calendar GROUP BY year, period, week ORDER BY MIN(date)
'''


def configure_timeout(db, seconds):
    if seconds <= 0:
        raise ValueError('--statement-timeout-seconds must be positive')
    db.execute("SELECT set_config('statement_timeout', %s, true)", (f'{seconds * 1000}ms',))


def timed_execute(db, stage, query, params=None):
    print(f'  {stage}: starting', flush=True)
    started = perf_counter()
    try:
        db.execute(query, params)
    except (Exception, KeyboardInterrupt):
        print(f'  {stage}: stopped after {perf_counter() - started:.1f}s', flush=True)
        raise
    print(f'  {stage}: finished in {perf_counter() - started:.1f}s', flush=True)


def select_weeks(rows, today, *, year=None, periods=None, week=None, backfill=False):
    """Select calendar-defined ranges. Date arithmetic validates, never generates weeks."""
    if (periods or week is not None or backfill) and year is None:
        raise ValueError('--year is required for fiscal selectors or backfill')
    if week is not None and (not periods or len(periods) != 1):
        raise ValueError('--week requires exactly one --period')
    completed = [r for r in rows if r['week_end'] < today]
    if not completed:
        raise ValueError('No completed fiscal week in core.calendar')
    latest = max(completed, key=lambda r: r['week_end'])
    selected = [r for r in rows if r['year'] == year
                and (not periods or r['period'] in periods)
                and (week is None or r['week'] == week)] if year else [latest]
    if not selected or (periods and set(periods) - {r['period'] for r in selected}):
        raise ValueError('Requested fiscal range is absent from core.calendar')
    if not backfill and len(selected) != 1:
        raise ValueError('Use --backfill for a fiscal year or period range')
    for row in selected:
        if row['week_end'] >= today:
            raise ValueError('Incomplete or future fiscal weeks cannot be calculated')
        if (row['days'] != 7 or row['distinct_days'] != 7 or row['indexes'] != 1
                or not row['valid_bounds'] or not row['matching_bounds']
                or (row['week_end'] - row['week_start']).days != 6
                or row['week_start'].weekday() != 2 or row['week_end'].weekday() != 1):
            raise ValueError('Fiscal week is not a complete Wednesday–Tuesday calendar range')
    if not backfill and selected[0]['week_end'] != latest['week_end']:
        raise ValueError('Historical weeks require --backfill; current recipes are estimates')
    return selected


def validate_source(state, fingerprint, fiscal_week, now, backfill):
    if (state['refreshed_at'] is None or state['refreshed_revision'] != state['revision']
            or state['source_fingerprint'] != fingerprint):
        raise ValueError('Recipe reporting provenance is stale; run src.refresh_reporting first')
    if not backfill:
        if now.weekday() != 2:
            raise ValueError('Frozen publication is allowed only on Wednesday in America/New_York')
        if state['changed_at'].astimezone(ZoneInfo('America/New_York')).date() > fiscal_week['week_end']:
            raise ValueError('Recipe/menu source changed after cutoff; use an explicitly labeled backfill')
        if state['refreshed_at'].astimezone(ZoneInfo('America/New_York')).date() > fiscal_week['week_end']:
            raise ValueError('Reporting refresh occurred after cutoff; historical composition is unverifiable')


def insert_run(db, params, state, source, basis):
    db.execute('''INSERT INTO reporting.weekly_cost_runs
      (run_id, fiscal_year, fiscal_period, fiscal_week, week_index, week_start, week_end,
       execution_status, calculation_version, snapshot_basis, composition_verified,
       source_revision, source_changed_at, source_refreshed_at, source_fingerprint, source_document)
      VALUES (%(run_id)s, %(year)s, %(period)s, %(week)s, %(week_index)s, %(week_start)s, %(week_end)s,
              'RUNNING', %(version)s, %(basis)s, %(verified)s, %(revision)s, %(changed_at)s,
              %(refreshed_at)s, %(fingerprint)s, %(document)s)''',
      dict(params, version=CALCULATION_VERSION, basis=basis, verified=basis == FROZEN,
           revision=state['revision'], changed_at=state['changed_at'], refreshed_at=state['refreshed_at'],
           fingerprint=source['fingerprint'], document=Json(source['document'])))


def stage_publication(db):
    # Use the original single calculation snapshot. Stage without indexes,
    # foreign keys or per-row protection triggers, then publish in FK order.
    import re
    stages = []
    def target(match):
        table, columns = match.groups()
        temp = 'stage_' + table
        db.execute(f'CREATE TEMP TABLE {temp} ON COMMIT DROP AS '
                   f'SELECT {columns} FROM reporting.{table} WITH NO DATA')
        stages.append((table, f'INSERT INTO reporting.{table} ({columns}) '
                        f'SELECT {columns} FROM pg_temp.{temp}'))
        return f'INSERT INTO pg_temp.{temp} ({columns})'
    staged = re.sub(r'INSERT INTO reporting\.(weekly_\w+)\s*\(([\w,\s]+)\)', target, PUBLISH_SQL)
    if [name for name, _ in stages] != [
            'weekly_ingredient_cost', 'weekly_recipe_cost',
            'weekly_recipe_ingredient_cost', 'weekly_menu_recipe_assignment']:
        raise ValueError('Unexpected snapshot SQL targets')
    return staged, stages


def publish_recipe_lines(db, statement):
    """Bound each FK-heavy statement without committing any partial week."""
    stage = 'pg_temp.stage_weekly_recipe_ingredient_cost'
    timed_execute(db, 'Index staged lines',
                  f'CREATE INDEX ON {stage} (restaurant_id, recipe_id, line_number)')
    db.execute(f'ANALYZE {stage}')
    db.execute(f'''SELECT restaurant_id, count(*) AS expected
                   FROM {stage} GROUP BY restaurant_id ORDER BY restaurant_id''')
    batches = db.fetchall()
    if not batches:
        raise ValueError('No staged recipe lines; publication refused')
    for number, batch in enumerate(batches, 1):
        store, expected = batch['restaurant_id'], batch['expected']
        label = (f'Publish weekly_recipe_ingredient_cost {number}/{len(batches)} '
                 f'restaurant={store} rows={expected}')
        timed_execute(db, label, statement + ' WHERE restaurant_id = %s'
                      ' ORDER BY recipe_id, line_number', (store,))
        if db.cur.rowcount != expected:
            raise ValueError(f'{label}: inserted row count mismatch')


def process_week(parameters, fiscal_week, *, dry_run=False, restaurant_id=None, backfill=False, now=None,
                 statement_timeout_seconds=DEFAULT_STATEMENT_TIMEOUT_SECONDS):
    if restaurant_id is not None and not dry_run:
        raise ValueError('Restaurant-specific calculation is restricted to --dry-run')
    params = dict(fiscal_week, run_id=uuid4(), restaurant_id=restaurant_id)
    basis = ESTIMATE if backfill else FROZEN
    failure = None
    print(f"Week {params['year']}/{params['period']}/{params['week']} "
          f"({'dry-run' if dry_run else 'publication'}), cutoff={params['week_end']}; "
          f"statement timeout={statement_timeout_seconds}s", flush=True)
    with DatabaseConnection(connection_parameters=parameters) as db:
        if dry_run:
            db.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY')
        configure_timeout(db, statement_timeout_seconds)
        if not dry_run:
            # READ COMMITTED ensures a waiter sees the winner after acquiring this lock.
            db.execute('SELECT pg_advisory_xact_lock(%s)', (LOCK_KEY,))
            db.execute(SOURCE_TABLE_LOCK)
        db.execute('''SELECT run_id, snapshot_basis FROM reporting.weekly_cost_runs
                      WHERE fiscal_year=%s AND fiscal_period=%s AND fiscal_week=%s
                      AND execution_status='PUBLISHED' ''',
                   (params['year'], params['period'], params['week']))
        published = db.fetchone()
        if published:
            print(f"Week {params['year']}/{params['period']}/{params['week']} already published "
                  f"({published['snapshot_basis']}); skipped.")
            return {'skipped': True}
        now = now or datetime.now(ZoneInfo('America/New_York'))
        # Every effective source write must update this row before committing.
        # Holding FOR SHARE keeps committed sources stable without source write grants.
        db.execute('SELECT * FROM reporting.weekly_cost_source_state WHERE id' +
                   ('' if dry_run else ' FOR SHARE'))
        state = db.fetchone()
        if not state:
            raise ValueError('Missing weekly cost provenance state')
        timed_execute(db, 'Source provenance', SOURCE_SQL)
        source = db.fetchone()
        validate_source(state, source['fingerprint'], fiscal_week, now, backfill or dry_run)
        if dry_run and not backfill:
            try:
                validate_source(state, source['fingerprint'], fiscal_week, now, False)
            except ValueError as error:
                basis = ESTIMATE
                print(f'Preview only; frozen publication unavailable: {error}')
        # Recheck fiscal validity within each week transaction (including direct callers).
        db.execute(CALENDAR_SQL)
        checked = select_weeks(db.fetchall(), now.date(), year=params['year'], periods=[params['period']],
                               week=params['week'], backfill=backfill)
        if any(checked[0][k] != params[k] for k in ('week_start', 'week_end', 'week_index')):
            raise ValueError('Fiscal calendar changed during execution')
        if not dry_run:
            insert_run(db, params, state, source, basis)
            db.execute('SAVEPOINT snapshot_calculation')
        try:
            writes, stages = ('', []) if dry_run else stage_publication(db)
            query = CALCULATE_SQL + writes + SUMMARY_SQL
            timed_execute(db, 'Ingredient and recipe calculation', query, params)
            summary = dict(db.fetchone())
            if not summary['restaurants_processed'] or not summary['recipe_records']:
                raise ValueError('No eligible restaurants or recipes; publication refused')
            if not dry_run:
                for table, statement in stages:
                    if table == 'weekly_recipe_ingredient_cost':
                        publish_recipe_lines(db, statement)
                    else:
                        timed_execute(db, 'Publish ' + table, statement)
                db.execute('''UPDATE reporting.weekly_cost_runs SET execution_status='PUBLISHED',
                  completed_at=clock_timestamp(), restaurants_processed=%(restaurants_processed)s,
                  ingredient_records=%(ingredient_records)s, recipe_records=%(recipe_records)s,
                  complete_recipe_count=%(complete_recipe_count)s,
                  incomplete_recipe_count=%(incomplete_recipe_count)s, missing_price_count=%(missing_price_count)s,
                  cost_source_distribution=%(distribution)s WHERE run_id=%(run_id)s''',
                  dict(summary, run_id=params['run_id'], distribution=Json(summary['cost_source_distribution'])))
        except Exception as error:
            if dry_run:
                raise
            db.execute('ROLLBACK TO SAVEPOINT snapshot_calculation')
            db.execute('''UPDATE reporting.weekly_cost_runs SET execution_status='FAILED',
                          completed_at=clock_timestamp(), failure_code=%s WHERE run_id=%s''',
                       (getattr(error, 'pgcode', None) or type(error).__name__, params['run_id']))
            failure = error
    if failure:
        raise failure
    print(f"{'Dry run' if dry_run else 'Published'} {params['year']}/{params['period']}/{params['week']} "
          f"{basis} run_id={params['run_id']}: {json.dumps(summary, default=str, sort_keys=True)}")
    return summary


def validate_correction_window(fiscal_week, now):
    days = (now.astimezone(ZoneInfo('America/New_York')).date() - fiscal_week['week_end']).days
    if not 1 <= days <= 6:
        raise ValueError('Published week is outside the six-day correction window')


def print_correction_sample(change):
    old, new = change['previous'], change['proposed']
    if change['table'] == 'weekly_recipe_ingredient_cost':
        return
    recipe = change['table'] == 'weekly_recipe_cost'
    field = 'recipe_cost' if recipe else 'selected_unit_cost'
    difference = None if old[field] is None or new[field] is None else new[field] - old[field]
    print(json.dumps(dict(record=change['table'], restaurant_id=old['restaurant_id'],
        name=old['recipe_name' if recipe else 'item_name'],
        id=old['recipe_id' if recipe else 'item_id'], previous_cost=old[field],
        proposed_cost=new[field], difference=difference,
        previous_source=old.get('cost_source'), proposed_source=new.get('cost_source'),
        previous_invoice_cost=old.get('invoice_unit_cost'), proposed_invoice_cost=new.get('invoice_unit_cost'),
        previous_status=old['calculation_status'], proposed_status=new['calculation_status'],
        previous_complete=old.get('recipe_complete'), proposed_complete=new.get('recipe_complete'),
        previous_known_subtotal=old.get('known_subtotal'), proposed_known_subtotal=new.get('known_subtotal'),
        inventory_masks_corrected_invoice=change['inventory_masks_invoice']), default=str, sort_keys=True))


def preview_correction(db, query, params, report_path=None):
    """Stream only changed rows in a read-only transaction, without aggregating JSON."""
    print('  Correction comparison: starting', flush=True)
    started = perf_counter()
    counts = {}
    samples = 0
    report = None
    try:
        if report_path is not None:
            report = Path(report_path).open('w', encoding='utf-8')
        db.execute('DECLARE weekly_correction_preview NO SCROLL CURSOR FOR '
                   'SELECT to_jsonb(change)::text AS record FROM (' + query + ') change', params)
        while True:
            db.execute('FETCH FORWARD 500 FROM weekly_correction_preview')
            rows = db.fetchall()
            if not rows:
                break
            for row in rows:
                raw = row['record']
                if report:
                    report.write(raw + '\n')
                change = json.loads(raw, parse_float=Decimal)
                table = change['table']
                counts[table] = counts.get(table, 0) + 1
                if samples < CORRECTION_SAMPLE_LIMIT and table != 'weekly_recipe_ingredient_cost':
                    print_correction_sample(change)
                    samples += 1
            if sum(counts.values()) % 10000 < len(rows):
                print(f"  Correction comparison: {sum(counts.values())} changed rows", flush=True)
        db.execute('CLOSE weekly_correction_preview')
    finally:
        if report:
            report.close()
    print(f'  Correction comparison: finished in {perf_counter() - started:.1f}s; '
          f'{sum(counts.values())} changed rows; by table={json.dumps(counts, sort_keys=True)}', flush=True)
    if report_path is not None:
        print(f'  Full changed-row report: {report_path}')
    elif sum(counts.values()) > samples:
        print('  Preview shows a sample; use --changes-report with --dry-run for all changed rows.')
    return sum(counts.values())


def correct_week(parameters, fiscal_week, *, dry_run=False, restaurant_id=None, reason=None,
                 changes_report=None,
                 statement_timeout_seconds=DEFAULT_STATEMENT_TIMEOUT_SECONDS):
    if not dry_run and (not reason or not reason.strip()):
        raise ValueError('--reason is required to publish a correction')
    with DatabaseConnection(connection_parameters=parameters) as db:
        if dry_run:
            db.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY')
        configure_timeout(db, statement_timeout_seconds)
        if not dry_run:
            db.execute('SELECT pg_advisory_xact_lock(%s)', (LOCK_KEY,))
        db.execute("SELECT clock_timestamp() AS now")
        now = db.fetchone()['now']
        db.execute(CALENDAR_SQL)
        checked = select_weeks(db.fetchall(), now.astimezone(ZoneInfo('America/New_York')).date(),
                               year=fiscal_week['year'], periods=[fiscal_week['period']],
                               week=fiscal_week['week'], backfill=True)[0]
        validate_correction_window(checked, now)
        db.execute("""SELECT run_id, week_end FROM reporting.weekly_cost_runs
                      WHERE fiscal_year=%s AND fiscal_period=%s AND fiscal_week=%s
                        AND execution_status='PUBLISHED'""",
                   (checked['year'], checked['period'], checked['week']))
        original = db.fetchone()
        if not original:
            raise ValueError('Correction requires an existing published weekly snapshot')
        if original['week_end'] != checked['week_end']:
            raise ValueError('Fiscal calendar no longer matches the published cutoff')
        db.execute('SELECT reporting.check_weekly_correction_window(%s)', (original['run_id'],))
        if restaurant_id is not None:
            db.execute('SELECT 1 FROM reporting.weekly_recipe_cost WHERE run_id=%s AND restaurant_id=%s LIMIT 1',
                       (original['run_id'], restaurant_id))
            if not db.fetchone():
                raise ValueError('Restaurant is absent from the published snapshot')
        params = dict(checked, original_run_id=original['run_id'], restaurant_id=restaurant_id)
        query = load_cost_sql('correct.sql')
        if dry_run:
            changed_count = preview_correction(db, query, params, changes_report)
        else:
            # The large payload stays on the server. No JSON literal or bound
            # parameter containing audit rows appears in the logged SQL text.
            timed_execute(db, 'Correction comparison',
                          'CREATE TEMP TABLE weekly_correction_input ON COMMIT DROP AS ' + query,
                          params)
            db.execute('''SELECT "table", count(*) AS records
                          FROM pg_temp.weekly_correction_input GROUP BY "table"''')
            counts = {row['table']: row['records'] for row in db.fetchall()}
            changed_count = sum(counts.values())
            print(f'  Correction comparison: {changed_count} changed rows; '
                  f'by table={json.dumps(counts, sort_keys=True)}', flush=True)
            db.execute('''SELECT to_jsonb(change)::text AS record
                          FROM pg_temp.weekly_correction_input change LIMIT %s''',
                       (CORRECTION_SAMPLE_LIMIT,))
            for row in db.fetchall():
                print_correction_sample(json.loads(row['record'], parse_float=Decimal))
        if not changed_count:
            print('No changed records; correction skipped.')
            return {'skipped': True}
        correction_id = uuid4()
        if not dry_run:
            notice_count = len(db.conn.notices)
            timed_execute(db, 'Correction publication',
                          'SELECT reporting.publish_weekly_correction(%s,%s,%s,NULL::jsonb)',
                          (original['run_id'], correction_id, reason.strip()))
            for notice in db.conn.notices[notice_count:]:
                print('  ' + notice.strip(), flush=True)
        print(f"{'Dry run' if dry_run else 'Published correction'}: {changed_count} changed records; "
              f"original_run_id={original['run_id']}" +
              ('' if dry_run else f'; correction_id={correction_id}'))
        return {'changed_records': changed_count, 'dry_run': dry_run}


def _run_daily(options):
    """Daily policy: publish once when eligible; never implicitly correct or backfill."""
    from src.maintenance_results import ModuleResult
    parameters = load_database_parameters()
    now = datetime.now(ZoneInfo('America/New_York'))
    with DatabaseConnection(connection_parameters=parameters) as db:
        db.execute('SET TRANSACTION READ ONLY')
        configure_timeout(db, DEFAULT_STATEMENT_TIMEOUT_SECONDS)
        db.execute(CALENDAR_SQL)
        fiscal_week = select_weeks(db.fetchall(), now.date())[0]
        db.execute("""SELECT run_id FROM reporting.weekly_cost_runs
                      WHERE fiscal_year=%s AND fiscal_period=%s AND fiscal_week=%s
                        AND execution_status='PUBLISHED'""",
                   (fiscal_week['year'], fiscal_week['period'], fiscal_week['week']))
        published = db.fetchone()
    metrics = {'Fiscal week': f"{fiscal_week['year']}/{fiscal_week['period']}/{fiscal_week['week']}",
               'Historical locked weeks modified': 0}
    if published:
        return ModuleResult('weekly-recipe-costs', metrics={**metrics, 'Weeks published': 0},
                            warnings=['Week already published; explicit --correct with an audit reason is required for eligible price corrections.'])
    if now.weekday() != 2 and not options.dry_run:
        return ModuleResult('weekly-recipe-costs', 'SKIPPED', metrics=metrics,
                            warnings=['No published snapshot for the latest completed week. Frozen publication is Wednesday-only; review explicit backfill policy.'])
    summary = process_week(parameters, fiscal_week, dry_run=options.dry_run, now=now)
    return ModuleResult('weekly-recipe-costs', metrics={**metrics, **summary,
                        'Weeks published': int(not options.dry_run and not summary.get('skipped'))})

def run_module(options):
    from src.maintenance_results import ModuleResult
    try:
        return _run_daily(options)
    except (ValueError, ConfigurationError) as error:
        return ModuleResult('weekly-recipe-costs', 'FAILED', errors=[str(error)])


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dry-run', action='store_true')
    parser.add_argument('--correct', action='store_true', help='Correct published prices within six days')
    parser.add_argument('--reason', help='Required audit reason for correction publication')
    parser.add_argument('--changes-report', type=Path,
                        help='Write all changed correction rows as JSON lines during --correct --dry-run')
    parser.add_argument('--year', type=int)
    parser.add_argument('--period', type=int, nargs='+', help='One or more fiscal periods')
    parser.add_argument('--week', type=int)
    parser.add_argument('--restaurant-id', type=int)
    parser.add_argument('--statement-timeout-seconds', type=int,
                        default=DEFAULT_STATEMENT_TIMEOUT_SECONDS,
                        help='Maximum duration per SQL statement (default: 300 seconds)')
    parser.add_argument('--backfill', action='store_true', help='Current recipes at historical prices; estimates')
    args = parser.parse_args(argv)
    if args.statement_timeout_seconds <= 0:
        parser.error('--statement-timeout-seconds must be positive')
    if args.correct and (args.backfill or args.year is None or not args.period or len(args.period) != 1 or args.week is None):
        parser.error('--correct requires explicit --year, one --period and --week; excludes --backfill')
    if args.correct and not args.dry_run and (not args.reason or not args.reason.strip()):
        parser.error('--correct publication requires --reason')
    if args.reason and not args.correct:
        parser.error('--reason requires --correct')
    if args.changes_report and not (args.correct and args.dry_run):
        parser.error('--changes-report requires --correct --dry-run')
    if args.restaurant_id is not None and not args.dry_run and not args.correct:
        parser.error('--restaurant-id requires --dry-run')
    try:
        parameters = load_database_parameters()
        now = datetime.now(ZoneInfo('America/New_York'))
        with DatabaseConnection(connection_parameters=parameters) as db:
            db.execute('SET TRANSACTION READ ONLY')
            configure_timeout(db, args.statement_timeout_seconds)
            db.execute(CALENDAR_SQL)
            weeks = select_weeks(db.fetchall(), now.date(), year=args.year, periods=args.period,
                                 week=args.week, backfill=args.backfill or args.correct)
        for fiscal_week in weeks:
            if args.correct:
                correct_week(parameters, fiscal_week, dry_run=args.dry_run, restaurant_id=args.restaurant_id,
                             reason=args.reason, changes_report=args.changes_report,
                             statement_timeout_seconds=args.statement_timeout_seconds)
                continue
            process_week(parameters, fiscal_week, dry_run=args.dry_run, restaurant_id=args.restaurant_id,
                         backfill=args.backfill, statement_timeout_seconds=args.statement_timeout_seconds)
    except KeyboardInterrupt:
        print('Weekly cost processing canceled; no partial week published. '
              'Earlier completed weeks remain published.', file=sys.stderr)
        return 130
    except (ValueError, ConfigurationError) as error:
        print(f'Weekly cost validation failed: {error}', file=sys.stderr)
        return 1
    except (ConnectionError, psycopg2.Error, OSError) as error:
        if getattr(error, 'pgcode', None) == '57014':
            print('Weekly cost statement timed out or was canceled. See the last reported stage; '
                  'check blocking and the last stage before retrying.', file=sys.stderr)
        print(f'Weekly cost processing failed ({type(error).__name__}, '
              f'SQLSTATE {getattr(error, "pgcode", None) or "unavailable"}). '
              'No partial week published; verify V2 migration, privileges and source refresh.', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
