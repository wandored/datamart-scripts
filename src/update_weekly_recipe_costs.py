"""Recalculate fiscal costs using current recipes at historical ingredient prices."""

import argparse
from datetime import datetime, timedelta
import json
import sys
from time import perf_counter
from uuid import uuid4
from zoneinfo import ZoneInfo

import psycopg2
from psycopg2.extras import Json

from db_utils.dbconnect import DatabaseConnection
from db_utils.v2_config import ConfigurationError, load_database_parameters
from src.weekly_cost_source import LOCK_KEY, SOURCE_SQL, SQL_ROOT

CALCULATION_VERSION = 'weekly-cost-v4-repeatable'
DEFAULT_STATEMENT_TIMEOUT_SECONDS = 300
FROZEN = 'FROZEN_WEEKLY_SNAPSHOT'
ESTIMATE = 'CURRENT_RECIPE_HISTORICAL_PRICES'
CALCULATE_SQL = (SQL_ROOT / 'calculate.sql').read_text().replace(
    '\n-- COMPANY_PRICES\n', (SQL_ROOT / 'company_prices.sql').read_text())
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


def select_weeks(rows, today, *, year=None, periods=None, week=None, backfill=False,
                 current_week=False):
    """Resolve date/explicit selectors against the authoritative fiscal calendar.

    backfill is retained as a deprecated no-op for existing callers.
    """
    if (periods or week is not None) and year is None:
        raise ValueError('--year is required for fiscal selectors')
    if week is not None and (not periods or len(periods) != 1):
        raise ValueError('--week requires exactly one --period')
    if current_week and year is not None:
        raise ValueError('--current-week cannot be combined with fiscal selectors')
    target = today if current_week else today - timedelta(days=3)
    selected = [r for r in rows if r['year'] == year
                and (not periods or r['period'] in periods)
                and (week is None or r['week'] == week)] if year is not None else [
                    r for r in rows if r['week_start'] <= target <= r['week_end']]
    if not selected or (periods and set(periods) - {r['period'] for r in selected}):
        raise ValueError('Requested fiscal range is absent from core.calendar')
    selected = [r for r in selected if r['week_start'] <= today]
    if not selected:
        raise ValueError('Requested range contains only future fiscal weeks')
    for row in selected:
        if (row['days'] != 7 or row['distinct_days'] != 7 or row['indexes'] != 1
                or not row['valid_bounds'] or not row['matching_bounds']
                or (row['week_end'] - row['week_start']).days != 6
                or row['week_start'].weekday() != 2 or row['week_end'].weekday() != 1):
            raise ValueError('Fiscal week is not a complete Wednesday–Tuesday calendar range')
    return sorted(selected, key=lambda r: r['week_start'])


def validate_source(state, fingerprint, fiscal_week=None, now=None, backfill=False):
    if (not state or state['refreshed_at'] is None
            or state['refreshed_revision'] != state['revision']
            or state['source_fingerprint'] != fingerprint):
        raise ValueError('Recipe reporting provenance is stale; run src.refresh_reporting first')


def insert_run(db, params, state, source, basis):
    db.execute('''INSERT INTO reporting.weekly_cost_runs
      (run_id, fiscal_year, fiscal_period, fiscal_week, week_index, week_start, week_end,
       execution_status, calculation_version, snapshot_basis, composition_verified,
       source_revision, source_changed_at, source_refreshed_at, source_fingerprint, source_document, price_cutoff)
      VALUES (%(run_id)s, %(year)s, %(period)s, %(week)s, %(week_index)s, %(week_start)s, %(week_end)s,
              'RUNNING', %(version)s, %(basis)s, %(verified)s, %(revision)s, %(changed_at)s,
              %(refreshed_at)s, %(fingerprint)s, %(document)s, %(price_cutoff)s)''',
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
                 statement_timeout_seconds=DEFAULT_STATEMENT_TIMEOUT_SECONDS, verbose=False):
    if restaurant_id is not None and not dry_run:
        raise ValueError('Restaurant-specific calculation is restricted to --dry-run')
    params = dict(fiscal_week, run_id=uuid4(), restaurant_id=restaurant_id)
    basis = ESTIMATE
    failure = None
    print(f"Week {params['year']}/{params['period']}/{params['week']} "
          f"({'dry-run' if dry_run else 'publication'}), week_end={params['week_end']}; "
          f"statement timeout={statement_timeout_seconds}s", flush=True)
    with DatabaseConnection(connection_parameters=parameters) as db:
        if dry_run:
            db.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY')
        configure_timeout(db, statement_timeout_seconds)
        if not dry_run:
            # READ COMMITTED ensures a waiter sees the winner after acquiring this lock.
            db.execute('SELECT pg_advisory_xact_lock(%s)', (LOCK_KEY,))
            db.execute(SOURCE_TABLE_LOCK)
        now = (now or datetime.now(ZoneInfo('America/New_York'))).astimezone(ZoneInfo('America/New_York'))
        params['price_cutoff'] = min(now.date(), params['week_end'])
        print(f"  Effective price cutoff: {params['price_cutoff']}", flush=True)
        # Every effective source write must update this row before committing.
        # Holding FOR SHARE keeps committed sources stable without source write grants.
        db.execute('SELECT * FROM reporting.weekly_cost_source_state WHERE id' +
                   ('' if dry_run else ' FOR SHARE'))
        state = db.fetchone()
        if not state:
            raise ValueError('Missing weekly cost provenance state')
        timed_execute(db, 'Source provenance', SOURCE_SQL)
        source = db.fetchone()
        validate_source(state, source['fingerprint'])
        # Recheck fiscal validity within each week transaction (including direct callers).
        db.execute(CALENDAR_SQL)
        checked = select_weeks(db.fetchall(), now.date(), year=params['year'], periods=[params['period']],
                               week=params['week'])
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
            if summary['recipe_records'] != summary['expected_recipe_records']:
                raise ValueError('Mapped recipe coverage is incomplete; publication refused')
            if not summary['restaurants_processed'] or not summary['recipe_records']:
                raise ValueError('No eligible restaurants or recipes; publication refused')
            if not dry_run:
                for table, statement in stages:
                    if table == 'weekly_recipe_ingredient_cost':
                        publish_recipe_lines(db, statement)
                    else:
                        timed_execute(db, 'Publish ' + table, statement)
                        expected = summary[{'weekly_ingredient_cost': 'ingredient_records',
                                            'weekly_recipe_cost': 'recipe_records',
                                            'weekly_menu_recipe_assignment': 'assignment_records'}[table]]
                        if db.cur.rowcount != expected:
                            raise ValueError(f'{table}: inserted row count mismatch')
                db.execute('SELECT reporting.supersede_weekly_publication(%s)', (params['run_id'],))
                db.execute('''UPDATE reporting.weekly_cost_runs SET execution_status='PUBLISHED',
                  is_current=true, price_cutoff=%(price_cutoff)s,
                  completed_at=clock_timestamp(), restaurants_processed=%(restaurants_processed)s,
                  ingredient_records=%(ingredient_records)s, recipe_records=%(recipe_records)s,
                  complete_recipe_count=%(complete_recipe_count)s,
                  incomplete_recipe_count=%(incomplete_recipe_count)s, missing_price_count=%(missing_price_count)s,
                  cost_source_distribution=%(distribution)s WHERE run_id=%(run_id)s''',
                  dict(summary, run_id=params['run_id'], price_cutoff=params['price_cutoff'], distribution=Json(summary['cost_source_distribution'])))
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
          f"{basis} run_id={params['run_id']}")
    if verbose:
        print(json.dumps(summary, default=str, sort_keys=True))
    return summary


def correct_week(parameters, fiscal_week, *, dry_run=False, restaurant_id=None, reason=None,
                 statement_timeout_seconds=DEFAULT_STATEMENT_TIMEOUT_SECONDS):
    """Deprecated compatibility entry point: perform a complete recalculation."""
    return process_week(parameters, fiscal_week, dry_run=dry_run, restaurant_id=restaurant_id,
                        statement_timeout_seconds=statement_timeout_seconds)


def _run_daily(options):
    from src.maintenance_results import ModuleResult
    parameters = load_database_parameters()
    now = datetime.now(ZoneInfo('America/New_York'))
    with DatabaseConnection(connection_parameters=parameters) as db:
        db.execute('SET TRANSACTION READ ONLY')
        configure_timeout(db, DEFAULT_STATEMENT_TIMEOUT_SECONDS)
        db.execute(CALENDAR_SQL)
        weeks = select_weeks(db.fetchall(), now.date(), year=options.year,
                             periods=options.periods, week=options.week,
                             current_week=options.current_week)
    summaries = []
    for fiscal_week in weeks:
        summary = process_week(parameters, fiscal_week, dry_run=options.dry_run, now=now, verbose=options.verbose)
        summaries.append({**summary, 'Fiscal week':
                          f"{fiscal_week['year']}/{fiscal_week['period']}/{fiscal_week['week']}"})
    return ModuleResult('weekly-recipe-costs', metrics={
        'Weeks published': 0 if options.dry_run else len(summaries),
        'Week results': summaries})

def run_module(options):
    from src.maintenance_results import ModuleResult
    try:
        return _run_daily(options)
    except (ValueError, ConfigurationError) as error:
        return ModuleResult('weekly-recipe-costs', 'FAILED', errors=[str(error)])


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dry-run', action='store_true')
    parser.add_argument('--verbose', action='store_true')
    parser.add_argument('--correct', action='store_true', help='Deprecated alias for full recalculation')
    parser.add_argument('--reason', help='Deprecated; no reason is required for recalculation')
    parser.add_argument('--current-week', action='store_true')
    parser.add_argument('--year', type=int)
    parser.add_argument('--period', type=int, nargs='+', help='One or more fiscal periods')
    parser.add_argument('--week', type=int)
    parser.add_argument('--restaurant-id', type=int)
    parser.add_argument('--statement-timeout-seconds', type=int,
                        default=DEFAULT_STATEMENT_TIMEOUT_SECONDS,
                        help='Maximum duration per SQL statement (default: 300 seconds)')
    parser.add_argument('--backfill', action='store_true', help='Deprecated no-op; all historical ranges are recalculable')
    args = parser.parse_args(argv)
    if args.statement_timeout_seconds <= 0:
        parser.error('--statement-timeout-seconds must be positive')
    if args.restaurant_id is not None and not args.dry_run:
        parser.error('--restaurant-id requires --dry-run')
    if args.backfill or args.correct or args.reason:
        print('WARNING: --backfill, --correct and --reason are deprecated; using normal full recalculation.')
    try:
        parameters = load_database_parameters()
        now = datetime.now(ZoneInfo('America/New_York'))
        with DatabaseConnection(connection_parameters=parameters) as db:
            db.execute('SET TRANSACTION READ ONLY')
            configure_timeout(db, args.statement_timeout_seconds)
            db.execute(CALENDAR_SQL)
            weeks = select_weeks(db.fetchall(), now.date(), year=args.year, periods=args.period,
                                 week=args.week, current_week=args.current_week)
        for fiscal_week in weeks:
            process_week(parameters, fiscal_week, dry_run=args.dry_run, restaurant_id=args.restaurant_id,
                         statement_timeout_seconds=args.statement_timeout_seconds, verbose=args.verbose)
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
