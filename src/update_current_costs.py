"""Replace DataMart V2 current costs without modifying published fiscal history."""
from datetime import datetime
from uuid import uuid4
from zoneinfo import ZoneInfo

from src import update_weekly_recipe_costs as weekly
from src.maintenance_results import ModuleResult


def run_module(options):
    if options.dry_run:
        return ModuleResult('current-costs', warnings=[
            'Preview only. Costs require committed CSVs and refreshed reporting.'])
    today = datetime.now(ZoneInfo('America/New_York')).date()
    with weekly.DatabaseConnection(connection_parameters=weekly.load_database_parameters()) as db:
        weekly.configure_timeout(db, weekly.DEFAULT_STATEMENT_TIMEOUT_SECONDS)
        db.execute('SELECT pg_advisory_xact_lock(%s)', (weekly.LOCK_KEY,))
        db.execute('SELECT * FROM reporting.weekly_cost_source_state WHERE id FOR SHARE')
        state = db.fetchone()
        db.execute(weekly.SOURCE_SQL)
        weekly.validate_source(state, db.fetchone()['fingerprint'], None, None, True)
        db.execute("""SELECT year,period,week,week_index,week_start,week_end
                      FROM core.calendar WHERE date=%s""", (today,))
        week = db.fetchone()
        if not week:
            raise ValueError('Missing current fiscal calendar date')
        params = dict(week, run_id=uuid4(), restaurant_id=None, week_end=today, price_cutoff=today)
        writes, stages = weekly.stage_publication(db)
        weekly.timed_execute(db, 'Calculate provisional batch', weekly.CALCULATE_SQL + writes +
                             weekly.SUMMARY_SQL, params)
        summary = dict(db.fetchone())
        for table, statement in stages[:2]:
            current = 'reporting.' + table.replace('weekly_', 'current_', 1)
            db.execute('DELETE FROM ' + current)
            db.execute('UPDATE pg_temp.stage_' + table + ' SET week_end=%s', (week['week_end'],))
            sql = statement.replace('reporting.' + table, current, 1)
            sql = sql.replace('(', '(as_of_date, ', 1).replace('SELECT ', 'SELECT %s, ', 1)
            db.execute(sql, (today,))
        if not summary['recipe_records'] or not summary['ingredient_records']:
            raise ValueError('Empty current batch refused')
    return ModuleResult('current-costs', metrics=summary)
