"""Opt-in bulk correction benchmark against disposable PostgreSQL only.

Run with WEEKLY_COST_TEST_PG_SOCKET and WEEKLY_COST_BULK_PG_LOG set to the
isolated server's socket and stderr log. Never point this test at production.
"""
import json
import os
from pathlib import Path
import sys
from time import perf_counter
import unittest
from uuid import uuid4

from db_utils.dbconnect import DatabaseConnection
from test_weekly_recipe_costs import WeeklyCostPostgresTests, calendar_week
from src import update_weekly_recipe_costs as costs


def high_water_kb(pid):
    for line in Path(f'/proc/{pid}/status').read_text().splitlines():
        if line.startswith('VmHWM:'):
            return int(line.split()[1])
    return None


@unittest.skipUnless(os.environ.get('WEEKLY_COST_BULK_PG_LOG'),
                     'Requires isolated PostgreSQL log path')
class BulkCorrectionTests(WeeklyCostPostgresTests):
    def test_twenty_thousand_changes_are_bounded_and_atomic(self):
        record_count = int(os.environ.get('WEEKLY_COST_BULK_COUNT', '20000'))
        log_path = Path(os.environ['WEEKLY_COST_BULK_PG_LOG'])
        self.assertTrue(str(log_path).startswith('/tmp/weekly-cost-'))
        self.invoice(4)
        self.execute('''INSERT INTO r365.purchase_items (id,name,reporting_uom_id)
            SELECT ('00000000-0000-0000-0000-' || lpad(to_hex(n),12,'0'))::uuid,
                   'Bulk item ' || n, %s
            FROM generate_series(10000,%s) n''', (self.uom, 9999 + record_count))
        self.execute('''INSERT INTO reporting.test_purchases
            (restaurant_id,item_id,reporting_uom_id,date,amount,quantity)
            SELECT 1,id,%s,'2026-12-15',4,1 FROM r365.purchase_items
            WHERE name LIKE 'Bulk item %%' ''', (self.uom,))
        self.refresh()
        self.execute("""UPDATE reporting.weekly_cost_source_state
            SET changed_at='2026-12-09 12:00-05', refreshed_at='2026-12-09 12:01-05'""")
        self.run_week(statement_timeout_seconds=600)
        target = self.execute('''SELECT run_id FROM reporting.weekly_cost_runs
            WHERE execution_status='PUBLISHED' ''')[0][0]
        # Only the disposable database clock is fixed for the historical window.
        window = self.execute("SELECT pg_get_functiondef('reporting.check_weekly_correction_window(uuid)'::regprocedure)")[0][0]
        self.execute(window.replace('clock_timestamp()', "'2026-12-16 12:00-05'::timestamptz"))
        self.execute("""UPDATE reporting.test_purchases SET amount=5
            WHERE item_id IN (SELECT id FROM r365.purchase_items
                              WHERE name LIKE 'Bulk item %')""")

        with DatabaseConnection(connection_parameters=self.params) as db:
            db.execute('SELECT temp_bytes FROM pg_stat_database WHERE datname=current_database()')
            temp_before = db.fetchone()['temp_bytes']
        log_before = log_path.stat().st_size
        correction = uuid4()
        with DatabaseConnection(connection_parameters=self.params) as db:
            if os.environ.get('WEEKLY_COST_BULK_EXPLAIN'):
                db.execute("LOAD 'auto_explain'")
                db.execute("SET auto_explain.log_min_duration='100ms'")
                db.execute('SET auto_explain.log_nested_statements=on')
                db.execute('SET auto_explain.log_analyze=on')
                db.execute('SET auto_explain.log_buffers=on')
                db.execute('SET auto_explain.log_timing=off')
            db.execute("SET log_min_duration_statement='1000ms'")
            db.execute("SET log_temp_files='65536kB'")
            db.execute("SET log_statement='none'")
            backend_pid = db.conn.get_backend_pid()
            started = perf_counter()
            db.execute('CREATE TEMP TABLE weekly_correction_input ON COMMIT DROP AS ' +
                       costs.load_cost_sql('correct.sql'),
                       dict(calendar_week(), original_run_id=target, restaurant_id=None))
            comparison_seconds = perf_counter() - started
            db.execute('SELECT count(*) AS n FROM pg_temp.weekly_correction_input')
            self.assertEqual(db.fetchone()['n'], record_count)
            db.execute('''SELECT pg_total_relation_size(
                'pg_temp.weekly_correction_input'::regclass) AS bytes''')
            input_bytes = db.fetchone()['bytes']
            started = perf_counter()
            db.execute('SELECT reporting.publish_weekly_correction(%s,%s,%s,NULL::jsonb)',
                       (target, correction, 'Bulk performance test'))
            publication_seconds = perf_counter() - started
            db.execute('''SELECT pg_total_relation_size(
                'pg_temp.weekly_correction_authorized'::regclass) AS bytes''')
            authorized_bytes = db.fetchone()['bytes']
            backend_hwm_kb = high_water_kb(backend_pid)
            notices = [notice.strip() for notice in db.conn.notices]

        with DatabaseConnection(connection_parameters=self.params) as db:
            db.execute('SELECT pg_stat_clear_snapshot()')
            db.execute('SELECT temp_bytes FROM pg_stat_database WHERE datname=current_database()')
            temp_after = db.fetchone()['temp_bytes']
        log_growth_bytes = log_path.stat().st_size - log_before
        audit = self.execute('''SELECT jsonb_array_length(changes), calculation_version
            FROM reporting.weekly_cost_corrections WHERE correction_id=%s''', (correction,))
        self.assertEqual(audit, [(record_count, 'weekly-cost-v3-company-average')])
        self.assertEqual(self.execute('''SELECT count(*) FROM reporting.weekly_ingredient_cost
            WHERE item_name LIKE 'Bulk item %%' AND selected_unit_cost=5
              AND invoice_unit_cost=5'''), [(record_count,)])
        with self.assertRaises(Exception):
            with DatabaseConnection(connection_parameters=self.params) as db:
                db.execute('''CREATE TEMP TABLE weekly_correction_input ON COMMIT DROP AS
                    SELECT 'weekly_ingredient_cost'::text AS "table", to_jsonb(i) AS previous,
                           to_jsonb(i) || jsonb_build_object('item_name','Tampered') AS proposed,
                           false AS inventory_masks_invoice, true AS changed
                    FROM reporting.weekly_ingredient_cost i
                    WHERE i.run_id=%s AND i.item_name LIKE 'Bulk item %%' LIMIT 1''', (target,))
                db.execute('SELECT reporting.publish_weekly_correction(%s,%s,%s,NULL::jsonb)',
                           (target,uuid4(),'Invalid bulk retry'))
        self.assertEqual(self.execute('''SELECT count(*) FROM reporting.weekly_cost_corrections
            WHERE original_run_id=%s''', (target,)), [(1,)])

        metrics = dict(changed_records=record_count,
                       comparison_seconds=round(comparison_seconds, 3),
                       publication_seconds=round(publication_seconds, 3),
                       temp_bytes_written=temp_after - temp_before,
                       staged_relation_bytes=input_bytes + authorized_bytes,
                       postgres_backend_high_water_kb=backend_hwm_kb,
                       log_growth_bytes=log_growth_bytes,
                       audit_records=audit[0][0], notices=notices)
        print('BULK_CORRECTION_METRICS ' + json.dumps(metrics, sort_keys=True),
              file=sys.stderr, flush=True)
        self.assertLess(log_growth_bytes, 1024 * 1024)
        self.assertLess(temp_after - temp_before, 512 * 1024 * 1024)
        self.assertLess(publication_seconds, 180)


def load_tests(loader, tests, pattern):
    return unittest.TestSuite(BulkCorrectionTests(name)
                              for name in BulkCorrectionTests.__dict__
                              if name.startswith('test_'))
