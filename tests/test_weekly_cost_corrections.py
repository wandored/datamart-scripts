"""Corrections run only against the isolated PostgreSQL fixture, never production."""
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime
from decimal import Decimal
import io
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
import unittest
from uuid import uuid4

from db_utils.dbconnect import DatabaseConnection
from test_weekly_recipe_costs import WeeklyCostPostgresTests, calendar_week, NY
from src import update_weekly_recipe_costs as costs


class CorrectionWindowTests(unittest.TestCase):
    def test_calendar_days_in_new_york(self):
        for day in (16, 17, 21):
            costs.validate_correction_window(calendar_week(), datetime(2026, 12, day, 23, 59, 59, tzinfo=NY))
        for day in (15, 22):
            with self.assertRaises(ValueError):
                costs.validate_correction_window(calendar_week(), datetime(2026, 12, day, tzinfo=NY))

    def test_cli_requires_explicit_selectors_and_reason(self):
        for args in (['--correct'], ['--correct','--year','2026','--period','13','--week','1'],
                     ['--correct','--year','2026','--period','13','--week','1','--backfill','--dry-run']):
            with patch.object(costs, 'load_database_parameters') as load, redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit):
                    costs.main(args)
                load.assert_not_called()
        with patch.object(costs, 'load_database_parameters') as load, redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit):
                costs.main(['--changes-report','/tmp/correction.jsonl'])
            load.assert_not_called()


class CorrectionPostgresTests(WeeklyCostPostgresTests):
    def prepare_correction(self, inventory=False):
        self.invoice(4)
        if inventory:
            self.inventory(9)
        self.run_week()
        self.window_definition = self.execute("SELECT pg_get_functiondef('reporting.check_weekly_correction_window(uuid)'::regprocedure)")[0][0]
        self.set_day(16)

    def set_day(self, day, hour=12):
        self.now = datetime(2026, 12, day, hour, 59, 59, tzinfo=NY)
        # Test-only clock replacement in a disposable database; production has no clock override.
        self.execute(self.window_definition.replace('clock_timestamp()', "'" + self.now.isoformat() + "'::timestamptz"))

    def correct(self, **kwargs):
        now = self.now
        class ClockConnection(DatabaseConnection):
            def execute(self, query, params=None, **options):
                if query == 'SELECT clock_timestamp() AS now':
                    return super().execute('SELECT %s::timestamptz AS now', (now,))
                return super().execute(query, params, **options)
        with patch.object(costs, 'DatabaseConnection', ClockConnection):
            return costs.correct_week(self.params, calendar_week(), reason='Correct vendor price', **kwargs)

    def change_price(self, price=6):
        self.execute('UPDATE reporting.test_purchases SET amount=%s WHERE restaurant_id=1', (price,))

    def test_correction_days_and_duplicate_retry(self):
        self.prepare_correction()
        for day, price in ((16,6), (17,7), (21,8)):
            self.set_day(day, 23)
            self.change_price(price)
            self.correct(restaurant_id=1)
            self.assertEqual(self.ingredient()[2], price)
            self.assertTrue(self.correct(restaurant_id=1)['skipped'])
        self.assertEqual(self.execute('SELECT count(*) FROM reporting.weekly_cost_corrections')[0][0],3)
        self.set_day(22)
        self.change_price(10)
        with self.assertRaisesRegex(ValueError, 'window'):
            self.correct()
        with self.assertRaises(Exception):
            self.execute("SELECT reporting.check_weekly_correction_window(run_id) FROM reporting.weekly_cost_runs")
        self.conn.rollback()
        self.assertEqual(self.ingredient()[2],8)

    def test_dry_run_conflict_future_purchase_and_audit(self):
        self.prepare_correction(inventory=True)
        old = self.execute('SELECT to_jsonb(t) FROM reporting.weekly_ingredient_cost t WHERE restaurant_id=1')[0][0]
        self.change_price()
        self.invoice(1000, day='2026-12-16')
        output = io.StringIO()
        with redirect_stdout(output):
            self.correct(dry_run=True, restaurant_id=1)
        self.assertIn('"inventory_masks_corrected_invoice": true', output.getvalue())
        self.assertIn('"previous_cost": 9', output.getvalue())
        self.assertIn('"proposed_cost": "6.', output.getvalue())
        self.assertEqual(self.ingredient()[2],9)
        self.assertEqual(self.execute('SELECT count(*) FROM reporting.weekly_cost_corrections')[0][0],0)
        self.correct(restaurant_id=1)
        self.assertEqual(self.ingredient()[2:], (Decimal(6),'INVOICE'))
        changes = self.execute('SELECT changes FROM reporting.weekly_cost_corrections')[0][0]
        self.assertIn(old, [c['previous'] for c in changes])
        self.assertTrue(self.correct()['skipped'])
        self.assertEqual(self.execute('SELECT count(*) FROM reporting.weekly_cost_runs')[0][0],1)

    def test_current_recipe_changes_ignored_and_normal_protection_retained(self):
        self.prepare_correction()
        original = self.execute('SELECT source_document FROM reporting.weekly_cost_runs')[0][0]
        self.execute('UPDATE r365.ingredients SET qty=100')
        self.execute("UPDATE r365.recipe_items SET name='Changed',yield_qty=10")
        self.change_price()
        self.correct()
        self.assertEqual(self.execute('SELECT recipe_cost FROM reporting.weekly_recipe_cost WHERE restaurant_id=1')[0][0],12)
        self.assertEqual(self.execute('SELECT source_document FROM reporting.weekly_cost_runs')[0][0],original)
        self.assertTrue(self.run_week()['skipped'])
        with self.assertRaises(Exception):
            self.execute('UPDATE reporting.weekly_recipe_cost SET recipe_cost=99')
        self.conn.rollback()

    def test_unchanged_and_reverted_invoice(self):
        self.prepare_correction(inventory=True)
        self.assertTrue(self.correct()['skipped'])
        self.change_price()
        self.correct()
        self.change_price(4)
        self.correct()
        self.assertEqual(self.ingredient()[2:], (Decimal(9), 'INVENTORY'))
        self.assertTrue(self.correct()['skipped'])

    def test_transaction_rollback(self):
        self.prepare_correction()
        self.change_price()
        self.execute("""CREATE FUNCTION reporting.fail_correction() RETURNS trigger LANGUAGE plpgsql AS $$
          BEGIN RAISE EXCEPTION 'test failure'; END $$;
          CREATE TRIGGER fail_correction BEFORE UPDATE ON reporting.weekly_recipe_cost
          FOR EACH ROW EXECUTE FUNCTION reporting.fail_correction()""")
        with self.assertRaisesRegex(Exception, 'test failure'):
            self.correct()
        self.assertEqual(self.ingredient()[2],4)
        self.assertEqual(self.execute('SELECT count(*) FROM reporting.weekly_cost_corrections')[0][0],0)

    def test_concurrent_corrections(self):
        from concurrent.futures import ThreadPoolExecutor
        self.prepare_correction()
        self.change_price()
        # One shared patch avoids overlapping mock contexts in worker threads.
        now = self.now
        class ClockConnection(DatabaseConnection):
            def execute(self, query, params=None, **options):
                if query == 'SELECT clock_timestamp() AS now':
                    return super().execute('SELECT %s::timestamptz AS now', (now,))
                return super().execute(query, params, **options)
        with patch.object(costs, 'DatabaseConnection', ClockConnection), ThreadPoolExecutor(2) as pool:
            results = list(pool.map(lambda _: costs.correct_week(self.params, calendar_week(), reason='Concurrent correction'), range(2)))
        self.assertEqual(sum(r.get('skipped',False) for r in results),1)
        self.assertEqual(self.execute('SELECT count(*) FROM reporting.weekly_cost_corrections')[0][0],1)

    def test_missing_price_becomes_complete(self):
        self.assign_recipe(self.recipe, restaurant=2)
        self.refresh()
        self.execute("UPDATE reporting.weekly_cost_source_state SET changed_at='2026-12-09 12:00-05', refreshed_at='2026-12-09 12:01-05'")
        self.prepare_correction()
        # Restaurant 2 originally uses a company estimate; a new local invoice replaces it.
        self.invoice(5,restaurant=2)
        self.correct(restaurant_id=2)
        self.assertEqual(self.execute('SELECT recipe_cost,recipe_complete FROM reporting.weekly_recipe_cost WHERE restaurant_id=2')[0],(Decimal(10),True))

    def test_missing_publication_and_unknown_restaurant(self):
        self.window_definition = self.execute("SELECT pg_get_functiondef('reporting.check_weekly_correction_window(uuid)'::regprocedure)")[0][0]
        self.set_day(16)
        with self.assertRaisesRegex(ValueError, 'existing published'):
            self.correct(dry_run=True)
        self.invoice(4)
        self.run_week()
        with self.assertRaisesRegex(ValueError, 'Restaurant is absent'):
            self.correct(restaurant_id=999)

    def test_runtime_permissions_acceptance_sql_and_exact_numeric(self):
        from psycopg2 import sql
        from uuid import uuid4
        self.prepare_correction()
        price = Decimal('6.1234567890123456789012345')
        self.change_price(price)
        role = 'correction_runtime_' + uuid4().hex
        self.execute(sql.SQL('CREATE ROLE {}').format(sql.Identifier(role)))
        for grant in (
            'GRANT USAGE ON SCHEMA core,r365,reporting TO {}',
            'GRANT SELECT ON ALL TABLES IN SCHEMA core,r365,reporting TO {}',
            'GRANT EXECUTE ON FUNCTION reporting.publish_weekly_correction(uuid,uuid,text,jsonb) TO {}',
        ):
            self.execute(sql.SQL(grant).format(sql.Identifier(role)))
        parameters = self.params
        self.params = dict(parameters, options='-c role=' + role)
        try:
            self.correct()
            with DatabaseConnection(connection_parameters=self.params) as db:
                db.execute(Path('docs/sql/weekly-cost-correction-acceptance.sql').read_text())
            with self.assertRaises(Exception):
                with DatabaseConnection(connection_parameters=self.params) as db:
                    db.execute("UPDATE reporting.weekly_cost_corrections SET reason='tamper'")
        finally:
            self.params = parameters
        self.assertEqual(self.ingredient()[2], price)
        with self.assertRaisesRegex(Exception, 'append-only'):
            self.execute("UPDATE reporting.weekly_cost_corrections SET reason='tamper'")
        self.conn.rollback()

    def test_source_change_omits_unchanged_recipe_preview(self):
        self.prepare_correction(inventory=True)
        self.change_price(9)
        output = io.StringIO()
        with redirect_stdout(output):
            self.correct(dry_run=True)
        self.assertNotIn('"record": "weekly_recipe_cost"', output.getvalue())
        self.correct()
        changes = self.execute('SELECT changes FROM reporting.weekly_cost_corrections')[0][0]
        self.assertEqual([c['table'] for c in changes], ['weekly_ingredient_cost'])
        self.assertTrue(self.correct()['skipped'])

    def test_dry_run_streams_full_changed_report_without_publishing(self):
        self.prepare_correction()
        self.change_price()
        with TemporaryDirectory() as directory:
            report = Path(directory) / 'changes.jsonl'
            result = self.correct(dry_run=True, changes_report=report)
            rows = [json.loads(line) for line in report.read_text().splitlines()]
        self.assertEqual(len(rows), result['changed_records'])
        self.assertTrue(all(row['changed'] for row in rows))
        self.assertEqual(self.execute('SELECT count(*) FROM reporting.weekly_cost_corrections'),[(0,)])

    def test_fallback_correction_keeps_company_donors_when_recipient_filtered(self):
        self.invoice(4,restaurant=2)
        self.run_week()
        self.window_definition = self.execute("SELECT pg_get_functiondef('reporting.check_weekly_correction_window(uuid)'::regprocedure)")[0][0]
        self.set_day(16)
        self.execute('UPDATE reporting.test_purchases SET amount=8 WHERE restaurant_id=2')
        self.correct(restaurant_id=1)
        self.assertEqual(self.ingredient()[2:],(Decimal(8),'COMPANY_AVERAGE'))
        self.assertEqual(self.execute('SELECT fallback_restaurant_count,fallback_min_unit_cost FROM reporting.weekly_ingredient_cost WHERE restaurant_id=1'),[(1,Decimal(8))])
        self.assertEqual(self.execute('SELECT contains_estimated_prices,recipe_cost FROM reporting.weekly_recipe_cost'),[(True,Decimal(16))])
        self.assertEqual(self.execute('SELECT calculation_version FROM reporting.weekly_cost_corrections'),[(costs.CALCULATION_VERSION,)])
        self.assertTrue(self.correct(restaurant_id=1)['skipped'])
        self.invoice(6)
        self.correct(restaurant_id=1)
        self.assertEqual(self.ingredient()[2:],(Decimal(6),'INVOICE'))
        self.assertEqual(self.execute('SELECT contains_estimated_prices FROM reporting.weekly_recipe_cost'),[(False,)])
        self.assertEqual(self.execute('SELECT fallback_restaurant_count FROM reporting.weekly_ingredient_cost WHERE restaurant_id=1'),[(None,)])

    def test_late_invoice_for_new_donor_key_fills_published_missing_price(self):
        self.run_week()
        self.window_definition = self.execute("SELECT pg_get_functiondef('reporting.check_weekly_correction_window(uuid)'::regprocedure)")[0][0]
        self.set_day(16)
        self.assertEqual(self.execute('SELECT count(*) FROM reporting.weekly_ingredient_cost WHERE restaurant_id=2'),[(0,)])
        self.invoice(7,restaurant=2)
        self.correct(restaurant_id=1)
        self.assertEqual(self.ingredient()[2:],(Decimal(7),'COMPANY_AVERAGE'))
        self.assertEqual(self.execute('SELECT count(*) FROM reporting.weekly_ingredient_cost WHERE restaurant_id=2'),[(0,)])
        self.assertTrue(self.correct(restaurant_id=1)['skipped'])

    def test_staged_publication_rejects_invalid_duplicate_and_stale_rows(self):
        self.prepare_correction()
        base = """SELECT 'weekly_ingredient_cost'::text AS "table",
            to_jsonb(i) AS previous,
            to_jsonb(i) || jsonb_build_object(
                'invoice_unit_cost', 6, 'selected_unit_cost', 6) AS proposed,
            false AS inventory_masks_invoice, true AS changed
            FROM reporting.weekly_ingredient_cost i WHERE i.restaurant_id=1"""
        invalid = {
            'disallowed column': base.replace("'invoice_unit_cost', 6", "'item_name', 'Tampered', 'invoice_unit_cost', 6"),
            'duplicate key': base + ' UNION ALL ' + base,
            'stale previous': base.replace('to_jsonb(i) AS previous',
                "to_jsonb(i) || jsonb_build_object('selected_unit_cost', 999) AS previous"),
            'invalid proposal': base.replace("'selected_unit_cost', 6", "'selected_unit_cost', -6"),
            'wrong original run': base.replace('to_jsonb(i) AS previous',
                "to_jsonb(i) || jsonb_build_object('run_id', '00000000-0000-0000-0000-000000000999') AS previous"),
        }
        target = self.execute('SELECT run_id FROM reporting.weekly_cost_runs WHERE execution_status=\'PUBLISHED\'')[0][0]
        for label, query in invalid.items():
            with self.subTest(label=label), self.assertRaises(Exception):
                with DatabaseConnection(connection_parameters=self.params) as db:
                    db.execute('CREATE TEMP TABLE weekly_correction_input ON COMMIT DROP AS ' + query)
                    db.execute('SELECT reporting.publish_weekly_correction(%s,%s,%s,NULL::jsonb)',
                               (target,uuid4(),'Invalid correction'))
            self.assertEqual(self.execute('SELECT count(*) FROM reporting.weekly_cost_corrections'),[(0,)])
            self.assertEqual(self.ingredient()[2],4)

    def test_caller_cannot_authorize_direct_snapshot_update(self):
        self.prepare_correction()
        self.execute("""CREATE TEMP TABLE weekly_correction_authorized (
            run_id uuid, correction_id uuid, table_name text, restaurant_id int,
            record_key jsonb, previous jsonb, proposed jsonb) ON COMMIT PRESERVE ROWS""")
        self.execute("""INSERT INTO weekly_correction_authorized
            SELECT run_id, '00000000-0000-0000-0000-000000000999'::uuid,
                'weekly_ingredient_cost', restaurant_id,
                jsonb_build_array(item_id::text, reporting_uom_id::text),
                to_jsonb(i), to_jsonb(i) || jsonb_build_object(
                    'selected_unit_cost', 6, 'invoice_unit_cost', 6)
            FROM reporting.weekly_ingredient_cost i WHERE restaurant_id=1""")
        with self.assertRaises(Exception):
            self.execute("""UPDATE reporting.weekly_ingredient_cost
                SET selected_unit_cost=6,invoice_unit_cost=6 WHERE restaurant_id=1""")
        self.conn.rollback()
        self.assertEqual(self.ingredient()[2],4)


def load_tests(loader, tests, pattern):
    # Reuse the isolated fixture without rerunning inherited baseline cases here.
    suite = loader.loadTestsFromTestCase(CorrectionWindowTests)
    for name in CorrectionPostgresTests.__dict__:
        if name.startswith('test_'):
            suite.addTest(CorrectionPostgresTests(name))
    return suite
