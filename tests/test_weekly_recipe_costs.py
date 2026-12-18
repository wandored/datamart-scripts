"""Calendar/provenance tests and opt-in PostgreSQL costing acceptance cases."""
import io
from concurrent.futures import ThreadPoolExecutor
import os
from contextlib import redirect_stderr, redirect_stdout
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
import unittest
from unittest.mock import Mock, patch
from uuid import UUID, uuid4
from zoneinfo import ZoneInfo

import psycopg2
from psycopg2 import sql

from src import update_weekly_recipe_costs as costs
from src import refresh_reporting

NY = ZoneInfo('America/New_York')
WEDNESDAY = datetime(2026, 12, 16, 10, tzinfo=NY)


def calendar_week(start=date(2026, 12, 9), year=2026, period=13, week=1, index=100):
    return dict(year=year, period=period, week=week, week_index=index, week_start=start,
                week_end=start + timedelta(days=6), days=7, distinct_days=7, indexes=1,
                valid_bounds=True, matching_bounds=True)


class FiscalWeekTests(unittest.TestCase):
    def test_default_uses_latest_completed_week(self):
        previous, current = calendar_week(), calendar_week(date(2026, 12, 16), week=2)
        self.assertEqual(costs.select_weeks([previous, current], WEDNESDAY.date()), [previous])

    def test_five_week_period_and_year_transition(self):
        fifth = calendar_week(date(2026, 12, 23), period=13, week=5)
        first = calendar_week(date(2026, 12, 30), year=2027, period=1)
        self.assertEqual(costs.select_weeks([fifth, first], date(2027, 1, 1)), [fifth])
        self.assertEqual(costs.select_weeks([fifth, first], date(2027, 1, 7)), [first])

    def test_entire_year_and_selected_periods(self):
        rows = [calendar_week(date(2026, 12, 2), period=12), calendar_week()]
        self.assertEqual(costs.select_weeks(rows, WEDNESDAY.date(), year=2026, backfill=True), rows)
        self.assertEqual(costs.select_weeks(rows, WEDNESDAY.date(), year=2026,
                                          periods=[12], backfill=True), rows[:1])

    def test_future_or_incomplete_range_rejected_without_partial_selection(self):
        for today in (date(2026, 12, 14), date(2026, 12, 15)):
            with self.assertRaises(ValueError):
                costs.select_weeks([calendar_week()], today, year=2026, backfill=True)
        with self.assertRaises(ValueError):
            costs.select_weeks([dict(calendar_week(), days=6)], WEDNESDAY.date())

    def test_missing_period_and_ambiguous_week_rejected(self):
        for options in (dict(year=2026, periods=[12], backfill=True),
                        dict(year=2026, periods=[12, 13], week=1), dict(backfill=True)):
            with self.assertRaises(ValueError):
                costs.select_weeks([calendar_week()], WEDNESDAY.date(), **options)

    def test_historical_non_backfill_rejected(self):
        rows = [calendar_week(date(2026, 12, 2), period=12), calendar_week()]
        with self.assertRaisesRegex(ValueError, 'Historical'):
            costs.select_weeks(rows, WEDNESDAY.date(), year=2026, periods=[12], week=1)

    def test_midweek_and_new_definitions_cannot_be_frozen(self):
        state = dict(revision=1, refreshed_revision=1, source_fingerprint='abc',
                     refreshed_at=WEDNESDAY - timedelta(days=7), changed_at=WEDNESDAY - timedelta(days=7))
        costs.validate_source(state, 'abc', calendar_week(), WEDNESDAY, False)
        for now, changed in ((WEDNESDAY + timedelta(days=1), state['changed_at']),
                             (WEDNESDAY, WEDNESDAY)):
            with self.assertRaises(ValueError):
                costs.validate_source(dict(state, changed_at=changed), 'abc', calendar_week(), now, False)
        costs.validate_source(dict(state, changed_at=WEDNESDAY), 'abc', calendar_week(), WEDNESDAY, True)

    def test_fingerprint_and_refresh_revision_must_match(self):
        state = dict(revision=2, refreshed_revision=1, source_fingerprint='abc',
                     refreshed_at=WEDNESDAY, changed_at=WEDNESDAY)
        with self.assertRaises(ValueError):
            costs.validate_source(state, 'abc', calendar_week(), WEDNESDAY, True)
        with self.assertRaises(ValueError):
            costs.validate_source(dict(state, refreshed_revision=2), 'changed', calendar_week(), WEDNESDAY, True)

    def test_restaurant_publication_cli_rejected_before_loading_config(self):
        with patch.object(costs, 'load_database_parameters') as load:
            with self.assertRaises(SystemExit):
                costs.main(['--restaurant-id', '1'])
            load.assert_not_called()

    def test_cli_interrupt_has_no_traceback_and_returns_130(self):
        with patch.object(costs,'load_database_parameters',side_effect=KeyboardInterrupt), redirect_stderr(io.StringIO()) as errors:
            self.assertEqual(costs.main(['--dry-run']),130)
        self.assertIn('canceled',errors.getvalue())
        self.assertNotIn('Traceback',errors.getvalue())

    def test_cli_nonpositive_timeout_is_rejected(self):
        with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            costs.main(['--statement-timeout-seconds','0'])

    def test_timeout_setting_is_local_and_parameterized(self):
        db = Mock()
        costs.configure_timeout(db,17)
        self.assertEqual(db.execute.call_args.args,
            ("SELECT set_config('statement_timeout', %s, true)", ('17000ms',)))


@unittest.skipUnless(os.environ.get('WEEKLY_COST_TEST_PG_SOCKET'), 'Requires isolated weekly-cost PostgreSQL')
class WeeklyCostPostgresTests(unittest.TestCase):
    def setUp(self):
        socket = os.environ['WEEKLY_COST_TEST_PG_SOCKET']
        self.assertTrue(socket.startswith('/tmp/weekly-cost-pg-'))
        self.params = dict(host=socket, port=55449, user='weekly_test', dbname='postgres')
        admin = psycopg2.connect(**self.params)
        try:
            admin.autocommit = True
            self.params['dbname'] = 'weekly_' + uuid4().hex
            with admin.cursor() as cur:
                cur.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(self.params['dbname'])))
        finally:
            admin.close()
        self.conn = psycopg2.connect(**self.params)
        self.addCleanup(self.conn.close)
        self.enterContext(redirect_stdout(io.StringIO()))
        self.execute('CREATE SCHEMA core; CREATE SCHEMA r365; CREATE SCHEMA reporting')
        self.execute(Path('db_utils/schema/r365_recipes.sql').read_text())
        self.execute('''CREATE TABLE core.calendar
          (date date PRIMARY KEY, year int, period int, week int, week_index int, week_start date, week_end date);
          INSERT INTO core.calendar SELECT d::date, 2026, 13, 1, 100, '2026-12-09', '2026-12-15'
            FROM generate_series('2026-12-09'::date, '2026-12-15', '1 day') d;
          CREATE TABLE core.restaurants (id int PRIMARY KEY, active boolean, r365_guid uuid);
          INSERT INTO core.restaurants VALUES (1,true,'00000000-0000-0000-0000-000000000001'),
            (2,true,'00000000-0000-0000-0000-000000000002'), (3,false,NULL);
          CREATE TABLE r365.locations (id uuid PRIMARY KEY);
          INSERT INTO r365.locations SELECT r365_guid FROM core.restaurants WHERE r365_guid IS NOT NULL;
          INSERT INTO core.restaurants VALUES (4,true,'00000000-0000-0000-0000-000000000004');
          CREATE TABLE core.menu_item_mapping (restaurant_id int, toast_menu_item_id uuid,
            r365_menu_item_id uuid, r365_pos_item_id bigint);
          CREATE TABLE r365.menu_items (id uuid, recipe_id uuid, name text, is_active boolean,
            is_recipe_assigned boolean DEFAULT true);
          CREATE TABLE r365.purchase_items (id uuid PRIMARY KEY, name text, reporting_uom_id uuid);
          CREATE TABLE reporting.test_purchases (restaurant_id int, item_id uuid, reporting_uom_id uuid,
            date date, amount numeric, quantity numeric, eligible boolean DEFAULT true);
          CREATE VIEW reporting.v_product_purchases_daily AS
            SELECT restaurant_id,item_id,reporting_uom_id,date, 1 AS price_observation_count,
              amount AS price_observation_amount, quantity AS price_observation_quantity
            FROM reporting.test_purchases WHERE eligible;
          CREATE TABLE reporting.v_inventory_item_valuation (restaurant_id int, item_id uuid,
            reporting_uom_id uuid, business_date date, unit_cost_reporting float8,
            quantity_reporting float8 DEFAULT 0, is_approved boolean DEFAULT true,
            is_completed boolean DEFAULT true, valuation_complete boolean DEFAULT true,
            reporting_conversion_valid boolean DEFAULT true, inventory_conversion_valid boolean DEFAULT true,
            uncounted_lines int DEFAULT 0);
        ''')
        baseline = Path('tests/fixtures/recipe_reporting_baseline.sql').read_text()
        self.execute(baseline[:baseline.index('-- Minimal test-only downstream aggregate')])
        self.execute('''CREATE MATERIALIZED VIEW r365.mv_recipe_item_quantities AS
          SELECT c.root_recipe_id AS recipe_id, MIN(c.root_recipe_name) AS recipe_name,
            MIN(c.root_yield_uom_id::text)::uuid AS recipe_yield_uom_id,
            MIN(c.root_yield_uom) AS recipe_yield_uom,
            c.ingredient_id AS item_id, MIN(c.ingredient_name) AS item_name,
            p.reporting_uom_id, MIN(u.name) AS reporting_uom,
            SUM(r365.convert_uom(c.ingredient_id,c.required_quantity,c.ingredient_uom_id,p.reporting_uom_id))
              AS quantity_reporting,
            BOOL_AND(r365.convert_uom(c.ingredient_id,1,c.ingredient_uom_id,p.reporting_uom_id) IS NOT NULL)
              AS reporting_conversion_valid,
            BOOL_AND(c.calculation_valid) AS item_calculation_valid,
            COUNT(*) FILTER (WHERE NOT c.calculation_valid) AS invalid_component_count,
            BOOL_AND(c.calculation_valid) AS recipe_complete
          FROM r365.mv_recipe_components c
          LEFT JOIN r365.purchase_items p ON p.id=c.ingredient_id
          LEFT JOIN r365.units_of_measure u ON u.id=p.reporting_uom_id
          GROUP BY c.root_recipe_id,c.ingredient_id,p.reporting_uom_id;
        ''')
        self.item, self.recipe, self.uom = UUID(int=100), UUID(int=200), UUID(int=900)
        self.execute('INSERT INTO r365.units_of_measure VALUES (%s,\'Each\',1,%s,3)', (self.uom, self.uom))
        self.execute('INSERT INTO r365.purchase_items VALUES (%s,\'Ingredient\',%s)', (self.item, self.uom))
        self.execute("INSERT INTO r365.recipe_items (id,name,yield_qty,yield_uofm,active) VALUES (%s,'Recipe',2,'Each',true)", (self.recipe,))
        self.execute("INSERT INTO r365.ingredients (recipe,item,qty,uofm,yield_percent) VALUES ('Recipe','Ingredient',4,'Each',100)")
        self.execute('INSERT INTO r365.menu_items VALUES (%s,%s,\'Menu\',true)', (UUID(int=300), self.recipe))
        self.execute('INSERT INTO core.menu_item_mapping VALUES (1,%s,%s,123)', (UUID(int=301), UUID(int=300)))
        self.execute(Path('db_utils/schema/reporting_weekly_costs_migration.sql').read_text())
        self.execute(Path('db_utils/schema/r365_convert_uom_fast_paths_migration.sql').read_text())
        self.execute(Path('db_utils/schema/reporting_weekly_cost_corrections_migration.sql').read_text())
        self.execute(Path('db_utils/schema/reporting_current_costs.sql').read_text())
        self.execute(Path('db_utils/schema/reporting_company_average_costs_migration.sql').read_text())
        self.execute(Path('db_utils/schema/reporting_weekly_cost_bulk_correction_migration.sql').read_text())
        self.refresh()
        # Simulate provenance captured before cutoff; only this isolated fixture changes this state.
        self.execute("UPDATE reporting.weekly_cost_source_state SET changed_at='2026-12-09 12:00-05', refreshed_at='2026-12-09 12:01-05'")

    def assign_recipe(self, recipe, restaurant=1):
        menu, button = uuid4(), uuid4()
        self.execute("INSERT INTO r365.menu_items (id,recipe_id,name,is_active,is_recipe_assigned) VALUES (%s,%s,'Assigned',true,true)", (menu, recipe))
        self.execute('INSERT INTO core.menu_item_mapping VALUES (%s,%s,%s,123)', (restaurant, button, menu))

    def execute(self, query, params=None):
        with self.conn.cursor() as cur:
            cur.execute(query, params)
            rows = cur.fetchall() if cur.description else []
        self.conn.commit()
        return rows

    def refresh(self):
        with patch.object(refresh_reporting, 'load_database_parameters', return_value=self.params):
            refresh_reporting.refresh_reporting()

    def invoice(self, price, day='2026-12-15', quantity=1, restaurant=1, eligible=True):
        self.execute('INSERT INTO reporting.test_purchases VALUES (%s,%s,%s,%s,%s,%s,%s)',
                     (restaurant, self.item, self.uom, day, Decimal(str(price))*quantity, quantity, eligible))

    def inventory(self, price, day='2026-12-15', **flags):
        self.execute('INSERT INTO reporting.v_inventory_item_valuation '
                     '(restaurant_id,item_id,reporting_uom_id,business_date,unit_cost_reporting) '
                     'VALUES (1,%s,%s,%s,%s)', (self.item, self.uom, day, price))
        for column, value in flags.items():
            self.execute(sql.SQL('UPDATE reporting.v_inventory_item_valuation SET {}=%s').format(sql.Identifier(column)), (value,))

    def run_week(self, **kwargs):
        return costs.process_week(self.params, calendar_week(), now=WEDNESDAY, **kwargs)

    def ingredient(self):
        return self.execute('SELECT invoice_unit_cost,inventory_unit_cost,selected_unit_cost,cost_source '
                            'FROM reporting.weekly_ingredient_cost WHERE restaurant_id=1')[0]

    def test_current_cost_refresh_is_atomic_and_preserves_weekly_history(self):
        from src import update_current_costs as current
        from src.maintenance_results import RunOptions
        self.invoice(4)
        self.run_week()
        history = self.execute('SELECT * FROM reporting.weekly_recipe_cost ORDER BY restaurant_id,recipe_id')
        with patch.object(costs, 'load_database_parameters', return_value=self.params), patch.object(current, 'datetime') as clock:
            clock.now.return_value = datetime(2026, 12, 15, 12, tzinfo=NY)
            current.run_module(RunOptions())
            self.assertEqual(self.execute('SELECT recipe_cost,as_of_date FROM reporting.current_recipe_cost'), [(Decimal(8), date(2026, 12, 15))])
            self.assertEqual(self.execute('SELECT count(DISTINCT run_id) FROM (SELECT run_id FROM reporting.current_recipe_cost UNION ALL SELECT run_id FROM reporting.current_ingredient_cost) batches'), [(1,)])
            original = self.execute('SELECT * FROM reporting.current_recipe_cost')
            self.execute("ALTER TABLE reporting.current_recipe_cost ADD CONSTRAINT reject_refresh CHECK (recipe_cost < 10)")
            self.execute('UPDATE reporting.test_purchases SET amount=10 WHERE restaurant_id=1')
            ingredients = self.execute('SELECT * FROM reporting.current_ingredient_cost')
            with self.assertRaises(psycopg2.IntegrityError):
                current.run_module(RunOptions())
            self.assertEqual(self.execute('SELECT * FROM reporting.current_recipe_cost'), original)
            self.assertEqual(self.execute('SELECT * FROM reporting.current_ingredient_cost'), ingredients)
        self.assertEqual(self.execute('SELECT * FROM reporting.weekly_recipe_cost ORDER BY restaurant_id,recipe_id'), history)

    def test_same_day_weighting_latest_eligible_and_future_exclusion(self):
        self.invoice(2, '2026-12-14'); self.invoice(4, quantity=1); self.invoice(8, quantity=3)
        self.invoice(1000, '2026-12-16'); self.invoice(500, eligible=False)
        self.run_week()
        self.assertEqual(self.ingredient(), (Decimal(7), None, Decimal(7), 'INVOICE'))
        self.assertEqual(self.execute('SELECT recipe_cost FROM reporting.weekly_recipe_cost WHERE restaurant_id=1')[0][0], Decimal(14))

    def test_inventory_only_zero_quantity(self):
        self.inventory(9)
        self.run_week()
        self.assertEqual(self.ingredient(), (None, Decimal(9), Decimal(9), 'INVENTORY'))

    def test_invoice_only(self):
        self.invoice(4); self.run_week()
        self.assertEqual(self.ingredient(), (Decimal(4), None, Decimal(4), 'INVOICE'))

    def test_newer_invoice(self):
        self.invoice(4); self.inventory(9, '2026-12-14'); self.run_week()
        self.assertEqual(self.ingredient()[2:], (Decimal(4), 'INVOICE'))

    def test_newer_inventory(self):
        self.invoice(4, '2026-12-14'); self.inventory(9); self.run_week()
        self.assertEqual(self.ingredient()[2:], (Decimal(9), 'INVENTORY'))

    def test_same_day_inventory_wins_and_retains_both_sources(self):
        self.invoice(4); self.inventory(9); self.run_week()
        self.assertEqual(self.ingredient(), (Decimal(4), Decimal(9), Decimal(9), 'INVENTORY'))

    def test_conflicting_inventory_not_arbitrarily_selected(self):
        self.inventory(9); self.inventory(10); self.run_week()
        self.assertIsNone(self.ingredient()[2])
        self.assertTrue(self.execute('SELECT inventory_conflict FROM reporting.weekly_ingredient_cost WHERE restaurant_id=1')[0][0])

    def test_inventory_conversion_and_completeness_rejected(self):
        self.inventory(9, reporting_conversion_valid=False, valuation_complete=False)
        self.run_week(); self.assertIsNone(self.ingredient()[2])

    def test_future_inventory_excluded(self):
        self.inventory(500, '2026-12-16'); self.run_week(); self.assertIsNone(self.ingredient()[2])

    def test_missing_prices_use_single_other_restaurant(self):
        self.invoice(10, restaurant=2)
        summary = self.run_week()
        self.assertEqual(summary['restaurants_processed'], 2)
        self.assertEqual(self.ingredient()[2:], (Decimal(10), 'COMPANY_AVERAGE'))
        self.assertEqual(self.execute('SELECT recipe_cost,known_subtotal,recipe_complete FROM reporting.weekly_recipe_cost WHERE restaurant_id=1')[0], (Decimal(20), Decimal(20), True))

    def test_invalid_recipe_conversion_retains_null_full_cost(self):
        self.invoice(4)
        self.execute("UPDATE r365.ingredients SET uofm='Unknown'")
        self.refresh(); self.run_week(backfill=True)
        self.assertIsNone(self.execute('SELECT recipe_cost FROM reporting.weekly_recipe_cost WHERE restaurant_id=1')[0][0])

    def test_incomplete_expansion_preserves_known_subtotal(self):
        self.invoice(4)
        self.execute("INSERT INTO r365.ingredients (recipe,item,qty,uofm,yield_percent) VALUES ('Recipe','Unresolved',1,'Each',100)")
        self.refresh(); self.run_week(backfill=True)
        self.assertEqual(self.execute('SELECT recipe_cost,known_subtotal FROM reporting.weekly_recipe_cost WHERE restaurant_id=1')[0], (None, Decimal(8)))

    def test_nested_recipe_uses_materialized_quantities_without_second_yield_division(self):
        self.invoice(3)
        self.execute("INSERT INTO r365.recipe_items (id,name,yield_qty,yield_uofm) VALUES (%s,'Nested',4,'Each')", (UUID(int=201),))
        self.execute("INSERT INTO r365.ingredients (recipe,item,qty,uofm,yield_percent) VALUES ('Nested','Recipe',8,'Each',100)")
        self.assign_recipe(UUID(int=201))
        self.refresh(); self.run_week(backfill=True)
        self.assertEqual(self.execute("SELECT recipe_cost FROM reporting.weekly_recipe_cost WHERE restaurant_id=1 AND recipe_name='Nested'")[0][0], Decimal(12))

    def test_rerun_backfill_and_historical_composition_protection(self):
        self.invoice(4); self.run_week()
        original = self.execute('SELECT * FROM reporting.weekly_recipe_ingredient_cost')
        self.execute('UPDATE r365.ingredients SET qty=100')
        self.execute('UPDATE r365.menu_items SET recipe_id=NULL')
        self.invoice(999); self.refresh()
        self.assertEqual(self.run_week(backfill=True), {'skipped': True})
        self.assertEqual(self.execute('SELECT * FROM reporting.weekly_recipe_ingredient_cost'), original)
        self.assertEqual(self.execute('SELECT recipe_id FROM reporting.weekly_menu_recipe_assignment')[0][0], self.recipe)
        self.assertEqual(self.execute('SELECT snapshot_basis FROM reporting.weekly_cost_runs')[0][0], costs.FROZEN)

    def test_published_rows_cannot_be_modified(self):
        self.invoice(4); self.run_week()
        for query in ('UPDATE reporting.weekly_recipe_cost SET recipe_cost=1',
                      'DELETE FROM reporting.weekly_ingredient_cost',
                      'TRUNCATE reporting.weekly_recipe_ingredient_cost',
                      "UPDATE reporting.weekly_cost_runs SET execution_status='FAILED'"):
            with self.assertRaises(psycopg2.Error):
                self.execute(query)
            self.conn.rollback()

    def test_backfill_estimates_are_explicit_and_not_overwritten(self):
        self.invoice(4); self.run_week(backfill=True)
        self.assertEqual(self.execute('SELECT snapshot_basis,composition_verified FROM reporting.weekly_cost_runs')[0], (costs.ESTIMATE, False))
        self.assertEqual(self.run_week(), {'skipped': True})

    def test_dry_run_calculates_without_persisting_or_source_mutation(self):
        self.invoice(4)
        before = self.execute('SELECT * FROM reporting.weekly_cost_source_state')
        summary = self.run_week(dry_run=True, restaurant_id=1)
        self.assertEqual(summary['complete_recipe_count'], 1)
        for table in ('weekly_cost_runs','weekly_ingredient_cost','weekly_recipe_cost','weekly_recipe_ingredient_cost','weekly_menu_recipe_assignment'):
            self.assertEqual(self.execute(f'SELECT COUNT(*) FROM reporting.{table}')[0][0], 0)
        self.assertEqual(self.execute('SELECT * FROM reporting.weekly_cost_source_state'), before)

    def test_failed_calculation_rolls_back_all_details_and_audits_failure(self):
        self.invoice(4)
        with patch.object(costs, 'PUBLISH_SQL', costs.PUBLISH_SQL.replace('FROM ingredients\n)', 'FROM ingredients WHERE 1/0=1\n)')):
            with self.assertRaises(psycopg2.Error): self.run_week()
        self.assertEqual(self.execute('SELECT execution_status FROM reporting.weekly_cost_runs'), [('FAILED',)])
        self.assertEqual(self.execute('SELECT COUNT(*) FROM reporting.weekly_recipe_cost')[0][0], 0)
        self.assertEqual(self.execute('SELECT COUNT(*) FROM reporting.weekly_ingredient_cost')[0][0], 0)
        self.run_week()
        self.assertEqual(self.execute("SELECT COUNT(*) FROM reporting.weekly_cost_runs WHERE execution_status='PUBLISHED'")[0][0], 1)

    def test_source_mutations_invalidate_publication(self):
        self.execute('UPDATE r365.ingredients SET qty=10')
        with self.assertRaisesRegex(ValueError, 'stale'): self.run_week()
        self.refresh()
        self.execute('UPDATE reporting.weekly_cost_source_state SET changed_at=%s', (WEDNESDAY,))
        with self.assertRaisesRegex(ValueError, 'changed after cutoff'): self.run_week()
        self.run_week(backfill=True)

    def test_concurrent_reruns_publish_once(self):
        self.invoice(4)
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(lambda _: self.run_week(), range(2)))
        self.assertEqual(sum(bool(result.get('skipped')) for result in results), 1)
        self.assertEqual(self.execute("SELECT COUNT(*) FROM reporting.weekly_cost_runs")[0][0], 1)

    def test_no_components_recipe_is_incomplete_and_still_included(self):
        self.execute("INSERT INTO r365.recipe_items (id,name,yield_qty,yield_uofm) VALUES (%s,'Empty',1,'Each')", (UUID(int=202),))
        self.assign_recipe(UUID(int=202))
        self.refresh(); self.run_week(backfill=True)
        self.assertEqual(self.execute("SELECT recipe_cost,calculation_status FROM reporting.weekly_recipe_cost WHERE recipe_name='Empty' AND restaurant_id=1")[0], (None, 'MISSING_INGREDIENTS'))

    def test_midweek_publish_refused_but_preview_calculates(self):
        self.invoice(4)
        now = WEDNESDAY + timedelta(days=1)
        with self.assertRaisesRegex(ValueError, 'Wednesday'):
            costs.process_week(self.params, calendar_week(), now=now)
        result = costs.process_week(self.params, calendar_week(), now=now, dry_run=True)
        self.assertEqual(result['complete_recipe_count'], 1)
        self.assertEqual(self.execute('SELECT COUNT(*) FROM reporting.weekly_cost_runs')[0][0], 0)

    def test_refresh_after_cutoff_refuses_frozen_publication(self):
        self.execute('UPDATE reporting.weekly_cost_source_state SET refreshed_at=%s', (WEDNESDAY,))
        with self.assertRaisesRegex(ValueError, 'refresh occurred after cutoff'):
            self.run_week()

    def test_price_on_latest_invalid_inventory_count_falls_back_to_prior_valid_count(self):
        self.inventory(4, '2026-12-14')
        self.execute("INSERT INTO reporting.v_inventory_item_valuation (restaurant_id,item_id,reporting_uom_id,business_date,unit_cost_reporting,is_approved) VALUES (1,%s,%s,'2026-12-15',999,false)", (self.item, self.uom))
        self.run_week()
        self.assertEqual(self.ingredient()[2:], (Decimal(4), 'INVENTORY'))

    def test_identical_api_upserts_preserve_provenance(self):
        before = self.execute('SELECT * FROM reporting.weekly_cost_source_state')
        self.execute('UPDATE r365.ingredients SET qty=qty')
        self.execute("INSERT INTO r365.purchase_items (id,name,reporting_uom_id) VALUES (%s,'Ingredient',%s) ON CONFLICT (id) DO UPDATE SET name=EXCLUDED.name,reporting_uom_id=EXCLUDED.reporting_uom_id", (self.item, self.uom))
        self.execute('DELETE FROM r365.ingredients WHERE false')
        self.assertEqual(self.execute('SELECT * FROM reporting.weekly_cost_source_state'), before)
        self.run_week()

    def test_runtime_permissions_and_read_only_acceptance_sql(self):
        self.invoice(4)
        role = 'weekly_runtime_' + uuid4().hex
        self.execute(sql.SQL('CREATE ROLE {}').format(sql.Identifier(role)))
        for statement in (
            'GRANT USAGE ON SCHEMA core,r365,reporting TO {}',
            'GRANT SELECT ON ALL TABLES IN SCHEMA core,r365,reporting TO {}',
            'GRANT INSERT ON reporting.weekly_cost_runs,reporting.weekly_ingredient_cost,reporting.weekly_recipe_cost,reporting.weekly_recipe_ingredient_cost,reporting.weekly_menu_recipe_assignment TO {}',
            'GRANT UPDATE ON reporting.weekly_cost_runs,reporting.weekly_cost_source_state TO {}',
        ):
            self.execute(sql.SQL(statement).format(sql.Identifier(role)))
        parameters = dict(self.params, options='-c role=' + role)
        costs.process_week(parameters, calendar_week(), now=WEDNESDAY)
        with costs.DatabaseConnection(connection_parameters=parameters) as db:
            db.execute(Path('docs/sql/weekly-cost-acceptance.sql').read_text())
            db.execute(Path('docs/sql/weekly-cost-schema-discovery.sql').read_text())

    def test_cli_dry_run_variants_compute_without_writes(self):
        self.invoice(4)
        commands = [
            ['--dry-run'],
            ['--year','2026','--period','13','--week','1','--dry-run'],
            ['--restaurant-id','1','--dry-run'],
            ['--backfill','--year','2026','--period','13','--dry-run'],
            ['--backfill','--year','2026','--dry-run'],
        ]
        with patch.object(costs, 'load_database_parameters', return_value=self.params), patch.object(costs, 'datetime') as clock:
            clock.now.return_value = WEDNESDAY
            for command in commands:
                self.assertEqual(costs.main(command), 0)
        self.assertEqual(self.execute('SELECT COUNT(*) FROM reporting.weekly_cost_runs')[0][0], 0)

    def test_cli_default_publication_and_retry(self):
        self.invoice(4)
        with patch.object(costs, 'load_database_parameters', return_value=self.params), patch.object(costs, 'datetime') as clock:
            clock.now.return_value = WEDNESDAY
            self.assertEqual(costs.main([]), 0)
            self.assertEqual(costs.main([]), 0)
        self.assertEqual(self.execute('SELECT COUNT(*) FROM reporting.weekly_cost_runs')[0][0], 1)

    def test_multweek_backfill_commits_separate_cutoffs(self):
        self.execute("INSERT INTO core.calendar SELECT d::date,2026,12,4,99,'2026-12-02','2026-12-08' FROM generate_series('2026-12-02'::date,'2026-12-08','1 day') d")
        self.invoice(4, '2026-12-08'); self.invoice(10, '2026-12-15')
        with patch.object(costs, 'load_database_parameters', return_value=self.params), patch.object(costs, 'datetime') as clock:
            clock.now.return_value = WEDNESDAY
            self.assertEqual(costs.main(['--backfill','--year','2026','--period','12','13']), 0)
        self.assertEqual(self.execute('SELECT fiscal_period,recipe_cost FROM reporting.weekly_recipe_cost WHERE restaurant_id=1 ORDER BY fiscal_period'), [(12,Decimal(8)),(13,Decimal(20))])
        self.assertEqual(self.execute('SELECT DISTINCT snapshot_basis FROM reporting.weekly_cost_runs'), [(costs.ESTIMATE,)])

    def original_conversion(self):
        baseline = Path('tests/fixtures/recipe_reporting_baseline.sql').read_text()
        return baseline[baseline.index('CREATE OR REPLACE FUNCTION r365.convert_uom'):
                        baseline.index('CREATE VIEW r365.v_recipe_ingredients')]

    def test_optimized_conversion_matches_original_rule_matrix(self):
        self.execute(self.original_conversion())
        self.execute('''INSERT INTO r365.units_of_measure VALUES
          ('00000000-0000-0000-0000-000000000901','Pound',16,'00000000-0000-0000-0000-000000000902',1),
          ('00000000-0000-0000-0000-000000000902','Ounce',1,'00000000-0000-0000-0000-000000000902',1),
          ('00000000-0000-0000-0000-000000000903','Cup',8,'00000000-0000-0000-0000-000000000903',2),
          ('00000000-0000-0000-0000-000000000904','Invalid',0,'00000000-0000-0000-0000-000000000904',1),
          ('00000000-0000-0000-0000-000000000905','Missing base',1,NULL,1),
          ('00000000-0000-0000-0000-000000000906','Invalid type',1,'00000000-0000-0000-0000-000000000906',99),
          ('00000000-0000-0000-0000-000000000907','Other weight base',1,'00000000-0000-0000-0000-000000000907',1);
        INSERT INTO r365.test_equivalences VALUES
          ('00000000-0000-0000-0000-000000000064',3,'00000000-0000-0000-0000-000000000384','Each',1),
          ('00000000-0000-0000-0000-000000000064',1,'00000000-0000-0000-0000-000000000902','Weight',8),
          ('00000000-0000-0000-0000-000000000064',2,'00000000-0000-0000-0000-000000000903','Volume',2);
        CREATE TEMP TABLE original_conversions AS
          WITH units AS (SELECT id FROM r365.units_of_measure UNION ALL SELECT NULL::uuid
                        UNION ALL SELECT '00000000-0000-0000-0000-000000000999'::uuid)
          SELECT item_id,qty,src.id AS source_id,dst.id AS target_id,
                 r365.convert_uom(item_id,qty,src.id,dst.id) AS expected
          FROM units src CROSS JOIN units dst
          CROSS JOIN (VALUES ('00000000-0000-0000-0000-000000000064'::uuid),
                             ('00000000-0000-0000-0000-000000000065'::uuid),(NULL::uuid)) items(item_id)
          CROSS JOIN (VALUES (NULL::float8),(0::float8),(-1::float8),(1::float8),(2.25::float8)) quantities(qty)
        ''')
        self.execute(Path('db_utils/schema/r365_convert_uom_fast_paths_migration.sql').read_text())
        self.assertEqual(self.execute('''SELECT COUNT(*) FROM original_conversions
          WHERE expected IS DISTINCT FROM r365.convert_uom(item_id,qty,source_id,target_id)''')[0][0], 0)

    def test_fast_paths_do_not_evaluate_equivalence_view(self):
        self.execute('''CREATE FUNCTION r365.fail_if_equivalences_read() RETURNS uuid LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'Unexpected equivalence lookup'; END $$;
            CREATE OR REPLACE VIEW r365.v_item_equivalences AS
              SELECT r365.fail_if_equivalences_read() AS item_id,
                     3 AS uom_measure_type, NULL::uuid AS base_uom_id,
                     'Each'::text AS measure_type, 1::float8 AS equivalent_base_quantity;
        ''')
        # The old outer joins really do evaluate the view even for identical UofMs.
        self.execute(self.original_conversion())
        with self.assertRaises(psycopg2.Error):
            self.execute('SELECT r365.convert_uom(%s,2,%s,%s)', (self.item,self.uom,self.uom))
        self.conn.rollback()
        self.execute(Path('db_utils/schema/r365_convert_uom_fast_paths_migration.sql').read_text())
        self.assertEqual(self.execute('SELECT r365.convert_uom(%s,2,%s,%s)', (self.item,self.uom,self.uom))[0][0], 2)
        dozen = UUID(int=901)
        self.execute("INSERT INTO r365.units_of_measure VALUES (%s,'Dozen',12,%s,3)", (dozen,self.uom))
        self.assertEqual(self.execute('SELECT r365.convert_uom(%s,24,%s,%s)', (self.item,self.uom,dozen))[0][0], 2)

    def test_statement_timeout_rolls_back_details_and_audits_failure(self):
        self.invoice(4)
        self.execute('''CREATE FUNCTION reporting.slow_snapshot_insert() RETURNS trigger LANGUAGE plpgsql AS $$
          BEGIN PERFORM pg_sleep(2); RETURN NEW; END $$;
          CREATE TRIGGER slow_snapshot BEFORE INSERT ON reporting.weekly_ingredient_cost
            FOR EACH ROW EXECUTE FUNCTION reporting.slow_snapshot_insert();''')
        with self.assertRaises(psycopg2.errors.QueryCanceled):
            self.run_week(statement_timeout_seconds=1)
        self.assertEqual(self.execute('SELECT execution_status,failure_code FROM reporting.weekly_cost_runs'), [('FAILED','57014')])
        self.assertEqual(self.execute('SELECT COUNT(*) FROM reporting.weekly_recipe_cost')[0][0], 0)
        self.assertEqual(self.execute('SELECT COUNT(*) FROM reporting.weekly_ingredient_cost')[0][0], 0)

    def test_keyboard_interrupt_rolls_back_current_week(self):
        self.invoice(4)
        real_execute = costs.DatabaseConnection.execute
        def interrupt_calculation(db, query, params=None, **kwargs):
            if isinstance(query,str) and query.startswith(costs.CALCULATE_SQL):
                raise KeyboardInterrupt
            return real_execute(db,query,params,**kwargs)
        with patch.object(costs.DatabaseConnection,'execute',interrupt_calculation), self.assertRaises(KeyboardInterrupt):
            self.run_week()
        self.assertEqual(self.execute('SELECT COUNT(*) FROM reporting.weekly_cost_runs')[0][0], 0)
        self.assertEqual(self.execute('SELECT COUNT(*) FROM reporting.weekly_ingredient_cost')[0][0], 0)
