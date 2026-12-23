"""End-to-end imports/mapping only on a disposable PostgreSQL Unix socket."""

import csv
from contextlib import redirect_stdout
import importlib
import io
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from uuid import UUID, uuid4

import psycopg2
from psycopg2 import sql

from db_utils.dbconnect import DatabaseConnection
from db_utils.r365_csv_importers import MENU_ITEM_COLUMNS, POS_ITEM_COLUMNS
from src import menu_item_matching, update_menu_csvs

mapping = importlib.import_module('src.menu-mapping')


@unittest.skipUnless(os.environ.get('WEEKLY_COST_TEST_PG_SOCKET'), 'Requires disposable PostgreSQL')
class DailyMappingPostgresTests(unittest.TestCase):
    def setUp(self):
        socket = os.environ['WEEKLY_COST_TEST_PG_SOCKET']
        self.assertTrue(socket.startswith('/tmp/weekly-cost-pg-'))
        self.params = dict(host=socket, port=55449, user='weekly_test', dbname='postgres')
        admin = psycopg2.connect(**self.params)
        try:
            admin.autocommit = True
            self.params['dbname'] = 'daily_mapping_' + uuid4().hex
            with admin.cursor() as cur:
                cur.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(self.params['dbname'])))
        finally:
            admin.close()
        self.addCleanup(self.remove_test_database)
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(redirect_stdout(io.StringIO()))
        for module in (update_menu_csvs, mapping):
            self.enterContext(patch.object(module, 'load_database_parameters', return_value=self.params))
        with DatabaseConnection(connection_parameters=self.params) as db:
            db.execute(Path('db_utils/schema/r365_pos_menu_items.sql').read_text())
            db.execute('''CREATE SCHEMA core; CREATE SCHEMA toast;
                CREATE TABLE core.restaurants (id int PRIMARY KEY, toast_guid uuid, r365_guid uuid,
                                               concept text, active boolean);
                CREATE TABLE toast.menu_items (restaurant_id uuid, id uuid, name text, last_synced_at timestamptz);
                CREATE TABLE toast.selections (restaurant_id uuid, item_id uuid, display_name text,
                                              parent_selection_id uuid, voided boolean, is_current boolean);
                INSERT INTO core.restaurants VALUES
                  (1,'00000000-0000-0000-0000-000000000001','00000000-0000-0000-0000-000000000011','Steakhouse',true),
                  (2,'00000000-0000-0000-0000-000000000002','00000000-0000-0000-0000-000000000012','Steakhouse',true);
                INSERT INTO toast.menu_items VALUES
                  ('00000000-0000-0000-0000-000000000001','00000000-0000-0000-0000-000000000100',
                   'The BT Chocolate Icebox Pie',now()-interval '15 days'),
                  ('00000000-0000-0000-0000-000000000002','00000000-0000-0000-0000-000000000100',
                   'The BT Chocolate Icebox Pie',now()-interval '15 days');
                INSERT INTO toast.selections SELECT
                  restaurant.toast_guid,'00000000-0000-0000-0000-000000000100',
                  'The BT Chocolate Icebox Pie',NULL,false,true
                FROM core.restaurants restaurant CROSS JOIN generate_series(1,3);
            ''')
            db.execute(Path('db_utils/schema/core_menu_item_mapping.sql').read_text())
            db.execute(Path('db_utils/schema/menu_name_review_migration.sql').read_text())
        self.menu_path = self.directory / 'MenuItems.csv'
        self.pos_path = self.directory / 'PosItems.csv'
        self.export_menu()
        self.export(self.pos_path, POS_ITEM_COLUMNS, [
            {'Id': str(UUID(int=300)), 'PosItemId': '88752',
             'POS Item Name': 'Steakhouse - The BT Chocolate Icebox Pie',
             'Menu Item': 'Steakhouse - The BT Chocolate Icebox Pie'}])

    def remove_test_database(self):
        parameters = dict(self.params, dbname='postgres')
        connection = psycopg2.connect(**parameters)
        try:
            connection.autocommit = True
            with connection.cursor() as cursor:
                cursor.execute(sql.SQL('DROP DATABASE {}').format(sql.Identifier(self.params['dbname'])))
        finally:
            connection.close()

    def export(self, path, columns, rows):
        with path.open('w', newline='') as stream:
            writer = csv.DictWriter(stream, fieldnames=columns)
            writer.writeheader()
            writer.writerows(rows)

    def export_menu(self, category=''):
        self.export(self.menu_path, MENU_ITEM_COLUMNS, [
            {'Id': str(UUID(int=200)), 'Name': 'Steakhouse - The BT Chocolate Icebox Pie',
             'Category 2': category}])

    def reconcile(self):
        return mapping.update_mapping(self.directory / 'mapping.csv',
                                      items_report_path=self.directory / 'items.csv')

    def test_catalog_exception_persists_through_repeat_import_and_category_correction(self):
        first = update_menu_csvs.update_menu_csvs(self.menu_path, self.pos_path)
        self.assertEqual(first['Menu records inserted'], 1)
        first = self.reconcile()
        self.assertEqual(first.metrics['Mappings inserted'], 2)
        self.assertEqual(len(first.findings[0].rows), 1)
        self.assertIn('catalog', first.warnings[0])
        second = update_menu_csvs.update_menu_csvs(self.menu_path, self.pos_path)
        self.assertEqual(second['Menu records unchanged'], 1)
        second = self.reconcile()
        self.assertEqual(second.metrics['Mappings inserted'], 0)
        self.assertEqual(second.metrics['Mappings unchanged'], 2)
        self.assertEqual(second.findings[0].rows[0][:5], first.findings[0].rows[0][:5])
        self.export_menu('Dessert')
        updated = update_menu_csvs.update_menu_csvs(self.menu_path, self.pos_path)
        self.assertEqual(updated['Menu records updated'], 1)
        result = self.reconcile()
        self.assertEqual(result.findings[0].rows, [])
        self.assertEqual(result.metrics['Categorized items without recipe (informational)'], 1)
        with DatabaseConnection(connection_parameters=self.params) as db:
            db.execute('SELECT count(*) AS count FROM core.menu_item_mapping')
            self.assertEqual(db.fetchone()['count'], 2)

    def test_invalid_or_empty_csv_preserves_existing_data(self):
        update_menu_csvs.update_menu_csvs(self.menu_path, self.pos_path)
        self.export(self.menu_path, MENU_ITEM_COLUMNS, [])
        with self.assertRaises(ValueError):
            update_menu_csvs.update_menu_csvs(self.menu_path, self.pos_path)
        self.export_menu('Dessert')
        self.pos_path.write_text('invalid\n')
        with self.assertRaises(ValueError):
            update_menu_csvs.update_menu_csvs(self.menu_path, self.pos_path)
        with DatabaseConnection(connection_parameters=self.params) as db:
            db.execute('SELECT category_2,is_active FROM r365.menu_items')
            self.assertEqual(tuple(db.fetchone()), (None, True))

    def test_sales_only_items_are_ignored_even_with_historical_sales(self):
        with DatabaseConnection(connection_parameters=self.params) as db:
            db.execute('''
                INSERT INTO toast.selections
                    (restaurant_id, item_id, display_name, parent_selection_id, voided, is_current)
                VALUES
                    (%s, %s, 'Cheese Mash', NULL, false, true),
                    (%s, %s, 'Rentals', NULL, false, true),
                    (%s, %s, 'Other historical item', NULL, false, true)
            ''', (UUID(int=1), UUID('9260100e-4e39-45e4-9ede-38c3f3405caf'),
                  UUID(int=1), UUID('3b140b5b-e564-4ae4-b67f-c96e5a956426'),
                  UUID(int=1), UUID(int=101)))
            toast_items, _, _, _, _ = menu_item_matching.read_sources(db)
        names = {row['toast_name'] for row in toast_items}
        self.assertIn('The BT Chocolate Icebox Pie', names)
        self.assertNotIn('Other historical item', names)
        self.assertNotIn('Cheese Mash', names)
        self.assertNotIn('Rentals', names)
