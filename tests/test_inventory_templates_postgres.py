"""Opt-in integration test using an isolated local PostgreSQL cluster only."""
import os
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4
import unittest

import psycopg2
from psycopg2 import sql

import test_inventory_templates as unit
from src import update_inventory_templates as sync


@unittest.skipUnless(os.environ.get('INVENTORY_TEST_PG'), 'Requires isolated PostgreSQL on /tmp:55449')
class InventoryPostgresTests(unittest.TestCase):
    export = unit.InventoryTemplateTests.export
    row = unit.InventoryTemplateTests.row
    def test_transactional_sync(self):
        parameters = dict(host='/tmp', port=55449, user='inventory_test', dbname='postgres')
        admin = psycopg2.connect(**parameters)
        try:
            admin.autocommit = True
            with admin.cursor() as cursor:
                database = 'inventory_' + uuid4().hex
                cursor.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(database)))
        finally:
            admin.close()
        parameters['dbname'] = database
        connection = psycopg2.connect(**parameters)
        self.addCleanup(connection.close)

        def query(statement, values=None):
            with connection.cursor() as cursor:
                cursor.execute(statement, values)
                result = cursor.fetchall() if cursor.description else []
            connection.commit()
            return result

        query('''CREATE SCHEMA core; CREATE SCHEMA r365;
                 CREATE TABLE core.restaurants (id integer PRIMARY KEY, r365_guid uuid);
                 CREATE TABLE r365.locations (id uuid PRIMARY KEY, name text);
                 CREATE TABLE r365.inventory_counts (restaurant_id integer);
                 CREATE TABLE r365.v_inventory_counts (location_id uuid, template_name text,
                   business_date date, is_gl_posting boolean, is_completed boolean, is_approved boolean);
                 INSERT INTO core.restaurants VALUES (7, '00000000-0000-0000-0000-000000000007');
                 INSERT INTO r365.locations VALUES ('00000000-0000-0000-0000-000000000007', 'R365 location');
                 INSERT INTO r365.v_inventory_counts VALUES
                   ('00000000-0000-0000-0000-000000000007','Food','2026-01-01',true,true,true);''')
        query(Path('db_utils/schema/r365_inventory_templates_migration.sql').read_text())
        self.enterContext(patch.object(sync, 'load_database_parameters', return_value=parameters))
        path = self.export([self.row(**{'Created On': '01/01/2024 12:00 PM'})], ('Created On',))
        metrics, _ = sync.synchronize(path, source_timezone='UTC')
        self.assertEqual(metrics['Templates inserted'], 1)
        before = query('SELECT * FROM r365.inventory_templates')
        self.assertEqual(sync.synchronize(path, source_timezone='UTC')[0]['Templates unchanged'], 1)
        self.assertEqual(query('SELECT * FROM r365.inventory_templates'), before)
        older = self.export([self.row(**{'Item Count': '13'})])
        self.assertEqual(sync.synchronize(older)[0]['Templates updated'], 1)
        self.assertEqual(query('SELECT created_on, first_imported_at FROM r365.inventory_templates'), [(before[0][8], before[0][10])])
        query("ALTER TABLE r365.inventory_templates ADD CONSTRAINT reject_test CHECK (name <> 'Reject')")
        failed = self.export([self.row(**{'Item Count': '14'}), self.row(**{'ID': '2', 'Name': 'Reject'})])
        with self.assertRaises(psycopg2.IntegrityError):
            sync.synchronize(failed)
        self.assertEqual(query('SELECT item_count FROM r365.inventory_templates'), [(13,)])
        two = self.export([self.row(), self.row(**{'ID': '2'})])
        sync.synchronize(two)
        self.assertEqual(sync.synchronize(older, complete=True, expected_count=1)[0]['Templates deactivated'], 1)
        self.assertEqual(sync.synchronize(two)[0]['Templates updated'], 2)
        before = query('SELECT * FROM r365.inventory_templates ORDER BY id')
        sync.synchronize(older, dry_run=True)
        self.assertEqual(query('SELECT * FROM r365.inventory_templates ORDER BY id'), before)
