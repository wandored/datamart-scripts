"""Opt-in checks against an isolated temporary PostgreSQL instance."""

import csv
import io
import os
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch
from uuid import UUID, uuid4

import psycopg2
from psycopg2 import sql

from db_utils.r365_csv_importers import MENU_ITEM_COLUMNS, POS_ITEM_COLUMNS
from src import menu_item_matching, update_menu_csvs


@unittest.skipUnless(os.environ.get('MENU_TEST_PG_SOCKET'), 'Requires isolated temporary PostgreSQL')
class MenuActivePostgresTests(unittest.TestCase):
    def test_migration_snapshot_reactivation_and_rollback_preserve_mapping(self):
        socket = os.environ['MENU_TEST_PG_SOCKET']
        self.assertTrue(socket.startswith('/tmp/menu-items-pg-'))
        connect = psycopg2.connect
        parameters = dict(host=socket, port=55441, user='menu_test', dbname='postgres')
        admin = connect(**parameters)
        try:
            admin.autocommit = True
            parameters['dbname'] = 'menu_active_' + uuid4().hex
            with admin.cursor() as cur:
                cur.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(parameters['dbname'])))
        finally:
            admin.close()
        connection = connect(**parameters)
        self.addCleanup(connection.close)
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        menus, positions = directory / 'MenuItems.csv', directory / 'PosItems.csv'
        item_id, old_id, pos_id = UUID(int=1), UUID(int=2), UUID(int=3)

        def export(path, columns, rows):
            with path.open('w', newline='') as stream:
                writer = csv.DictWriter(stream, fieldnames=columns)
                writer.writeheader()
                writer.writerows(rows)

        def query(statement, params=None):
            with connection.cursor() as cur:
                cur.execute(statement, params)
                rows = cur.fetchall() if cur.description else []
            connection.commit()
            return rows

        # Simulate the pre-migration installation, including an existing mapping.
        schema = Path('db_utils/schema/r365_pos_menu_items.sql').read_text()
        schema = schema.replace('    is_active boolean NOT NULL DEFAULT TRUE,\n', '')
        start = schema.index('COMMENT ON COLUMN r365.menu_items.is_active')
        schema = schema[:start] + schema[schema.index('COMMIT;', start):]
        query(schema)
        query('CREATE SCHEMA core; CREATE TABLE core.restaurants (id integer PRIMARY KEY)')
        query(Path('db_utils/schema/core_menu_item_mapping.sql').read_text())
        query(Path('db_utils/schema/menu_name_review_migration.sql').read_text())
        query('INSERT INTO core.restaurants VALUES (1)')
        query('INSERT INTO r365.menu_items (id, name) VALUES (%s, %s), (%s, %s)',
              (item_id, 'Casual - Burger', old_id, 'Steakhouse - FRIED'))
        query('INSERT INTO r365.pos_items (id, pos_item_id) VALUES (%s, 1000)', (pos_id,))
        query('INSERT INTO core.menu_item_mapping '
              '(restaurant_id, toast_menu_item_id, r365_menu_item_id, r365_pos_item_id, match_method) '
              "VALUES (1, %s, %s, 1000, 'manual')", (UUID(int=4), old_id))
        migration = Path('db_utils/schema/r365_menu_items_active_migration.sql').read_text()
        query(migration)
        query(migration)
        self.assertEqual(query('SELECT is_active FROM r365.menu_items'), [(True,), (True,)])
        export(positions, POS_ITEM_COLUMNS, [{'Id': str(pos_id), 'PosItemId': '1000'}])
        export(menus, MENU_ITEM_COLUMNS, [{'Id': str(item_id), 'Name': 'Casual - Burger'}])
        output = self.enterContext(redirect_stdout(io.StringIO()))
        self.enterContext(patch.object(update_menu_csvs, 'load_database_parameters', return_value=parameters))
        for _ in range(2):
            update_menu_csvs.update_menu_csvs(menus, positions)
        self.assertEqual(query('SELECT id, is_active FROM r365.menu_items ORDER BY id'),
                         [(item_id, True), (old_id, False)])
        self.assertEqual(query('SELECT r365_menu_item_id FROM core.menu_item_mapping'), [(old_id,)])
        self.assertIn('Marked inactive: Steakhouse - FRIED', output.getvalue())

        # Historical setup rows remain in the CSV but not the stdout work list.
        with connection.cursor() as cur:
            cur.execute('SELECT id, name, is_active, category_2 FROM r365.menu_items ORDER BY id')
            records = [dict(zip(('id', 'name', 'is_active', 'category_2'), row)) for row in cur.fetchall()]
        connection.commit()
        toast = [dict(restaurant_id=i, r365_guid=UUID(int=i), toast_restaurant_id=UUID(int=i),
                      toast_menu_item_id=UUID(int=i), concept=concept, toast_name=name)
                 for i, concept, name in ((1, 'Casual', 'Burger'), (2, 'Steakhouse', 'FRIED'))]
        review = menu_item_matching.build_item_review(toast, records, [])
        self.assertEqual(len(review), 2)
        stdout = io.StringIO()
        with redirect_stdout(stdout):
            menu_item_matching.print_missing_category_2(review)
        self.assertIn('Casual - Burger', stdout.getvalue())
        self.assertNotIn('FRIED', stdout.getvalue())

        # Returning IDs reactivate even when their names changed.
        export(menus, MENU_ITEM_COLUMNS, [{'Id': str(old_id), 'Name': 'Steakhouse - Fried New'}])
        update_menu_csvs.update_menu_csvs(menus, positions)
        self.assertEqual(query('SELECT id, is_active FROM r365.menu_items ORDER BY id'),
                         [(item_id, False), (old_id, True)])
        export(menus, MENU_ITEM_COLUMNS, [])
        with self.assertRaises(ValueError):
            update_menu_csvs.update_menu_csvs(menus, positions)
        self.assertEqual(query('SELECT id, is_active FROM r365.menu_items ORDER BY id'),
                         [(item_id, False), (old_id, True)])

        # A POS constraint failure rolls back menu updates/reactivation too.
        export(menus, MENU_ITEM_COLUMNS, [{'Id': str(item_id), 'Name': 'Changed'}])
        export(positions, POS_ITEM_COLUMNS, [{'Id': str(UUID(int=99)), 'PosItemId': '1000'}])
        with self.assertRaises(psycopg2.errors.UniqueViolation):
            update_menu_csvs.update_menu_csvs(menus, positions)
        self.assertEqual(query('SELECT name, is_active FROM r365.menu_items WHERE id = %s', (item_id,)),
                         [('Casual - Burger', False)])
