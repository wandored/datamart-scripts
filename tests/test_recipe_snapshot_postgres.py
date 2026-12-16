"""Opt-in snapshot and reporting migrations against isolated PostgreSQL only."""

import io
import os
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch
from uuid import UUID, uuid4

import pandas as pd
import psycopg2
from psycopg2 import sql

from db_utils.r365_csv_importers import INGREDIENT_COLUMNS, RECIPE_COLUMNS
from src import refresh_reporting, update_recipe_csvs


@unittest.skipUnless(os.environ.get('RECIPE_TEST_PG_SOCKET'), 'Requires isolated recipe PostgreSQL')
class RecipeSnapshotPostgresTests(unittest.TestCase):
    def setUp(self):
        socket = os.environ['RECIPE_TEST_PG_SOCKET']
        self.assertTrue(socket.startswith('/tmp/recipe-snapshot-pg-'))
        self.params = dict(host=socket, port=55443, user='recipe_test', dbname='postgres')
        admin = psycopg2.connect(**self.params)
        try:
            admin.autocommit = True
            self.params['dbname'] = 'recipe_' + uuid4().hex
            with admin.cursor() as cur:
                cur.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(self.params['dbname'])))
        finally:
            admin.close()
        self.connection = psycopg2.connect(**self.params)
        self.addCleanup(self.connection.close)
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.recipe_path, self.line_path = self.directory / 'recipes.csv', self.directory / 'lines.csv'
        self.output = self.enterContext(redirect_stdout(io.StringIO()))
        self.enterContext(patch.object(update_recipe_csvs, 'load_database_parameters', return_value=self.params))
        self.enterContext(patch.object(refresh_reporting, 'load_database_parameters', return_value=self.params))
        source = Path('db_utils/schema/r365_recipes.sql').read_text()
        self.query(source[:source.index('CREATE TABLE IF NOT EXISTS r365.ingredients')])
        self.query('''CREATE TABLE r365.ingredients (
            recipe text NOT NULL, item text NOT NULL, qty numeric, uofm text NOT NULL,
            yield_percent numeric, instructions text, created_by text, created_on timestamp,
            modified_by text, modified_on timestamp, PRIMARY KEY (recipe, item, uofm));
            CREATE TABLE r365.purchase_items (id uuid PRIMARY KEY, name text);
            GRANT SELECT ON r365.ingredients TO PUBLIC;
        ''')
        self.query(Path('tests/fixtures/recipe_reporting_baseline.sql').read_text())
        self.query('GRANT SELECT ON r365.v_recipe_ingredients TO PUBLIC')
        self.query('INSERT INTO r365.units_of_measure VALUES (%s, %s, 1, %s, 3)',
                   (UUID(int=900), 'Each', UUID(int=900)))
        self.query('INSERT INTO r365.units_of_measure VALUES (%s, %s, 1, %s, 1)',
                   (UUID(int=901), 'Oz', UUID(int=901)))
        self.query('INSERT INTO r365.test_equivalences VALUES (%s, 3, %s, %s, 1), '
                   '(%s, 1, %s, %s, 8)',
                   (UUID(int=100), UUID(int=900), 'Each', UUID(int=100), UUID(int=901), 'Weight'))

    def query(self, statement, params=None):
        with self.connection.cursor() as cur:
            cur.execute(statement, params)
            result = cur.fetchall() if cur.description else []
        self.connection.commit()
        return result

    def export(self, recipes, lines):
        pd.DataFrame(recipes, columns=RECIPE_COLUMNS).fillna('').to_csv(self.recipe_path, index=False)
        pd.DataFrame(lines, columns=INGREDIENT_COLUMNS).fillna('').to_csv(self.line_path, index=False)

    def sync(self, **kwargs):
        return update_recipe_csvs.update_recipe_csvs(
            self.recipe_path, self.line_path, report_path=self.directory / 'review.json', **kwargs)

    def migrate_identifiers(self):
        migration = Path('db_utils/schema/r365_ingredient_identifiers_migration.sql').read_text()
        self.query(migration)
        self.query(migration)

    def test_honey_initialization_duplicates_renames_view_contract_and_refresh(self):
        recipes, lines = [], []
        for i in range(1, 26):
            name = f'Recipe {i}'
            recipes.append({'ID': str(UUID(int=i)), 'Name': name, 'Yield Qty': '1',
                            'Yield UofM': 'Each', 'Active': 'True'})
            lines.append({'Recipe': name, 'Item': 'OTHER Honey Butter', 'Qty': '1',
                          'UofM': 'Each', 'Yield percent': '100'})
            self.query('INSERT INTO r365.recipe_items (id,name,yield_qty,yield_uofm,active) '
                       'VALUES (%s,%s,1,%s,true)', (UUID(int=i), name, 'Each'))
            for item in ('OTHER Butter Honey', 'OTHER Honey Butter'):
                self.query('INSERT INTO r365.ingredients (recipe,item,qty,uofm,yield_percent) '
                           'VALUES (%s,%s,1,%s,100)', (name, item, 'Each'))
        self.query('INSERT INTO r365.purchase_items VALUES (%s,%s)', (UUID(int=100), 'OTHER Honey Butter'))
        self.export(recipes, lines + lines[:1])  # One legitimate repeated source line.
        table_identity = self.query("SELECT oid, relacl FROM pg_class WHERE oid='r365.ingredients'::regclass")
        view_identity = self.query("SELECT oid, relacl FROM pg_class WHERE oid='r365.v_recipe_ingredients'::regclass")
        contract = self.query("SELECT attname, atttypid FROM pg_attribute WHERE attrelid="
                              "'r365.v_recipe_ingredients'::regclass AND attnum>0 ORDER BY attnum")
        conversion_definition = self.query("SELECT pg_get_functiondef('r365.convert_uom(uuid,double precision,uuid,uuid)'::regprocedure)")
        recursive_definition = self.query("SELECT pg_get_viewdef('r365.v_recipe_components'::regclass)")
        conversion_before = self.query('SELECT r365.convert_uom(%s,2,%s,%s)',
                                       (UUID(int=100), UUID(int=900), UUID(int=901)))
        self.assertEqual(conversion_before, [(16.0,)])
        # Pre-migration preview reads only; it can validate initialization first.
        preview = self.sync(dry_run=True, allow_large_reduction=True)
        self.assertEqual(preview['counts']['ingredient_removed'], 25)
        self.assertEqual(self.query('SELECT count(*) FROM r365.ingredients'), [(50,)])
        self.migrate_identifiers()
        with self.assertRaises(psycopg2.errors.RaiseException):
            self.query(Path('db_utils/schema/r365_recipe_ingredients_uuid_view_migration.sql').read_text())
        self.connection.rollback()
        plan = self.sync(allow_large_reduction=True)
        self.assertEqual(plan['counts']['ingredient_removed'], 25)
        self.assertEqual(self.query("SELECT count(*) FROM r365.ingredients WHERE item='OTHER Butter Honey'"), [(0,)])
        self.assertEqual(self.query('SELECT count(*) FROM r365.ingredients WHERE item_id=%s',
                                    (UUID(int=100),)), [(26,)])
        self.assertEqual(self.query("SELECT oid, relacl FROM pg_class WHERE oid='r365.ingredients'::regclass"),
                         table_identity)
        ids_before = self.query('SELECT ingredient_line_id FROM r365.ingredients ORDER BY ingredient_line_id')
        repeated = self.sync()
        self.assertEqual(repeated['counts']['ingredient_unchanged'], 26)
        self.assertFalse(repeated['changes'])
        self.assertEqual(self.query('SELECT ingredient_line_id FROM r365.ingredients ORDER BY ingredient_line_id'), ids_before)
        # Current master rename plus unchanged UUID resolves stale ingredient CSV.
        self.query('UPDATE r365.purchase_items SET name=%s WHERE id=%s', ('OTHER New Butter', UUID(int=100)))
        recipes[0]['Name'] = 'Renamed Recipe 1'
        self.export(recipes, lines + lines[:1])
        renamed = self.sync()
        self.assertEqual(renamed['counts']['ingredient_renamed'], 26)
        self.assertEqual(renamed['counts']['recipe_renamed'], 1)
        migration = Path('db_utils/schema/r365_recipe_ingredients_uuid_view_migration.sql').read_text()
        self.query(migration)
        self.assertEqual(self.query("SELECT oid, relacl FROM pg_class WHERE oid='r365.v_recipe_ingredients'::regclass"), view_identity)
        self.assertEqual(self.query("SELECT attname, atttypid FROM pg_attribute WHERE attrelid="
                                   "'r365.v_recipe_ingredients'::regclass AND attnum>0 ORDER BY attnum"), contract)
        self.assertEqual(self.query("SELECT pg_get_viewdef('r365.v_recipe_components'::regclass)"), recursive_definition)
        self.assertEqual(self.query("SELECT pg_get_functiondef('r365.convert_uom(uuid,double precision,uuid,uuid)'::regprocedure)"), conversion_definition)
        self.assertEqual(self.query('SELECT r365.convert_uom(%s,2,%s,%s)',
                                    (UUID(int=100), UUID(int=900), UUID(int=901))), conversion_before)
        self.assertEqual(self.query('SELECT count(*) FROM r365.mv_recipe_components WHERE calculation_valid'), [(26,)])
        with self.assertLogs(refresh_reporting.logger, level='INFO'):
            refresh_reporting.refresh_reporting()
        self.assertEqual(self.query('SELECT count(*) FROM r365.mv_recipe_components'), [(26,)])
        self.export(recipes[:1], lines[:1])
        with self.assertRaisesRegex(ValueError, '20%'):
            self.sync()
        self.assertEqual(self.query('SELECT count(*) FROM r365.ingredients'), [(26,)])

    def test_unresolved_no_name_fallback_atomic_rollback_and_invalid_snapshot(self):
        self.query('INSERT INTO r365.purchase_items VALUES (%s,%s)', (UUID(int=100), 'Item'))
        self.migrate_identifiers()
        recipes = [{'ID': str(UUID(int=1)), 'Name': 'Recipe', 'Yield Qty': '1', 'Yield UofM': 'Each'}]
        lines = [{'Recipe': 'Recipe', 'Item': 'Unknown', 'Qty': '1', 'UofM': 'Each', 'Yield percent': '100'}]
        self.export(recipes, lines)
        plan = self.sync()
        self.assertEqual(plan['counts']['unresolved'], 1)
        self.query(Path('db_utils/schema/r365_recipe_ingredients_uuid_view_migration.sql').read_text())
        self.query('INSERT INTO r365.purchase_items VALUES (%s,%s)', (UUID(int=101), 'Unknown'))
        self.assertEqual(self.query('SELECT ingredient_id, ingredient_resolved FROM r365.v_recipe_ingredients'),
                         [(None, False)])
        before = self.query('SELECT * FROM r365.ingredients')
        self.sync(dry_run=True)
        self.assertEqual(self.query('SELECT * FROM r365.ingredients'), before)
        self.query('ALTER TABLE r365.ingredients ADD CONSTRAINT test_qty CHECK(qty < 10)')
        recipes[0]['Name'] = 'Changed Recipe'
        lines[0].update(Recipe='Changed Recipe', Qty='99')
        self.export(recipes, lines)
        with self.assertRaises(psycopg2.errors.CheckViolation):
            self.sync()
        self.assertEqual(self.query('SELECT name FROM r365.recipe_items'), [('Recipe',)])
        self.assertEqual(self.query('SELECT * FROM r365.ingredients'), before)
        self.export([], [])
        with self.assertRaises(ValueError):
            self.sync()
        self.assertEqual(self.query('SELECT * FROM r365.ingredients'), before)
        self.assertEqual(self.query('SELECT name FROM r365.purchase_items ORDER BY id'), [('Item',), ('Unknown',)])
        # A removed definition with a menu dependency remains as an inactive master.
        self.query('CREATE TABLE r365.menu_items(recipe_id uuid)')
        self.query('INSERT INTO r365.menu_items VALUES (%s)', (UUID(int=1),))
        self.export([{'ID': str(UUID(int=2)), 'Name': 'New Recipe'}],
                    [{'Recipe': 'New Recipe', 'Item': 'Item', 'Qty': '1', 'UofM': 'Each'}])
        retired = self.sync(allow_large_reduction=True)
        self.assertEqual(retired['counts']['recipe_retired'], 1)
        self.assertEqual(retired['dependencies'][0]['table'], 'r365.menu_items')
        self.assertEqual(self.query('SELECT active FROM r365.recipe_items WHERE id=%s', (UUID(int=1),)), [(False,)])

    def test_nested_prep_rename_keeps_recursive_calculation(self):
        self.query('INSERT INTO r365.purchase_items VALUES (%s,%s)', (UUID(int=100), 'Item'))
        self.migrate_identifiers()
        recipes = [dict(ID=str(UUID(int=1)), Name='Recipe', **{'Yield Qty': '1', 'Yield UofM': 'Each'}),
                   dict(ID=str(UUID(int=2)), Name='Prep', **{'Yield Qty': '2', 'Yield UofM': 'Each'})]
        lines = [{'Recipe': 'Recipe', 'Item': 'Prep', 'Qty': '2', 'UofM': 'Each', 'Yield percent': '100'},
                 {'Recipe': 'Prep', 'Item': 'Item', 'Qty': '3', 'UofM': 'Each', 'Yield percent': '100'}]
        self.export(recipes, lines)
        self.sync()
        self.query(Path('db_utils/schema/r365_recipe_ingredients_uuid_view_migration.sql').read_text())
        self.assertEqual(self.query('SELECT required_quantity FROM r365.mv_recipe_components '
                                   'WHERE root_recipe_id=%s', (UUID(int=1),)), [(3.0,)])
        recipes[1]['Name'] = 'New Prep'
        lines[1]['Qty'] = '4'
        self.export(recipes, lines)  # Both ingredient parent and item still use the prior prep name.
        renamed = self.sync()
        self.assertEqual(renamed['counts']['recipe_renamed'], 1)
        self.assertEqual(renamed['counts']['ingredient_renamed'], 1)
        self.assertEqual(self.query('SELECT item_id FROM r365.ingredients WHERE recipe_id=%s',
                                    (UUID(int=1),)), [(UUID(int=2),)])
        with self.assertLogs(refresh_reporting.logger, level='INFO'):
            refresh_reporting.refresh_reporting()
        self.assertEqual(self.query('SELECT required_quantity FROM r365.mv_recipe_components '
                                   'WHERE root_recipe_id=%s', (UUID(int=1),)), [(4.0,)])
        self.assertEqual(self.query('SELECT quantity FROM r365.mv_recipe_item_quantities '
                                   'WHERE recipe_id=%s AND item_id=%s',
                                   (UUID(int=1), UUID(int=100))), [(4.0,)])
