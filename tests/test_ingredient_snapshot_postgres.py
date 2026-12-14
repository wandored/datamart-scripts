"""Opt-in disposable PostgreSQL tests. Never reads application credentials.

RECIPE_TEST_PG_SOCKET must point to a disposable Unix socket under /tmp.
Each test creates a fresh database and leaves it for instance teardown.
"""

import io
import os
from pathlib import Path
import tempfile
import unittest
from contextlib import closing, redirect_stdout
from unittest.mock import patch
from uuid import UUID, uuid4

import pandas as pd
import psycopg2
from psycopg2 import sql

from db_utils.dbconnect import DatabaseConnection
from db_utils.r365_csv_importers import INGREDIENT_COLUMNS, RECIPE_COLUMNS
from src import update_recipe_csvs
from src.ingredient_snapshot import SnapshotError
from src.recipe_schema import validate_schema, VIEWS


@unittest.skipUnless(os.environ.get('RECIPE_TEST_PG_SOCKET'), 'Requires disposable PostgreSQL socket')
class PostgresSnapshotTests(unittest.TestCase):
    def setUp(self):
        socket = Path(os.environ['RECIPE_TEST_PG_SOCKET']).resolve()
        if not socket.is_relative_to('/tmp'):
            raise RuntimeError('Tests require an isolated Unix socket under /tmp')
        self.parameters = dict(host=str(socket), port=55439, dbname='postgres')
        with closing(psycopg2.connect(**self.parameters)) as conn:
            conn.autocommit = True
            with conn.cursor() as cur:
                database = 'recipe_test_' + uuid4().hex
                cur.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(database)))
        self.parameters['dbname'] = database
        with psycopg2.connect(**self.parameters) as conn, conn.cursor() as cur:
            cur.execute(Path('db_utils/schema/r365_recipes.sql').read_text())
            cur.execute('CREATE TABLE r365.purchase_items (id uuid PRIMARY KEY, name text)')
            cur.execute('INSERT INTO r365.purchase_items VALUES (%s, %s)', (UUID(int=2), 'Item'))
            for name in VIEWS:
                cur.execute(sql.SQL('CREATE VIEW r365.{} AS SELECT recipe_id, item_id, qty FROM r365.ingredients').format(sql.Identifier(name)))
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.recipes = self.directory / 'recipes.csv'
        self.ingredients = self.directory / 'ingredients.csv'
        pd.DataFrame([{'ID': str(UUID(int=1)), 'Name': 'Recipe'}], columns=RECIPE_COLUMNS).fillna('').to_csv(self.recipes, index=False)
        self.rows = [{'Recipe': 'Recipe', 'Item': 'Item', 'Qty': '1.1234567890123456789', 'UofM': 'Each'}]
        self.export()
        self.enterContext(patch.object(update_recipe_csvs, 'load_database_parameters', return_value=self.parameters))
        self.output = self.enterContext(redirect_stdout(io.StringIO()))

    def export(self):
        pd.DataFrame(self.rows, columns=INGREDIENT_COLUMNS).fillna('').to_csv(self.ingredients, index=False)

    def run_import(self, **kwargs):
        return update_recipe_csvs.update_recipe_csvs(self.recipes, self.ingredients, **kwargs)

    def query(self, statement):
        with psycopg2.connect(**self.parameters) as conn, conn.cursor() as cur:
            cur.execute(statement)
            return cur.fetchall() if cur.description else None

    def test_production_schema_idempotency_precision_and_views(self):
        before = self.query("SELECT oid, relname, relowner, relacl FROM pg_class WHERE relnamespace='r365'::regnamespace ORDER BY oid")
        plan = self.run_import()
        row = self.query('SELECT ingredient_line_id, recipe_id, item_id, item_type, qty FROM r365.ingredients')[0]
        self.assertTrue(0 < row[0] <= 2**63 - 1)
        self.assertEqual(row[1:4], (UUID(int=1), UUID(int=2), 'purchase_item'))
        self.assertEqual(str(row[4]), '1.1234567890123456789')
        self.assertEqual(self.run_import()['counts']['new_ingredient_lines'], 0)
        self.assertEqual(self.run_import()['counts']['updated_ingredient_lines'], 0)
        self.assertEqual(before, self.query("SELECT oid, relname, relowner, relacl FROM pg_class WHERE relnamespace='r365'::regnamespace ORDER BY oid"))
        self.assertEqual(plan['counts']['ingredient_rows_after'], 1)

    def test_plain_bigint_without_default_is_supported(self):
        self.query('ALTER TABLE r365.ingredients ALTER COLUMN ingredient_line_id DROP IDENTITY')
        self.run_import()
        identity = self.query('SELECT ingredient_line_id FROM r365.ingredients')[0][0]
        self.assertTrue(0 < identity <= 2**63 - 1)
        self.assertEqual(self.run_import()['counts']['new_ingredient_lines'], 0)

    def test_repeats_changes_and_removals(self):
        self.rows *= 10
        self.export()
        self.run_import()
        initial = self.query('SELECT ingredient_line_id FROM r365.ingredients ORDER BY ingredient_line_id')
        self.rows.pop()
        self.rows = [dict(self.rows[0], Qty='1.1234567890123456789') for _ in range(8)] + [dict(self.rows[0], Qty='3')]
        self.export()
        # Two old indistinguishable lines remain for one edited line: no arbitrary pairing.
        with self.assertRaisesRegex(SnapshotError, 'Ambiguous edited'):
            self.run_import()
        self.rows = [dict(self.rows[0], Qty='1.1234567890123456789') for _ in range(9)]
        self.export()
        plan = self.run_import()
        self.assertEqual(plan['counts']['removed_ingredient_lines'], 1)
        self.assertEqual(self.query('SELECT count(*) FROM r365.ingredients'), [(9,)])
        self.assertEqual(initial[:9], self.query('SELECT ingredient_line_id FROM r365.ingredients ORDER BY ingredient_line_id'))

    def test_quantity_and_uom_edit_reuses_id(self):
        self.run_import()
        identity = self.query('SELECT ingredient_line_id FROM r365.ingredients')
        self.rows[0].update(Qty='2', UofM='Oz')
        self.export()
        self.run_import()
        self.assertEqual(identity, self.query('SELECT ingredient_line_id FROM r365.ingredients'))
        self.assertEqual(self.query('SELECT qty::text, uofm FROM r365.ingredients'), [('2', 'Oz')])

    def test_failure_after_recipe_upsert_rolls_back_both(self):
        self.run_import()
        self.query("CREATE FUNCTION r365.reject_test_update() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'synthetic test failure'; END $$")
        self.query('CREATE TRIGGER reject_update BEFORE UPDATE ON r365.ingredients FOR EACH ROW EXECUTE FUNCTION r365.reject_test_update()')
        pd.DataFrame([{'ID': str(UUID(int=1)), 'Name': 'Recipe', 'Description': 'changed'}], columns=RECIPE_COLUMNS).fillna('').to_csv(self.recipes, index=False)
        self.rows[0]['Qty'] = '9'
        self.export()
        with self.assertRaises(psycopg2.Error):
            self.run_import()
        self.assertEqual(self.query('SELECT description FROM r365.recipe_items'), [(None,)])
        self.assertEqual(str(self.query('SELECT qty FROM r365.ingredients')[0][0]), '1.1234567890123456789')

    def test_staging_constraint_failure_precedes_recipe_write(self):
        self.query('ALTER TABLE r365.ingredients ADD CONSTRAINT positive_test_qty CHECK (qty > 0)')
        self.rows[0]['Qty'] = '-1'
        self.export()
        with patch.object(update_recipe_csvs.ingredient_snapshot, 'write_to_db') as write:
            with self.assertRaises(psycopg2.errors.CheckViolation) as raised:
                self.run_import()
            write.assert_not_called()
        self.assertIn('23514', update_recipe_csvs.safe_database_error(raised.exception))
        self.assertEqual(self.query('SELECT count(*) FROM r365.recipe_items'), [(0,)])

    def test_read_only_post_import_verification_sql(self):
        self.run_import()
        with psycopg2.connect(**self.parameters) as conn, conn.cursor() as cur:
            cur.execute(Path('db_utils/schema/r365_recipe_post_import_verify.sql').read_text())
        self.assertEqual(self.query('SELECT count(*) FROM r365.ingredients'), [(1,)])

    def test_read_only_validation_and_missing_constraint(self):
        update_recipe_csvs.check_database_schema()
        self.assertEqual(self.query('SELECT count(*) FROM r365.recipe_items'), [(0,)])
        with DatabaseConnection(connection_parameters=self.parameters) as db:
            db.execute('SET TRANSACTION READ ONLY')
            validate_schema(db)
            db.execute('SHOW transaction_read_only')
            self.assertEqual(db.fetchone()[0], 'on')
        self.query('ALTER TABLE r365.ingredients DROP CONSTRAINT ingredients_item_identity_check')
        with self.assertRaisesRegex(SnapshotError, 'identity_check'):
            self.run_import()
        self.assertEqual(self.query('SELECT count(*) FROM r365.recipe_items'), [(0,)])

    def test_missing_column_index_view_and_wrong_type_detected(self):
        checks = [
            ('DROP INDEX r365.ingredients_item_id_idx', 'item_id index'),
            ('ALTER TABLE r365.ingredients ALTER COLUMN ingredient_line_id TYPE integer', 'type bigint'),
            ('ALTER TABLE r365.ingredients DROP COLUMN ingredient_line_id', 'ingredient_line_id'),
            ('DROP VIEW r365.v_waste', 'views are missing'),
        ]
        for statement, message in checks:
            with self.subTest(statement=statement):
                conn = psycopg2.connect(**self.parameters)
                try:
                    with conn.cursor() as cur:
                        cur.execute(statement)
                    db = DatabaseConnection(connection_parameters=self.parameters)
                    db.conn = conn
                    from psycopg2.extras import DictCursor
                    db.cur = conn.cursor(cursor_factory=DictCursor)
                    with self.assertRaisesRegex(SnapshotError, message):
                        validate_schema(db)
                finally:
                    conn.rollback()
                    conn.close()

    def test_empty_and_incomplete_exports_never_change_tables(self):
        self.rows *= 10
        self.export()
        self.run_import()
        for rows in (self.rows[:1], []):
            self.rows = rows
            self.export()
            with self.assertRaises(SnapshotError):
                self.run_import()
            self.assertEqual(self.query('SELECT count(*) FROM r365.ingredients'), [(10,)])


if __name__ == '__main__':
    unittest.main()
