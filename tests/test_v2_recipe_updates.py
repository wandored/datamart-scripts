"""Offline checks for target isolation, input validation, and atomic writes."""

import io
import json
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch
from uuid import UUID

import pandas as pd
import psycopg2
from psycopg2 import sql

from db_utils.r365_csv_importers import INGREDIENT_COLUMNS, RECIPE_COLUMNS
from db_utils.v2_config import ConfigurationError, DATABASE_KEYS, load_database_parameters
from src import run_v2_updates, update_recipe_csvs


def render_sql(node, context=None):
    if isinstance(node, sql.Composed):
        return ''.join(render_sql(part) for part in node.seq)
    if isinstance(node, sql.Identifier):
        return '.'.join('"' + part.replace('"', '""') + '"' for part in node.strings)
    return node.string


class V2ConfigurationTests(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.path = Path(directory) / 'config.json'
        self.settings = {key: 'test-only' for key in DATABASE_KEYS.values()}
        self.settings['PSYCOPG2_DATABASE'] = 'DataMart-V2'

    def save(self, settings):
        self.path.write_text(json.dumps(settings))

    def test_only_explicit_v2_database_settings_are_returned(self):
        self.save({**self.settings, 'unrelated': 'ignored'})
        parameters = load_database_parameters(self.path)
        self.assertEqual(parameters, {
            parameter: self.settings[key] for parameter, key in DATABASE_KEYS.items()
        })

    def test_database_name_comes_from_config_instead_of_system_label(self):
        self.settings['PSYCOPG2_DATABASE'] = 'configured_database_name'
        self.save(self.settings)
        self.assertEqual(load_database_parameters(self.path)['database'], 'configured_database_name')

    def test_invalid_settings_fail_without_exposing_values(self):
        for settings in [[], {}, {**self.settings, 'PSYCOPG2_PASS': ''},
                         {**self.settings, 'PSYCOPG2_DATABASE': ''}]:
            with self.subTest(settings_type=type(settings).__name__):
                self.save(settings)
                with self.assertRaises(ValueError) as error:
                    load_database_parameters(self.path)
                self.assertNotIn('test-only', str(error.exception))
        self.path.write_text('{invalid')
        with self.assertRaises(ValueError):
            load_database_parameters(self.path)
        with self.assertRaises(ValueError):
            load_database_parameters(self.path.with_name('missing.json'))

    def test_imports_and_help_do_not_load_legacy_configuration(self):
        result = subprocess.run([
            sys.executable, '-c',
            'import sys; from src import update_recipe_csvs; '
            'assert "db_utils.config" not in sys.modules; '
            'update_recipe_csvs.main(["--help"])',
        ], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)


class V2RecipeUpdateTests(unittest.TestCase):
    def setUp(self):
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.recipes = directory / 'recipes.csv'
        self.ingredients = directory / 'ingredients.csv'
        self.export(self.recipes, RECIPE_COLUMNS, [{'ID': str(UUID(int=1)), 'Name': 'Recipe'}])
        self.export(self.ingredients, INGREDIENT_COLUMNS, [
            {'Recipe': 'Recipe', 'Item': 'Item', 'Qty': '1.5', 'UofM': 'Each'},
        ])
        self.output = self.enterContext(redirect_stdout(io.StringIO()))
        self.parameters = {'host': 'test-only', 'database': 'DataMart-V2',
                           'user': 'test-only', 'password': 'test-only'}
        self.config = self.enterContext(patch.object(
            update_recipe_csvs, 'load_database_parameters', return_value=self.parameters
        ))
        self.connection = Mock(autocommit=False)
        self.connection.cursor.return_value.fetchone.return_value = {'sequence': None}
        self.connect = self.enterContext(patch(
            'db_utils.dbconnect.psycopg2.connect', return_value=self.connection
        ))
        self.enterContext(patch.object(update_recipe_csvs, 'validate_schema', return_value={}))
        self.enterContext(patch.object(update_recipe_csvs.ingredient_snapshot, 'read_state', return_value={
            'recipe_items': [], 'ingredients': [], 'purchase_items': [{'id': UUID(int=2), 'name': 'Item'}],
            'historical_names': [],
        }))
        self.execute = self.enterContext(patch('db_utils.dbconnect.execute_values'))
        self.enterContext(patch.object(sql.Composed, 'as_string', render_sql))

    def export(self, path, columns, rows):
        pd.DataFrame(rows, columns=columns).fillna('').to_csv(path, index=False)

    def run_update(self, **kwargs):
        update_recipe_csvs.update_recipe_csvs(self.recipes, self.ingredients, **kwargs)

    def test_both_updates_use_v2_connection_and_one_transaction(self):
        self.run_update()
        self.connect.assert_called_once_with(**self.parameters)
        staging, recipes = self.execute.call_args_list
        self.assertIn('pg_temp.ingredient_snapshot', staging.args[1])
        self.assertGreater(staging.args[2][0][0], 0)
        self.assertIn('INSERT INTO "r365"."recipe_items"', recipes.args[1])
        self.assertIn('ON CONFLICT ("id")', recipes.args[1])
        self.connection.commit.assert_called_once()
        self.connection.rollback.assert_not_called()
        self.assertIn('ingredient_rows_after=1', self.output.getvalue())

    def test_second_write_failure_rolls_back_both_tables(self):
        self.execute.side_effect = [None, psycopg2.DataError('synthetic failure')]
        with self.assertRaises(psycopg2.DataError):
            self.run_update()
        self.connection.rollback.assert_called_once()
        self.connection.commit.assert_not_called()
        self.assertNotIn('committed:', self.output.getvalue())

    def test_missing_or_malformed_second_export_prevents_all_writes(self):
        row = {'Recipe': 'Recipe', 'Item': 'Item', 'UofM': 'Each'}
        self.export(self.ingredients, INGREDIENT_COLUMNS, [{**row, 'Recipe': ''}])
        with self.assertRaises(ValueError):
            self.run_update()
        self.ingredients = self.ingredients.with_name('missing.csv')
        with self.assertRaises(FileNotFoundError):
            self.run_update()
        self.config.assert_not_called()
        self.connect.assert_not_called()

    def test_dry_run_validates_without_credentials_or_connection(self):
        self.run_update(dry_run=True)
        self.config.assert_not_called()
        self.connect.assert_not_called()

    def test_header_only_exports_fail_before_connection(self):
        self.export(self.recipes, RECIPE_COLUMNS, [])
        self.export(self.ingredients, INGREDIENT_COLUMNS, [])
        with self.assertRaisesRegex(ValueError, 'nonempty'):
            self.run_update()
        self.connect.assert_not_called()
        self.execute.assert_not_called()

    def test_cli_database_errors_are_sanitized_and_return_failure(self):
        self.execute.side_effect = psycopg2.DataError('private source value')
        with redirect_stderr(io.StringIO()) as errors, self.assertRaises(SystemExit) as exit:
            update_recipe_csvs.main(['--recipe-items-csv', str(self.recipes),
                                     '--ingredients-csv', str(self.ingredients)])
        self.assertEqual(exit.exception.code, 1)
        self.assertNotIn('private source value', errors.getvalue())

    def test_malformed_rows_and_duplicate_headers_fail_offline(self):
        for content in ('Recipe,Recipe\nA,B\n', ','.join(INGREDIENT_COLUMNS) + '\nA,B\n'):
            with self.subTest(content=content):
                self.ingredients.write_text(content)
                with self.assertRaises(ValueError):
                    self.run_update(dry_run=True)
        self.config.assert_not_called()
        self.connect.assert_not_called()

    def test_repeated_ingredient_lines_are_accepted_offline(self):
        row = {'Recipe': 'Recipe', 'Item': 'Item', 'UofM': 'Each'}
        self.export(self.ingredients, INGREDIENT_COLUMNS, [row, row])
        self.run_update(dry_run=True)
        self.assertIn('ingredients=2', self.output.getvalue())
        self.connect.assert_not_called()

    def test_safe_sqlstate_and_constraint_diagnostics(self):
        error = Mock(pgcode='23514', diag=Mock(constraint_name='ingredients_item_identity_check'))
        message = update_recipe_csvs.safe_database_error(error)
        self.assertIn('23514 (CHECK_VIOLATION)', message)
        self.assertIn('constraint=ingredients_item_identity_check', message)
        error.diag.constraint_name = 'unsafe name containing a source value'
        self.assertNotIn('unsafe', update_recipe_csvs.safe_database_error(error))

    def test_cli_shows_safe_configuration_error(self):
        self.config.side_effect = ConfigurationError('Missing required database settings: HOST_SERVER')
        with redirect_stderr(io.StringIO()) as errors, self.assertRaises(SystemExit) as exit:
            update_recipe_csvs.main(['--recipe-items-csv', str(self.recipes),
                                     '--ingredients-csv', str(self.ingredients)])
        self.assertEqual(exit.exception.code, 1)
        self.assertIn('Missing required database settings: HOST_SERVER', errors.getvalue())
        self.connect.assert_not_called()


class V2RunnerTests(unittest.TestCase):
    def test_runner_forwards_read_only_options_to_every_module(self):
        from src.maintenance_results import ModuleResult, RunOptions
        calls = []
        def execute(spec, options):
            calls.append((spec.identifier, options.dry_run))
            return ModuleResult(spec.identifier)
        specs = run_v2_updates.select_modules(run_v2_updates.REGISTRY)
        run_v2_updates.run_modules(specs, RunOptions(dry_run=True), execute)
        self.assertTrue(all(dry for _, dry in calls))
        self.assertIn(('menu-mapping', True), calls)

    def test_runner_continues_independent_module_on_failure(self):
        from src.maintenance_registry import ModuleSpec
        from src.maintenance_results import ModuleResult, RunOptions
        specs = [ModuleSpec('first', 'First', 'first', 1), ModuleSpec('second', 'Second', 'second', 2)]
        run = Mock(side_effect=[ModuleResult('first', 'FAILED'), ModuleResult('second')])
        results = run_v2_updates.run_modules(specs, RunOptions(), run)
        self.assertEqual(run.call_count, 2)
        self.assertEqual(results['second'].status, 'SUCCESS')


if __name__ == '__main__':
    unittest.main()
