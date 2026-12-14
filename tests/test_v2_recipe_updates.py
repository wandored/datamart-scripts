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
        self.report = directory / 'review.json'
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
        self.connect = self.enterContext(patch(
            'db_utils.dbconnect.psycopg2.connect', return_value=self.connection
        ))
        self.execute = self.enterContext(patch('db_utils.dbconnect.execute_values'))
        self.enterContext(patch.object(sql.Composed, 'as_string', render_sql))
        self.state = self.enterContext(patch.object(update_recipe_csvs.recipe_snapshot, 'read_state',
            return_value=dict(recipe_items=[], ingredients=[], historical_names=[],
                              purchase_items=[dict(id=UUID(int=100), name='Item')])))
        self.enterContext(patch.object(update_recipe_csvs.recipe_snapshot, 'recipe_dependencies', return_value=[]))

    def export(self, path, columns, rows):
        pd.DataFrame(rows, columns=columns).fillna('').to_csv(path, index=False)

    def run_update(self, **kwargs):
        update_recipe_csvs.update_recipe_csvs(self.recipes, self.ingredients, report_path=self.report, **kwargs)

    def test_both_upserts_use_v2_connection_and_one_transaction(self):
        self.run_update()
        self.connect.assert_called_once_with(**self.parameters)
        ingredients, recipes, history = self.execute.call_args_list
        self.assertIn('INSERT INTO "r365"."recipe_items"', recipes.args[1])
        self.assertIn('ON CONFLICT ("id")', recipes.args[1])
        self.assertEqual(recipes.args[2][0][0], UUID(int=1))
        self.assertIn('INSERT INTO ingredient_snapshot', ingredients.args[1])
        self.assertIn('recipe_reference_names', history.args[1])
        self.connection.commit.assert_called_once()
        self.connection.rollback.assert_not_called()
        self.assertIn('ingredient_added=1', self.output.getvalue())

    def test_second_write_failure_rolls_back_both_tables(self):
        self.execute.side_effect = [None, psycopg2.DataError('synthetic failure')]
        with self.assertRaises(psycopg2.DataError):
            self.run_update()
        self.connection.rollback.assert_called_once()
        self.connection.commit.assert_not_called()
        self.assertNotIn('committed:', self.output.getvalue())

    def test_malformed_or_missing_second_export_prevents_all_writes(self):
        self.ingredients.write_text('Recipe,Item\nRecipe,Item,extra\n')
        with self.assertRaises(ValueError):
            self.run_update()
        self.ingredients = self.ingredients.with_name('missing.csv')
        with self.assertRaises(FileNotFoundError):
            self.run_update()
        self.config.assert_not_called()
        self.connect.assert_not_called()

    def test_dry_run_reads_v2_without_database_writes(self):
        self.run_update(dry_run=True)
        self.connect.assert_called_once_with(**self.parameters)
        self.assertIn('READ ONLY', self.connection.cursor.return_value.execute.call_args.args[0])
        self.execute.assert_not_called()

    def test_header_only_exports_do_not_write_or_delete(self):
        self.export(self.recipes, RECIPE_COLUMNS, [])
        self.export(self.ingredients, INGREDIENT_COLUMNS, [])
        with self.assertRaisesRegex(ValueError, 'nonempty'):
            self.run_update()
        self.execute.assert_not_called()
        self.connection.cursor.return_value.execute.assert_not_called()

    def test_cli_database_errors_are_sanitized_and_return_failure(self):
        self.execute.side_effect = psycopg2.DataError('private source value')
        with redirect_stderr(io.StringIO()) as errors, self.assertRaises(SystemExit) as exit:
            update_recipe_csvs.main(['--recipe-items-csv', str(self.recipes),
                                     '--ingredients-csv', str(self.ingredients), '--report', str(self.report)])
        self.assertEqual(exit.exception.code, 1)
        self.assertNotIn('private source value', errors.getvalue())

    def test_cli_shows_safe_configuration_error(self):
        self.config.side_effect = ConfigurationError('Missing required database settings: HOST_SERVER')
        with redirect_stderr(io.StringIO()) as errors, self.assertRaises(SystemExit) as exit:
            update_recipe_csvs.main(['--recipe-items-csv', str(self.recipes),
                                     '--ingredients-csv', str(self.ingredients)])
        self.assertEqual(exit.exception.code, 1)
        self.assertIn('Missing required database settings: HOST_SERVER', errors.getvalue())
        self.connect.assert_not_called()


class V2RunnerTests(unittest.TestCase):
    def test_reviewed_reduction_override_is_forwarded_only_to_recipe_step(self):
        with patch.object(run_v2_updates.subprocess, 'run', return_value=Mock(returncode=0)) as run:
            self.assertEqual(run_v2_updates.main(['--allow-recipe-reduction', '--dry-run']), 0)
        self.assertIn('--allow-large-reduction', run.call_args_list[1].args[0])
        self.assertFalse(any('--allow-large-reduction' in call.args[0]
                             for i, call in enumerate(run.call_args_list) if i != 1))

    def test_runner_uses_project_interpreter_and_forwards_dry_run(self):
        with patch.object(run_v2_updates.subprocess, 'run', return_value=Mock(returncode=0)) as run:
            self.assertEqual(run_v2_updates.main(['--dry-run']), 0)
        self.assertEqual([call.args[0] for call in run.call_args_list], [
            [sys.executable, '-m', module, '--dry-run'] for module in run_v2_updates.MODULES
        ])
        self.assertTrue(all(call.kwargs['cwd'] == run_v2_updates.PROJECT_ROOT
                            for call in run.call_args_list))

    def test_runner_stops_before_next_module_on_failure(self):
        with patch.object(run_v2_updates, 'MODULES', ('first', 'second')), \
                patch.object(run_v2_updates.subprocess, 'run', return_value=Mock(returncode=1)) as run:
            self.assertEqual(run_v2_updates.main([]), 1)
        self.assertEqual(run.call_count, 1)


if __name__ == '__main__':
    unittest.main()
