"""Read-only audit behavior, deduplication, counts and failure semantics."""

import csv
import io
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch
from uuid import UUID

import psycopg2

from src import audit_recipes


def sources(**values):
    return {**{name: [] for name, _ in audit_recipes.QUERIES}, **values}


def calculation(status='invalid_ingredient', **values):
    return dict(calculation_status=status, parent_recipe_id=UUID(int=1), parent_recipe_name='Prep',
                ingredient_id=UUID(int=100), ingredient_name='Ingredient', ingredient_type='purchase_item',
                ingredient_uom_id=UUID(int=200), ingredient_uom='Each', affected_components=3,
                affected_recipes=2, affected_recipe_names=['Prep', 'Menu Recipe'], **values)


def definition(**values):
    return {**dict(recipe_id=UUID(int=1), recipe_name='Prep', ingredient_id=UUID(int=100),
                   ingredient_name='Ingredient', ingredient_type='purchase_item',
                   ingredient_uom_id=UUID(int=200), ingredient_uom='Each', ingredient_quantity=1,
                   recipe_resolved=True, ingredient_resolved=True, ingredient_uom_resolved=True,
                   recipe_yield_uom_resolved=True, recipe_yield_valid=True, ingredient_yield_valid=True),
            **values}


def conversion(**values):
    return {**dict(recipe_id=UUID(int=1), recipe_name='Prep', item_id=UUID(int=100), item_name='Ingredient',
                   inventory_uom_id=UUID(int=200), inventory_uom='Each', inventory_conversion_valid=False,
                   reporting_uom_id=UUID(int=200), reporting_uom='Each', reporting_conversion_valid=False,
                   ingredient_paths=3, item_calculation_valid=False, recipe_complete=False), **values}


class RecipeAuditSummaryTests(unittest.TestCase):
    def test_conversion_queries_use_materialized_flags_without_dynamic_quantity_views(self):
        queries = dict(audit_recipes.QUERIES)
        for name in ('conversions', 'impacts'):
            with self.subTest(query=name):
                self.assertIn('FROM r365.mv_recipe_item_quantities', queries[name])
                self.assertNotIn('reporting.v_recipe_conversion_exceptions', queries[name])
                self.assertNotIn('r365.v_recipe_item_quantities', queries[name])
                self.assertIn('inventory_conversion_valid IS NOT TRUE', queries[name])
                self.assertIn('reporting_conversion_valid IS NOT TRUE', queries[name])

    def test_overlapping_views_and_shared_conversion_targets_do_not_inflate_totals(self):
        result = audit_recipes.summarize(sources(
            calculations=[calculation('conversion_failed')],
            conversions=[conversion(), conversion(recipe_id=UUID(int=2), recipe_name='Menu Recipe',
                                                   ingredient_paths=2)],
            impacts=[dict(root_recipe_id=UUID(int=1), root_recipe_name='Prep', affected_components=3),
                     dict(root_recipe_id=UUID(int=2), root_recipe_name='Menu Recipe', affected_components=2)],
        ))
        self.assertEqual(result['affected_recipes'], 2)
        self.assertEqual(result['affected_components'], 5)
        conversion_groups = [row for row in result['groups'] if row['source'] == 'conversion']
        self.assertEqual(len(conversion_groups), 1)
        self.assertEqual(conversion_groups[0]['affected_components'], 5)
        self.assertEqual(conversion_groups[0]['affected_recipes'], 2)
        self.assertEqual(conversion_groups[0]['conversion_targets'], {'inventory', 'reporting'})
        self.assertIn('upstream_calculation_invalid', conversion_groups[0]['issues'])

    def test_invalid_yields_and_missing_ids_explain_calculation_group_without_duplicate_rows(self):
        base = definition(recipe_yield_valid=False, ingredient_yield_valid=False,
                          ingredient_uom_resolved=False)
        result = audit_recipes.summarize(sources(calculations=[calculation()], definitions=[base, base]))
        self.assertEqual(len(result['groups']), 1)
        self.assertEqual(result['groups'][0]['source_lines'], 2)
        self.assertEqual(result['groups'][0]['issues'],
                         {'invalid_recipe_yield', 'invalid_ingredient_yield', 'unresolved_ingredient_uom'})
        missing = definition(recipe_id=None, recipe_name='Unknown Recipe', recipe_resolved=False,
                             ingredient_id=None, ingredient_resolved=False, recipe_yield_valid=False)
        result = audit_recipes.summarize(sources(definitions=[missing]))
        self.assertEqual(result['affected_recipes'], 0)
        self.assertEqual(result['unresolved_recipe_names'], 1)
        self.assertEqual(result['groups'][0]['issues'],
                         {'missing_recipe_id', 'missing_ingredient_id', 'unresolved_ingredient_definition'})

    def test_missing_component_and_other_calculation_statuses_are_retained(self):
        statuses = ['missing_recipe_ingredients', 'circular_recipe', 'maximum_depth_exceeded']
        result = audit_recipes.summarize(sources(calculations=[calculation(status) for status in statuses]))
        self.assertEqual({row['calculation_status'] for row in result['groups']}, set(statuses))

    def test_assigned_recipe_without_components_and_missing_assignment_id(self):
        assignments = [dict(recipe_id=uid, recipe_name=name, missing_recipe_id=missing,
                            missing_source_components=True, missing_reporting_components=True,
                            assigned_menu_items=3, assigned_menu_names=['Casual - Burger', 'Casual - Sandwich'])
                       for uid, name, missing in ((UUID(int=1), 'Prep', False), (None, 'Unknown', True))]
        result = audit_recipes.summarize(sources(assignments=assignments))
        self.assertEqual(result['affected_recipes'], 1)
        self.assertEqual(result['affected_components'], 0)
        self.assertEqual(result['unresolved_recipe_names'], 1)
        self.assertEqual(result['assigned_recipe_groups'], 2)
        self.assertEqual({row['calculation_status'] for row in result['groups']},
                         {'assigned_recipe_without_components', 'missing_recipe_id'})

    def test_recipe_ids_with_shared_names_remain_distinct(self):
        result = audit_recipes.summarize(sources(impacts=[
            dict(root_recipe_id=UUID(int=i), root_recipe_name='Same Name', affected_components=1)
            for i in (1, 2)
        ]))
        self.assertEqual(result['affected_recipes'], 2)
        self.assertEqual(result['affected_components'], 2)


class RecipeAuditCommandTests(unittest.TestCase):
    def setUp(self):
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.report = self.directory / 'audit.csv'
        self.output, self.errors = io.StringIO(), io.StringIO()
        self.enterContext(redirect_stdout(self.output))
        self.enterContext(redirect_stderr(self.errors))
        self.params = {'database': 'test-v2'}
        self.config = self.enterContext(patch.object(audit_recipes, 'load_database_parameters', return_value=self.params))
        self.connection = Mock(autocommit=False)
        self.cursor = self.connection.cursor.return_value
        self.cursor.fetchall.side_effect = [[] for _ in audit_recipes.QUERIES]
        self.connect = self.enterContext(patch('db_utils.dbconnect.psycopg2.connect', return_value=self.connection))

    def run_audit(self, *args):
        return audit_recipes.main(['--report', str(self.report), *args])

    def test_empty_audit_is_successful_and_all_queries_are_read_only(self):
        self.assertEqual(self.run_audit(), 0)
        self.assertEqual(self.output.getvalue(), 'Recipe audit passed: no recipe configuration exceptions.\n')
        self.connect.assert_called_once_with(**self.params)
        statements = [call.args[0].strip().upper() for call in self.cursor.execute.call_args_list]
        self.assertEqual(statements[0], 'SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY')
        self.assertTrue(all(statement.startswith('SELECT ') for statement in statements[1:]))
        self.assertEqual(len(statements), 6)
        self.connection.commit.assert_called_once()
        self.assertTrue(self.report.exists())

    def test_configuration_exceptions_do_not_fail_and_csv_includes_all_groups(self):
        rows = sources(calculations=[calculation('missing_recipe_ingredients'), calculation('conversion_failed')])
        self.cursor.fetchall.side_effect = [rows[name] for name, _ in audit_recipes.QUERIES]
        self.assertEqual(self.run_audit('--limit', '1'), 0)
        with self.report.open(newline='') as stream:
            report = list(csv.DictReader(stream))
        self.assertEqual(len(report), 2)
        self.assertIn('1 additional groups in the report.', self.output.getvalue())
        self.assertIn('Correct configuration in R365', self.output.getvalue())

    def test_database_errors_fail_without_leaking_driver_details(self):
        self.cursor.execute.side_effect = [None, psycopg2.ProgrammingError('private connection details')]
        self.assertEqual(self.run_audit(), 1)
        self.assertIn('ProgrammingError', self.errors.getvalue())
        self.assertNotIn('private connection details', self.errors.getvalue())
        self.assertNotIn('passed', self.output.getvalue())
        self.connection.rollback.assert_called_once()
        self.assertFalse(self.report.exists())

    def test_dry_run_does_not_connect_load_credentials_or_write_files(self):
        self.assertEqual(self.run_audit('--dry-run'), 0)
        self.config.assert_not_called()
        self.connect.assert_not_called()
        self.assertFalse(self.report.exists())
        self.assertIn('reporting.v_recipe_calculation_exceptions', self.output.getvalue())
        self.assertIn('r365.mv_recipe_item_quantities', self.output.getvalue())

    def test_failed_csv_output_is_nonzero_and_does_not_claim_success(self):
        self.report.mkdir()
        self.assertEqual(self.run_audit(), 1)
        self.assertNotIn('passed', self.output.getvalue())

    def test_import_help_and_dry_run_never_load_legacy_configuration(self):
        for argument in ('--help', '--dry-run'):
            result = subprocess.run([
                sys.executable, '-c', 'import sys; from src import audit_recipes; '
                f'result = audit_recipes.main([{argument!r}]); '
                'assert "db_utils.config" not in sys.modules; raise SystemExit(result)',
            ], capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == '__main__':
    unittest.main()
