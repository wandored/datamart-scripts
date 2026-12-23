"""Offline verification of V2 menu imports and mapping transactions."""

import csv
import importlib
import io
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch
from uuid import UUID

import psycopg2
from psycopg2 import sql

from db_utils.r365_csv_importers import MENU_ITEM_COLUMNS, POS_ITEM_COLUMNS
from src import run_v2_updates, update_menu_csvs

mapping = importlib.import_module('src.menu-mapping')


def render_sql(node, context=None):
    if isinstance(node, sql.Composed):
        return ''.join(render_sql(part) for part in node.seq)
    if isinstance(node, sql.Identifier):
        return '.'.join('"' + part.replace('"', '""') + '"' for part in node.strings)
    return node.string


class V2MenuUpdateTests(unittest.TestCase):
    def setUp(self):
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.menus = self.directory / 'MenuItems.csv'
        self.positions = self.directory / 'PosItems.csv'
        self.export(self.menus, MENU_ITEM_COLUMNS, [{'Id': str(UUID(int=1)), 'Name': 'Casual - Burger'}])
        self.export(self.positions, POS_ITEM_COLUMNS, [
            {'Id': str(UUID(int=2)), 'PosItemId': '1000', 'Menu Item': 'Casual - Burger'},
        ])
        self.enterContext(redirect_stdout(io.StringIO()))
        self.parameters = {'database': 'test-v2'}
        self.config = self.enterContext(patch.object(
            update_menu_csvs, 'load_database_parameters', return_value=self.parameters))
        self.connection = Mock(autocommit=False)
        self.connection.cursor.return_value.fetchall.return_value = []
        self.connect = self.enterContext(patch(
            'db_utils.dbconnect.psycopg2.connect', return_value=self.connection))
        self.enterContext(patch('src.menu_item_matching.observe_names', return_value=[]))
        self.execute = self.enterContext(patch('db_utils.dbconnect.execute_values'))
        self.enterContext(patch.object(sql.Composed, 'as_string', render_sql))

    def export(self, path, columns, rows):
        with path.open('w', newline='') as stream:
            writer = csv.DictWriter(stream, fieldnames=columns)
            writer.writeheader()
            writer.writerows(rows)

    def update(self, **kwargs):
        update_menu_csvs.update_menu_csvs(self.menus, self.positions, **kwargs)

    def test_both_upserts_use_explicit_v2_parameters_and_commit_together(self):
        self.update()
        self.connect.assert_called_once_with(**self.parameters)
        menu, pos = self.execute.call_args_list
        for call, table in [(menu, 'menu_items'), (pos, 'pos_items')]:
            self.assertIn(f'INSERT INTO "r365"."{table}"', call.args[1])
            self.assertIn('ON CONFLICT ("id")', call.args[1])
            self.assertIn('DO UPDATE SET', call.args[1])
        self.assertEqual(menu.args[2][0][0], UUID(int=1))
        self.assertIn('"is_active" = EXCLUDED."is_active"', menu.args[1])
        self.assertIs(menu.args[2][0][-1], True)
        self.assertEqual(pos.args[2][0][1], 1000)
        reconcile = self.connection.cursor.return_value.execute.call_args
        self.assertIn('SET is_active = FALSE', reconcile.args[0])
        self.assertEqual(reconcile.args[1], ([UUID(int=1)],))
        self.connection.commit.assert_called_once()
        self.connection.rollback.assert_not_called()

    def test_pos_failure_rolls_back_menu_import(self):
        self.execute.side_effect = [None, psycopg2.DataError('synthetic')]
        with self.assertRaises(psycopg2.DataError):
            self.update()
        self.connection.rollback.assert_called_once()
        self.connection.commit.assert_not_called()

    def test_invalid_second_export_prevents_any_connection(self):
        self.export(self.positions, POS_ITEM_COLUMNS, [{'Id': 'invalid', 'PosItemId': '1000'}])
        with self.assertRaises(ValueError):
            self.update()
        self.config.assert_not_called()
        self.connect.assert_not_called()

    def test_dry_run_and_empty_exports_do_not_write(self):
        self.update(dry_run=True)
        self.config.assert_not_called()
        self.connect.assert_not_called()
        self.export(self.menus, MENU_ITEM_COLUMNS, [])
        self.export(self.positions, POS_ITEM_COLUMNS, [])
        with self.assertRaisesRegex(ValueError, 'nonempty'):
            self.update()
        self.connect.assert_not_called()
        self.execute.assert_not_called()
        statements = self.connection.cursor.return_value.execute.call_args_list
        self.assertFalse(any('SET is_active' in call.args[0] for call in statements))

    def test_reconciliation_failure_rolls_back_both_imports(self):
        self.connection.cursor.return_value.execute.side_effect = [None] * 3 + [psycopg2.DataError('synthetic')]
        with self.assertRaises(psycopg2.DataError):
            self.update()
        self.assertEqual(self.execute.call_count, 2)
        self.connection.rollback.assert_called_once()
        self.connection.commit.assert_not_called()


class V2MappingTests(unittest.TestCase):
    def setUp(self):
        self.report = Path(self.enterContext(tempfile.TemporaryDirectory())) / 'report.csv'
        self.items_report = self.report.with_name('items.csv')
        self.enterContext(redirect_stdout(io.StringIO()))
        self.parameters = {'database': 'test-v2'}
        self.enterContext(patch.object(mapping, 'load_database_parameters', return_value=self.parameters))
        self.connection = Mock(autocommit=False)
        self.connect = self.enterContext(patch(
            'db_utils.dbconnect.psycopg2.connect', return_value=self.connection))
        toast = dict(restaurant_id=1, toast_restaurant_id=UUID(int=3),
                     toast_menu_item_id=UUID(int=4), toast_name='Burger',
                     concept='Casual', r365_guid=UUID(int=5))
        self.sources = ([toast], [dict(id=UUID(int=1), name='Casual - Burger')],
                        [dict(pos_item_id=1000, menu_item='Casual - Burger')], [], True)
        self.enterContext(patch.object(mapping.matching, 'source_warnings', return_value=[]))
        for helper in ('historical_name_evidence','read_name_changes','observe_names'):
            self.enterContext(patch.object(mapping.matching,helper,return_value=[]))
        self.read = self.enterContext(patch.object(mapping.matching, 'read_sources', return_value=self.sources))
        self.write = self.enterContext(patch.object(mapping.matching, 'write_mappings', return_value=1))

    def test_default_inserts_v2_matches_and_commits(self):
        output = io.StringIO()
        with redirect_stdout(output):
            mapping.main(['--report', str(self.report), '--items-report', str(self.items_report)])
        self.connect.assert_called_once_with(**self.parameters)
        self.assertEqual(self.write.call_args.args[1], [(1, UUID(int=4), UUID(int=1), 1000)])
        self.connection.commit.assert_called_once()
        self.assertIn('matched', self.report.read_text())
        self.assertIn('recipe_id|category_1|category_2|category_3', self.items_report.read_text())
        self.assertIn('Burger | Casual - Burger | MISSING', output.getvalue())

    def test_categorized_abacus_diagnostics_stay_in_csv_not_console(self):
        toasts, menus, _, _, _ = self.sources
        toasts[0].update(toast_name='Abacus XXIV Cabernet', concept='Steakhouse')
        menus[0].update(name='Steakhouse - Abacus XXIV Cabernet',
                        category_2='Wine', recipe_id=UUID(int=9))
        self.read.return_value = (toasts, menus, [], [], True)
        output = io.StringIO()
        with redirect_stdout(output):
            mapping.main(['--dry-run', '--report', str(self.report),
                          '--items-report', str(self.items_report)])
        self.assertNotIn('Abacus XXIV Cabernet', output.getvalue())
        self.assertNotIn('MENU ITEMS REQUIRING', output.getvalue())
        actions = self.items_report.with_name(self.items_report.stem + '_actions.csv')
        self.assertIn('Steakhouse - Abacus XXIV Cabernet', actions.read_text())

    def test_open_food_name_evidence_is_csv_only(self):
        toasts, menus, _, _, _ = self.sources
        toasts[0]['toast_name'] = 'Open Food'
        menus[0].update(name='Casual - Open Food', category_2='Food')
        self.read.return_value = (toasts, menus, [], [], True)
        change = dict(source_system='Toast', source_id=str(UUID(int=4)),
                      restaurant_key=str(UUID(int=3)), previous_name='Custom dinner',
                      current_name='Open Food', evidence='Historical sales label')
        output = io.StringIO()
        with patch.object(mapping.matching, 'historical_name_evidence', return_value=[change]):
            with redirect_stdout(output):
                mapping.main(['--dry-run', '--report', str(self.report),
                              '--items-report', str(self.items_report)])
        self.assertNotIn('MENU ITEM NAME CHANGES', output.getvalue())
        self.assertNotIn('Custom dinner', output.getvalue())
        actions = self.items_report.with_name(self.items_report.stem + '_actions.csv')
        self.assertIn('Custom dinner', actions.read_text())
        self.assertIn('Open Food', actions.read_text())

    def test_preview_reads_only_and_missing_table_blocks_writes(self):
        self.read.return_value = (*self.sources[:4], False)
        mapping.update_mapping(self.report, dry_run=True, items_report_path=self.items_report)
        self.assertIn('READ ONLY', self.connection.cursor.return_value.execute.call_args_list[0].args[0])
        self.write.assert_not_called()
        with self.assertRaisesRegex(ValueError, 'Apply'):
            mapping.update_mapping(self.report, items_report_path=self.items_report)
        self.write.assert_not_called()
        self.connection.rollback.assert_called_once()

    def test_mapping_failure_rolls_back(self):
        self.write.side_effect = psycopg2.DataError('synthetic')
        with self.assertRaises(psycopg2.DataError):
            mapping.update_mapping(self.report, items_report_path=self.items_report)
        self.connection.rollback.assert_called_once()
        self.connection.commit.assert_not_called()

    def test_setup_report_failure_prevents_mapping_inserts(self):
        self.items_report.mkdir()
        with self.assertRaises(IsADirectoryError):
            mapping.update_mapping(self.report, items_report_path=self.items_report)
        self.write.assert_not_called()
        self.connection.rollback.assert_called_once()
        self.connection.commit.assert_not_called()

    def test_imports_and_help_never_load_legacy_configuration(self):
        for module in ['src.update_menu_csvs', 'src.menu-mapping']:
            result = subprocess.run([
                sys.executable, '-c',
                f'import sys, importlib; m = importlib.import_module({module!r}); '
                'assert "db_utils.config" not in sys.modules; '
                'assert not any(name.startswith("archive.") for name in sys.modules); '
                'm.main(["--help"])',
            ], capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)

    def test_runner_orders_imports_before_mapping_and_continues_on_import_failure(self):
        from src.maintenance_results import ModuleResult, RunOptions
        specs = run_v2_updates.select_modules(run_v2_updates.REGISTRY)
        def execute(spec, options):
            return ModuleResult(spec.identifier, 'FAILED' if spec.identifier == 'update-recipe-csvs' else 'SUCCESS')
        results = run_v2_updates.run_modules(specs, RunOptions(), execute)
        self.assertEqual(results['menu-mapping'].status, 'SUCCESS')
        self.assertEqual(results['refresh-reporting'].status, 'SKIPPED')


if __name__ == '__main__':
    unittest.main()
