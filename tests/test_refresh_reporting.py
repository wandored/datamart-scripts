"""Offline verification of V2 reporting refresh and orchestration failures."""

import io
import subprocess
import sys
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest.mock import Mock, patch

import psycopg2
from psycopg2 import sql

from db_utils.v2_config import ConfigurationError
from src import refresh_reporting, run_v2_updates


def render_sql(node):
    if isinstance(node, sql.Composed):
        return ''.join(render_sql(part) for part in node.seq)
    if isinstance(node, sql.Identifier):
        return '.'.join('"' + part.replace('"', '""') + '"' for part in node.strings)
    return node.string


class ReportingRefreshTests(unittest.TestCase):
    def setUp(self):
        self.parameters = {'database': 'test-v2'}
        self.config = self.enterContext(patch.object(
            refresh_reporting, 'load_database_parameters', return_value=self.parameters))
        self.enterContext(patch.object(refresh_reporting, 'record_refresh'))
        self.enterContext(patch.object(refresh_reporting, 'prepare_refresh', return_value=False))
        self.connection = Mock(autocommit=False)
        self.cursor = self.connection.cursor.return_value
        self.cursor.fetchone.return_value = {'row_count': 1234}
        self.connect = self.enterContext(patch(
            'db_utils.dbconnect.psycopg2.connect', return_value=self.connection))

    def test_standard_refresh_analyze_and_count_commit_with_v2_parameters(self):
        with self.assertLogs(refresh_reporting.logger, level='INFO') as logs, \
                patch.object(refresh_reporting, 'perf_counter', side_effect=[10, 12.5, 13, 14]):
            self.assertEqual(refresh_reporting.main([]), 0)
        self.connect.assert_called_once_with(**self.parameters)
        self.assertEqual([render_sql(call.args[0]) for call in self.cursor.execute.call_args_list], [
            'REFRESH MATERIALIZED VIEW "r365"."mv_recipe_components";',
            'ANALYZE "r365"."mv_recipe_components";',
            'SELECT COUNT(*) AS row_count FROM "r365"."mv_recipe_components";',
            'REFRESH MATERIALIZED VIEW "r365"."mv_recipe_item_quantities";',
            'ANALYZE "r365"."mv_recipe_item_quantities";',
            'SELECT COUNT(*) AS row_count FROM "r365"."mv_recipe_item_quantities";',
        ])
        self.connection.commit.assert_called_once()
        self.connection.rollback.assert_not_called()
        self.assertIn('Refresh starting: r365.mv_recipe_components', logs.output[0])
        self.assertIn('Refresh starting: r365.mv_recipe_item_quantities', logs.output[1])
        self.assertIn('Refresh complete: r365.mv_recipe_components; elapsed=2.50s; rows=1,234',
                      logs.output[2])
        self.assertIn('Refresh complete: r365.mv_recipe_item_quantities; elapsed=1.00s; rows=1,234',
                      logs.output[3])

    def test_dry_run_lists_operations_without_configuration_or_connection(self):
        with self.assertLogs(refresh_reporting.logger, level='INFO') as logs:
            self.assertEqual(refresh_reporting.main(['--dry-run']), 0)
        self.assertIn('REFRESH MATERIALIZED VIEW r365.mv_recipe_components;', logs.output[0])
        self.assertIn('ANALYZE r365.mv_recipe_components;', logs.output[1])
        self.assertIn('REFRESH MATERIALIZED VIEW r365.mv_recipe_item_quantities;', logs.output[3])
        self.assertIn('ANALYZE r365.mv_recipe_item_quantities;', logs.output[4])
        self.assertEqual(len(logs.output), 6)
        self.config.assert_not_called()
        self.connect.assert_not_called()

    def test_multiple_views_follow_explicit_dependency_order(self):
        with patch.object(refresh_reporting, 'MATERIALIZED_VIEWS',
                          (('reporting', 'first'), ('reporting', 'second'))):
            refresh_reporting.refresh_reporting()
        statements = [render_sql(call.args[0]) for call in self.cursor.execute.call_args_list]
        self.assertEqual(statements[0], 'REFRESH MATERIALIZED VIEW "reporting"."first";')
        self.assertEqual(statements[3], 'REFRESH MATERIALIZED VIEW "reporting"."second";')
        self.assertEqual(len(statements), 6)
        self.connection.commit.assert_called_once()

    def test_refresh_analyze_or_count_failure_propagates_and_rolls_back(self):
        for step in range(6):
            with self.subTest(step=step):
                self.connection.reset_mock()
                error = psycopg2.ProgrammingError('private source value')
                self.cursor.execute.side_effect = [None] * step + [error]
                with self.assertRaises(psycopg2.ProgrammingError) as caught:
                    refresh_reporting.refresh_reporting()
                self.assertIs(caught.exception, error)
                self.connection.rollback.assert_called_once()
                self.connection.commit.assert_not_called()

    def test_second_view_failure_prevents_audit_in_runner(self):
        self.cursor.execute.side_effect = [None] * 3 + [psycopg2.ProgrammingError('synthetic')]

        def run_module(command, **kwargs):
            status = refresh_reporting.main([]) if command[2] == 'src.refresh_reporting' else 0
            return Mock(returncode=status)

        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()), \
                self.assertLogs(refresh_reporting.logger, level='INFO') as logs, \
                patch.object(run_v2_updates.subprocess, 'run', side_effect=run_module) as run:
            self.assertEqual(run_v2_updates.main([]), 1)
        self.assertEqual(run.call_args.args[0][2], 'src.refresh_reporting')
        self.assertNotIn('src.audit_recipes', [call.args[0][2] for call in run.call_args_list])
        self.connection.rollback.assert_called_once()
        self.connection.commit.assert_not_called()
        self.assertFalse(any('Refresh complete' in line for line in logs.output))

    def test_cli_reports_database_failure_with_nonzero_status_without_private_details(self):
        self.cursor.execute.side_effect = psycopg2.ProgrammingError('private source value')
        with self.assertLogs(refresh_reporting.logger, level='INFO') as logs:
            self.assertEqual(refresh_reporting.main([]), 1)
        self.assertIn('ProgrammingError', logs.output[-1])
        self.assertNotIn('private source value', '\n'.join(logs.output))
        self.assertFalse(any('Refresh complete' in line for line in logs.output))

    def test_connection_and_configuration_failures_are_nonzero(self):
        self.config.side_effect = ConfigurationError('Missing required database settings: HOST_SERVER')
        with self.assertLogs(refresh_reporting.logger, level='ERROR') as logs:
            self.assertEqual(refresh_reporting.main([]), 1)
        self.assertIn('HOST_SERVER', logs.output[0])
        self.connect.assert_not_called()
        self.config.side_effect = None
        self.connect.side_effect = psycopg2.OperationalError('private credentials')
        with self.assertLogs(refresh_reporting.logger, level='ERROR') as logs:
            self.assertEqual(refresh_reporting.main([]), 1)
        self.assertNotIn('private credentials', '\n'.join(logs.output))

    def test_commit_failure_does_not_log_completion(self):
        self.connection.commit.side_effect = psycopg2.OperationalError('synthetic')
        with self.assertLogs(refresh_reporting.logger, level='INFO') as logs:
            self.assertEqual(refresh_reporting.main([]), 1)
        self.assertFalse(any('Refresh complete' in line for line in logs.output))

    def test_real_cli_help_and_dry_run_do_not_load_legacy_configuration(self):
        for argument in ('--help', '--dry-run'):
            result = subprocess.run([
                sys.executable, '-c',
                'import sys; from src import refresh_reporting; '
                f'status = refresh_reporting.main([{argument!r}]); '
                'assert "db_utils.config" not in sys.modules; raise SystemExit(status)',
            ], capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)


class ReportingRunnerTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(redirect_stdout(io.StringIO()))
        self.enterContext(redirect_stderr(io.StringIO()))

    def test_refresh_then_audit_run_once_after_imports_with_and_without_budget(self):
        for args in ([], ['--budget-year', '2026'], ['--budget-year', '2026', '--dry-run']):
            with self.subTest(args=args), patch.object(
                    run_v2_updates.subprocess, 'run', return_value=Mock(returncode=0)) as run:
                self.assertEqual(run_v2_updates.main(args), 0)
                modules = [call.args[0][2] for call in run.call_args_list]
                self.assertEqual(modules[-2:], ['src.refresh_reporting', 'src.audit_recipes'])
                self.assertEqual(modules.count('src.refresh_reporting'), 1)
                self.assertEqual(modules.count('src.audit_recipes'), 1)
                if '--budget-year' in args:
                    self.assertEqual(modules[-3], 'src.budget-update')
                    self.assertEqual(run.call_args_list[-3].args[0][3:7],
                                     ['--target', 'v2', '--year', '2026'])
                self.assertTrue(all(('--dry-run' in call.args[0]) == ('--dry-run' in args)
                                    for call in run.call_args_list))

    def test_each_preceding_failure_prevents_refresh_including_budget(self):
        for args, prior_steps in (([], 4), (['--budget-year', '2026'], 5)):
            for failed_step in range(prior_steps):
                with self.subTest(args=args, failed_step=failed_step), patch.object(
                        run_v2_updates.subprocess, 'run', side_effect=
                        [Mock(returncode=0)] * failed_step + [Mock(returncode=1)]) as run:
                    self.assertEqual(run_v2_updates.main(args), 1)
                    self.assertEqual(run.call_count, failed_step + 1)
                    self.assertNotIn('src.refresh_reporting',
                                     [call.args[0][2] for call in run.call_args_list])

    def test_failed_refresh_makes_runner_fail(self):
        with patch.object(run_v2_updates.subprocess, 'run', side_effect=
                          [Mock(returncode=0)] * 4 + [Mock(returncode=1)]) as run:
            self.assertEqual(run_v2_updates.main([]), 1)
        self.assertEqual(run.call_args.args[0][2], 'src.refresh_reporting')
        self.assertNotIn('src.audit_recipes', [call.args[0][2] for call in run.call_args_list])

    def test_audit_execution_failure_makes_runner_fail(self):
        with patch.object(run_v2_updates.subprocess, 'run', side_effect=
                          [Mock(returncode=0)] * 5 + [Mock(returncode=1)]) as run:
            self.assertEqual(run_v2_updates.main([]), 1)
        self.assertEqual(run.call_args.args[0][2], 'src.audit_recipes')


if __name__ == '__main__':
    unittest.main()
