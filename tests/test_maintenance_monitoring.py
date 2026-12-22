"""Synthetic monitoring transactions and central-runner lifecycle regression tests."""
from contextlib import redirect_stderr, redirect_stdout
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import io
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

from src import maintenance_monitoring as monitoring, run_v2_updates as runner
from src.maintenance_registry import REGISTRY, ModuleSpec
from src.maintenance_results import ModuleResult


ORIGINAL_EXECUTE = runner.execute_module


class MemoryDatabase:
    """Transactional metadata store with the deployed timestamp/status constraints."""
    def __init__(self):
        self.runs = {}
        self.jobs = {}
        self.saved = ({}, {})
        self.cur = Mock(rowcount=1)
        self.conn = Mock()
        self.commits = 0
        self.rollbacks = 0
        self.statements = []
        self.fail = None
        self.fail_commit = None
        self.zero = None
        self.dirty = False

    def __enter__(self):
        if self.fail == 'connect':
            raise ConnectionError('secret connection payload')
        return self

    def execute(self, query, parameters):
        query = ' '.join(query.split())
        self.statements.append((query, parameters))
        self.dirty = True
        if self.fail and self.fail in query:
            raise RuntimeError('secret SQL payload')
        self.cur.rowcount = 1
        if self.zero and self.zero in query:
            self.cur.rowcount = 0
            return
        if query.startswith('INSERT INTO monitoring.etl_runs'):
            run_id, owner, schedule, trigger, requested, state, count = parameters
            assert count > 0 and state == 'waiting'
            self.runs[run_id] = dict(run_id=run_id, runner=owner, schedule_name=schedule,
                                    trigger_kind=trigger, requested_at=requested,
                                    started_at=None, finished_at=None, status=state, expected_jobs=count)
        elif query.startswith('INSERT INTO monitoring.etl_job_runs'):
            run_id, position, name, state = parameters
            assert run_id in self.runs and position >= 1
            self.jobs[position] = dict(job_name=name, status=state, started_at=None,
                                       finished_at=None, error_code=None)
        elif query.startswith('UPDATE monitoring.etl_job_runs'):
            if 'finished_at' in query:
                state, code, at, target, run_id, position, old = parameters
                row = self.jobs[position]
                assert row['status'] == old
                row.update(status=state, error_code=code, finished_at=at)
                if target == 'skipped':
                    assert "THEN NULL ELSE started_at END" in query
                    row['started_at'] = None
            else:
                state, at, run_id, position, old = parameters
                row = self.jobs[position]
                assert row['status'] == old
                row.update(status=state, started_at=at)
        else:
            state, at, run_id, old = parameters
            row = self.runs[run_id]
            assert row['status'] == old
            row.update(status=state)
            row['finished_at' if 'finished_at' in query else 'started_at'] = at

    def commit(self):
        if self.fail_commit == self.commits + 1:
            raise RuntimeError('secret commit payload')
        for row in self.runs.values():
            assert row['requested_at'].utcoffset() is not None
            if row['status'] == 'waiting':
                assert row['started_at'] is None and row['finished_at'] is None
            elif row['status'] == 'running':
                assert row['started_at'] is not None and row['finished_at'] is None
            else:
                assert row['finished_at'] is not None
                if row['status'] == 'success':
                    assert row['started_at'] is not None
            timestamps = [row[k] for k in ('requested_at', 'started_at', 'finished_at') if row[k]]
            assert timestamps == sorted(timestamps)
        for row in self.jobs.values():
            state = row['status']
            if state == 'pending':
                assert row['started_at'] is None and row['finished_at'] is None
            elif state == 'running':
                assert row['started_at'] is not None and row['finished_at'] is None
            elif state == 'skipped':
                assert row['started_at'] is None and row['finished_at'] is not None
            else:
                assert row['started_at'] is not None and row['finished_at'] >= row['started_at']
            for k in ('started_at', 'finished_at'):
                assert row[k] is None or row[k].utcoffset() is not None
        self.commits += 1
        self.saved = deepcopy((self.runs, self.jobs))
        self.dirty = False

    def rollback(self):
        self.rollbacks += 1
        self.runs, self.jobs = deepcopy(self.saved)
        self.dirty = False


class MonitoringTests(unittest.TestCase):
    def setUp(self):
        self.output = self.enterContext(redirect_stdout(io.StringIO()))
        self.errors = self.enterContext(redirect_stderr(io.StringIO()))
        self.enterContext(patch.dict(os.environ, {'DATAMART_MAINTENANCE_MONITORING': '1'}))
        self.db = MemoryDatabase()
        self.factory = self.enterContext(patch.object(monitoring, 'DatabaseConnection', return_value=self.db))
        self.config = self.enterContext(patch.object(monitoring, 'load_database_parameters', return_value={'database': 'synthetic'}))
        self.executed = []
        def execute(spec, options):
            self.assertFalse(self.db.dirty, 'Monitoring transaction spans module work')
            self.executed.append((spec.identifier, options))
            return ModuleResult(spec.identifier)
        self.execute = self.enterContext(patch.object(runner, 'execute_module', side_effect=execute))

    def parent(self):
        return next(iter(self.db.runs.values()))

    def test_disabled_and_ingestion_flag_do_not_access_monitoring(self):
        for value in ('', '0', 'true'):
            with self.subTest(value=value), patch.dict(os.environ, {
                    'DATAMART_MAINTENANCE_MONITORING': value, 'ETL_MONITORING': '1'}):
                self.assertEqual(runner.main(['--menu-item']), 0)
        self.config.assert_not_called()
        self.factory.assert_not_called()
        self.assertEqual(self.db.runs, {})

    def test_default_registry_and_initialization_before_nonblocking_lock(self):
        specs = runner.select_modules(REGISTRY)
        def lock(handle, flags):
            self.assertEqual(flags, runner.fcntl.LOCK_EX | runner.fcntl.LOCK_NB)
            self.assertEqual(self.parent()['status'], 'waiting')
            self.assertIsNone(self.parent()['started_at'])
            self.assertEqual([j['job_name'] for j in self.db.jobs.values()], [s.identifier for s in specs])
            self.assertEqual({j['status'] for j in self.db.jobs.values()}, {'pending'})
            self.assertEqual(self.db.commits, 1)
            self.assertFalse(self.db.dirty)
        with patch.object(runner.fcntl, 'flock', side_effect=lock):
            self.assertEqual(runner.main([]), 0)
        self.assertEqual(self.parent()['expected_jobs'], len(specs))
        self.assertEqual(self.parent()['status'], 'success')
        self.assertEqual(self.parent()['runner'], 'datamart-scripts')
        self.assertEqual(self.parent()['schedule_name'], 'manual-maintenance')
        self.assertEqual(self.parent()['trigger_kind'], 'manual')
        parameters = self.factory.call_args.kwargs['connection_parameters']
        self.assertEqual(parameters['database'], 'synthetic')
        self.assertEqual(parameters['connect_timeout'], 5)
        self.assertIn('statement_timeout=5000', parameters['options'])
        self.assertIn('lock_timeout=1000', parameters['options'])
        self.db.conn.close.assert_called_once()

    def test_workflow_selection_and_option_forwarding(self):
        cases = [
            (['--only', 'menu-mapping'], ['menu-mapping']),
            (['--skip', 'weekly-recipe-costs'], [s.identifier for s in runner.select_modules(REGISTRY) if s.identifier != 'weekly-recipe-costs']),
            (['--menu-item'], ['update-menu-csvs', 'menu-mapping', 'refresh-reporting']),
            (['--meuu-item'], ['update-menu-csvs', 'menu-mapping', 'refresh-reporting']),
            (['--recipe-update'], ['update-recipe-csvs', 'refresh-reporting', 'current-costs', 'audit-recipes']),
            (['--freeze'], ['weekly-recipe-costs']),
            (['--freeze', '--menu-item', '--recipe-update'], ['weekly-recipe-costs', 'update-recipe-csvs', 'update-menu-csvs', 'menu-mapping', 'refresh-reporting', 'current-costs', 'audit-recipes']),
            (['--budget-year', '2026', '--allow-large-reduction', '--verbose'], [s.identifier for s in runner.select_modules(REGISTRY, budget_year='2026')]),
        ]
        for args, names in cases:
            with self.subTest(args=args):
                self.db.__init__()
                self.executed.clear()
                self.assertEqual(runner.main(args), 0)
                self.assertEqual([j['job_name'] for j in self.db.jobs.values()], names)
                self.assertEqual(self.parent()['expected_jobs'], len(names))
                if '--budget-year' in args:
                    for _, options in self.executed:
                        self.assertEqual(options.budget_year, '2026')
                        self.assertTrue(options.allow_large_reduction)
                        self.assertTrue(options.verbose)

    def test_registry_growth_is_dynamic(self):
        registry = (*REGISTRY, ModuleSpec('new-job', 'New', 'unused', 100))
        with patch.object(runner, 'REGISTRY', registry):
            self.assertEqual(runner.main([]), 0)
        self.assertEqual(self.db.jobs[len(self.db.jobs)]['job_name'], 'new-job')
        self.assertEqual(self.parent()['expected_jobs'], len(runner.select_modules(registry)))

    def test_lock_rejection(self):
        with patch.object(runner.fcntl, 'flock', side_effect=BlockingIOError):
            self.assertEqual(runner.main(['--menu-item']), 1)
        self.execute.assert_not_called()
        self.assertEqual(self.parent()['status'], 'failed')
        self.assertIsNone(self.parent()['started_at'])
        for row in self.db.jobs.values():
            self.assertEqual(row['status'], 'skipped')
            self.assertEqual(row['error_code'], 'LOCK_UNAVAILABLE')
            self.assertIsNone(row['started_at'])

    def test_result_mapping_and_skip_after_start(self):
        cases = [('SUCCESS', None, 'success', None, 0),
                 ('WARNING', None, 'success', 'MODULE_WARNING', 0),
                 ('FAILED', None, 'failed', 'MODULE_FAILED', 1),
                 ('SKIPPED', 'OPTIONAL_INPUT_MISSING', 'skipped', 'OPTIONAL_INPUT_MISSING', 0),
                 ('SKIPPED', 'NOT_ELIGIBLE', 'skipped', 'NOT_ELIGIBLE', 0),
                 ('SKIPPED', None, 'skipped', 'MODULE_SKIPPED', 0),
                 ('SUCCESS', 'NO_CHANGE', 'success', 'NO_CHANGE', 0),
                 ('SUCCESS', 'ALREADY_PUBLISHED', 'success', 'ALREADY_PUBLISHED', 0),
                 ('WARNING', 'ALREADY_PUBLISHED', 'success', 'ALREADY_PUBLISHED', 0),
                 ('SUCCESS', 'private value', 'success', None, 0)]
        for status, code, stored, marker, exit_code in cases:
            with self.subTest(status=status, code=code):
                self.db.__init__()
                def execute(spec, options):
                    self.assertEqual(self.db.jobs[1]['status'], 'running')
                    self.assertIsNotNone(self.db.jobs[1]['started_at'])
                    return ModuleResult(spec.identifier, status, duration_seconds=3.5, outcome_code=code)
                self.execute.side_effect = execute
                self.assertEqual(runner.main(['--only', 'update-inventory-templates']), exit_code)
                row = self.db.jobs[1]
                self.assertEqual((row['status'], row['error_code']), (stored, marker))
                if stored == 'skipped':
                    self.assertIsNone(row['started_at'])
                    self.assertIn('3.5s', self.output.getvalue())

    def test_dependency_skips_and_freeze_semantics(self):
        for args in (['--freeze'], ['--freeze', '--recipe-update']):
            self.db.__init__()
            self.execute.side_effect = lambda spec, options: ModuleResult(spec.identifier, 'SKIPPED', outcome_code='NOT_ELIGIBLE')
            self.assertEqual(runner.main(args), 1)
            self.assertEqual(self.parent()['status'], 'failed')
            self.assertEqual(self.db.jobs[1]['error_code'], 'NOT_ELIGIBLE')
            for row in list(self.db.jobs.values())[1:]:
                self.assertEqual(row['error_code'], 'DEPENDENCY_BLOCKED')
                self.assertIsNone(row['started_at'])
        self.db.__init__()
        self.execute.reset_mock()
        self.assertEqual(runner.main(['--only', 'audit-recipes']), 1)
        self.execute.assert_not_called()
        self.assertEqual(self.db.jobs[1]['error_code'], 'DEPENDENCY_BLOCKED')

    def test_failed_module_preserves_independent_execution(self):
        self.execute.side_effect = lambda spec, options: ModuleResult(spec.identifier, 'FAILED' if spec.identifier == 'update-recipe-csvs' else 'SUCCESS')
        self.assertEqual(runner.main([]), 1)
        by_name = {r['job_name']: r for r in self.db.jobs.values()}
        self.assertEqual(by_name['menu-mapping']['status'], 'success')
        self.assertEqual(by_name['refresh-reporting']['error_code'], 'DEPENDENCY_BLOCKED')
        self.assertEqual(self.parent()['status'], 'failed')

    def test_keyboard_interrupt_and_fatal_cleanup_preserve_completed_jobs(self):
        for error, expected in ((KeyboardInterrupt(), 'interrupted'), (RuntimeError('private fatal'), 'failed')):
            with self.subTest(error=type(error).__name__):
                self.db.__init__()
                self.execute.side_effect = [ModuleResult('first'), error]
                if expected == 'interrupted':
                    self.assertEqual(runner.main(['--menu-item']), 130)
                else:
                    with self.assertRaisesRegex(RuntimeError, 'private fatal'):
                        runner.main(['--menu-item'])
                self.assertEqual([r['status'] for r in self.db.jobs.values()], ['success', expected, 'skipped'])
                self.assertEqual(self.parent()['status'], expected)

    def test_reporting_failure_finalizes_parent_and_reraises(self):
        with patch.object(runner, 'render_results', side_effect=RuntimeError('report failed')):
            with self.assertRaisesRegex(RuntimeError, 'report failed'):
                runner.main(['--menu-item'])
        self.assertEqual(self.parent()['status'], 'failed')
        self.assertTrue(all(j['status'] == 'success' for j in self.db.jobs.values()))

    def test_prelock_fatal_error_preserves_null_start_and_propagation(self):
        with patch.object(Path, 'open', side_effect=OSError('lock open failure')):
            with self.assertRaisesRegex(OSError, 'lock open failure'):
                runner.main(['--menu-item'])
        self.assertEqual(self.parent()['status'], 'failed')
        self.assertIsNone(self.parent()['started_at'])
        self.assertTrue(all(j['status'] == 'skipped' for j in self.db.jobs.values()))
        self.execute.assert_not_called()

    def test_unexpected_system_exit_preserves_original_exit_code(self):
        self.execute.side_effect = SystemExit(7)
        with self.assertRaises(SystemExit) as error:
            runner.main(['--menu-item'])
        self.assertEqual(error.exception.code, 7)
        self.assertEqual(self.parent()['status'], 'failed')
        self.assertEqual([j['status'] for j in self.db.jobs.values()], ['failed', 'skipped', 'skipped'])

    def test_parent_completion_uses_report_exit_not_job_status(self):
        self.execute.side_effect = lambda spec, options: ModuleResult(spec.identifier, errors=['structured runner error'])
        self.assertEqual(runner.main(['--only', 'menu-mapping']), 1)
        self.assertEqual(self.db.jobs[1]['status'], 'success')
        self.assertEqual(self.parent()['status'], 'failed')

    def test_connection_initialization_update_commit_and_zero_rows_are_isolated(self):
        cases = [('connect', None, None), ('INSERT INTO monitoring.etl_job_runs', None, None),
                 ('UPDATE monitoring.etl_job_runs', None, None),
                 (None, 1, None), (None, 4, None),
                 (None, None, 'UPDATE monitoring.etl_job_runs'),
                 (None, None, 'INSERT INTO monitoring.etl_runs'),
                 ('UPDATE monitoring.etl_runs', None, None)]
        for failure, commit, zero in cases:
            with self.subTest(failure=failure, commit=commit, zero=zero):
                self.db.__init__()
                self.factory.reset_mock()
                self.executed.clear()
                self.errors.seek(0)
                self.errors.truncate()
                self.db.fail, self.db.fail_commit, self.db.zero = failure, commit, zero
                self.assertEqual(runner.main(['--menu-item']), 0)
                self.assertEqual(len(self.executed), 3)
                self.factory.assert_called_once()
                self.assertIn('EXECUTION SUMMARY', self.output.getvalue())
                self.assertEqual(self.errors.getvalue().count('WARNING:'), 1)
                self.assertIn('run_id=', self.errors.getvalue())
                self.assertIn('stage=', self.errors.getvalue())
                self.assertNotIn('secret', self.errors.getvalue())
                self.assertGreaterEqual(self.db.rollbacks, 1)
                self.assertTrue(all(r['status'] != 'success' for r in self.db.runs.values()))

    def test_config_and_final_commit_failure_do_not_change_results(self):
        self.config.side_effect = ValueError('secret settings')
        self.assertEqual(runner.main(['--only', 'menu-mapping']), 0)
        self.factory.assert_not_called()
        self.assertNotIn('secret', self.errors.getvalue())
        self.config.side_effect = None
        self.db.fail_commit = 5  # initialize, parent start, job start, job finish, parent finish
        self.assertEqual(runner.main(['--only', 'menu-mapping']), 0)
        self.assertEqual(self.parent()['status'], 'running')
        self.assertEqual(self.db.jobs[1]['status'], 'success')

    def test_excluded_modes_and_invalid_selections_do_not_access_monitoring(self):
        for args in (['--dry-run'], ['--validate-schema'], ['--list-modules'], ['--help'],
                     ['--bad-argument'], ['--only', 'unknown'], ['--only', 'budget-update'],
                     ['--menu-item', '--only', 'menu-mapping'],
                     ['--skip', ','.join(s.identifier for s in REGISTRY)]):
            with self.subTest(args=args):
                try:
                    runner.main(args)
                except SystemExit:
                    pass
        self.config.assert_not_called()
        self.factory.assert_not_called()

    def test_no_metadata_payloads_are_persisted(self):
        self.execute.side_effect = lambda spec, options: ModuleResult('private-name', warnings=['private-warning'],
                metrics={'private': 'private-path'}, outcome_code='private-code')
        self.assertEqual(runner.main(['--only', 'menu-mapping']), 0)
        self.assertNotIn('private', str(self.db.statements))

    def test_custom_sigterm_handler_is_never_replaced(self):
        with patch.object(signal, 'getsignal', return_value=lambda *_: None), patch.object(signal, 'signal') as setter:
            self.assertEqual(runner.main(['--menu-item']), 0)
        setter.assert_not_called()

    def test_sigterm_cleans_up_then_redelivers_default_signal(self):
        def execute(spec, options):
            signal.getsignal(signal.SIGTERM)(signal.SIGTERM, None)
        self.execute.side_effect = execute
        with patch.object(monitoring.os, 'kill') as kill:
            with self.assertRaises(monitoring.Terminated):
                runner.main(['--menu-item'])
        kill.assert_called_once_with(os.getpid(), signal.SIGTERM)
        self.assertEqual(signal.getsignal(signal.SIGTERM), signal.SIG_DFL)
        self.assertEqual(self.parent()['status'], 'interrupted')
        self.assertEqual([r['status'] for r in self.db.jobs.values()], ['interrupted', 'skipped', 'skipped'])

    def test_real_sigterm_exit_semantics(self):
        with tempfile.TemporaryDirectory() as directory:
            record = Path(directory) / 'state.txt'
            code = '''
import os, signal, sys
from unittest.mock import patch
from test_maintenance_monitoring import MemoryDatabase, monitoring, runner
class Database(MemoryDatabase):
    def commit(self):
        super().commit()
        with open(sys.argv[1], 'w') as stream:
            stream.write(next(iter(self.runs.values()))['status'])
db = Database()
def execute(spec, options):
    os.kill(os.getpid(), signal.SIGTERM)
with patch.object(monitoring, 'load_database_parameters', return_value={}), \\
     patch.object(monitoring, 'DatabaseConnection', return_value=db), \\
     patch.object(runner, 'execute_module', side_effect=execute):
    runner.main(['--menu-item'])
'''
            result = subprocess.run([sys.executable, '-c', code, str(record)],
                                    env={**os.environ, 'PYTHONPATH': str(Path('tests').resolve()),
                                         'DATAMART_MAINTENANCE_MONITORING': '1'},
                                    capture_output=True, text=True, timeout=15)
            self.assertEqual(result.returncode, -signal.SIGTERM, result.stderr)
            self.assertEqual(record.read_text(), 'interrupted')

    def test_clock_rollback_is_clamped(self):
        initial = datetime.now(timezone.utc)
        monitor = monitoring.MaintenanceMonitor([REGISTRY[0]], initial, enabled=True)
        with patch.object(monitoring, 'datetime') as clock:
            clock.now.return_value = initial - timedelta(days=1)
            with monitor.track():
                monitor.start_run()
                monitor.start_job(1)
                monitor.finish_job(1, ModuleResult('weekly-recipe-costs'))
                monitor.finish_run(0)
        self.assertEqual(self.parent()['finished_at'], initial)

    def test_weekly_and_optional_modules_supply_structured_codes(self):
        from src import update_inventory_templates as templates, update_weekly_recipe_costs as weekly
        from src.maintenance_results import RunOptions
        from test_weekly_recipe_costs import calendar_week, WEDNESDAY
        db = Mock()
        db.fetchall.return_value = [calendar_week()]
        with patch.object(weekly, 'DatabaseConnection') as connection, \
                patch.object(weekly, 'load_database_parameters', return_value={}), \
                patch.object(weekly, 'datetime') as clock, \
                patch.object(weekly, 'process_week', return_value={'skipped': True}):
            connection.return_value.__enter__.return_value = db
            clock.now.return_value = WEDNESDAY
            db.fetchone.return_value = {'run_id': 'synthetic'}
            self.assertEqual(weekly.run_module(RunOptions()).outcome_code, 'ALREADY_PUBLISHED')
            # Real execute_module promotes SUCCESS with warnings to WARNING.
            spec = next(s for s in REGISTRY if s.identifier == 'weekly-recipe-costs')
            result = ORIGINAL_EXECUTE(spec, RunOptions())
            self.assertEqual((result.status, monitoring.outcome(result)),
                             ('WARNING', ('success', 'ALREADY_PUBLISHED')))
            db.fetchone.return_value = None
            clock.now.return_value = WEDNESDAY + timedelta(days=1)
            self.assertEqual(weekly.run_module(RunOptions()).outcome_code, 'NOT_ELIGIBLE')
            clock.now.return_value = WEDNESDAY
            self.assertEqual(weekly.run_module(RunOptions()).outcome_code, 'NO_CHANGE')
        with patch.object(templates, 'DOWNLOADS') as directory:
            directory.__truediv__.return_value.exists.return_value = False
            result = templates.run_module(RunOptions())
        self.assertEqual((result.status, result.outcome_code), ('SKIPPED', 'OPTIONAL_INPUT_MISSING'))
