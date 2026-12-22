"""Opt-in constraint tests; only a newly created database on a disposable /tmp socket."""
from contextlib import closing, redirect_stderr, redirect_stdout
from datetime import datetime, timezone
import io
import os
from pathlib import Path
import unittest
from unittest.mock import patch
from uuid import uuid4

import psycopg2
from psycopg2 import sql

from src import maintenance_monitoring as monitoring, run_v2_updates as runner
from src.maintenance_registry import REGISTRY
from src.maintenance_results import ModuleResult


@unittest.skipUnless(os.environ.get('MONITORING_TEST_PG_SOCKET'), 'Requires disposable monitoring PostgreSQL')
class MonitoringPostgresTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        socket = Path(os.environ['MONITORING_TEST_PG_SOCKET']).resolve()
        if not socket.is_relative_to('/tmp') or not socket.name.startswith('maintenance-monitoring-'):
            raise ValueError('Only a dedicated /tmp/maintenance-monitoring-* socket is permitted')
        cls.parameters = dict(host=str(socket), port=55459, user='monitoring_test', dbname='postgres')
        name = 'maintenance_monitoring_test_' + uuid4().hex
        with closing(psycopg2.connect(**cls.parameters)) as admin:
            admin.autocommit = True
            with admin.cursor() as cursor:
                cursor.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(name)))
        cls.parameters['dbname'] = name
        with closing(psycopg2.connect(**cls.parameters)) as connection, connection:
            with connection.cursor() as cursor:
                cursor.execute(Path('tests/fixtures/maintenance_monitoring.sql').read_text())

    def setUp(self):
        self.enterContext(patch.dict(os.environ, {'DATAMART_MAINTENANCE_MONITORING': '1'}))
        self.enterContext(patch.object(monitoring, 'load_database_parameters', return_value=self.parameters))
        self.errors = self.enterContext(redirect_stderr(io.StringIO()))
        self.enterContext(redirect_stdout(io.StringIO()))
        self.connection = self.enterContext(closing(psycopg2.connect(**self.parameters)))
        self.connection.autocommit = True

    def query(self, query, parameters=()):
        with self.connection.cursor() as cursor:
            cursor.execute(query, parameters)
            return cursor.fetchall()

    def latest(self):
        return self.query('''SELECT run_id, status, started_at, finished_at FROM monitoring.etl_runs
                             ORDER BY requested_at DESC LIMIT 1''')[0]

    def test_skipped_after_running_satisfies_exact_constraints(self):
        def execute(spec, options):
            row = self.latest()
            self.assertEqual(row[1], 'running')
            self.assertEqual(self.query('SELECT status FROM monitoring.etl_job_runs WHERE run_id=%s', (row[0],)), [('running',)])
            return ModuleResult(spec.identifier, 'SKIPPED', outcome_code='OPTIONAL_INPUT_MISSING')
        with patch.object(runner, 'execute_module', side_effect=execute):
            self.assertEqual(runner.main(['--only', 'update-inventory-templates']), 0)
        row = self.latest()
        self.assertEqual(row[1], 'success')
        job = self.query('SELECT status, started_at, finished_at, error_code FROM monitoring.etl_job_runs WHERE run_id=%s', (row[0],))[0]
        self.assertEqual((job[0], job[1], job[3]), ('skipped', None, 'OPTIONAL_INPUT_MISSING'))
        self.assertIsNotNone(job[2])
        self.assertFalse(self.errors.getvalue())

    def test_rejected_lock_constraints(self):
        with patch.object(runner.fcntl, 'flock', side_effect=BlockingIOError):
            self.assertEqual(runner.main(['--menu-item']), 1)
        row = self.latest()
        self.assertEqual(row[1:3], ('failed', None))
        self.assertEqual(self.query('SELECT status, started_at, error_code FROM monitoring.etl_job_runs WHERE run_id=%s', (row[0],)),
                         [('skipped', None, 'LOCK_UNAVAILABLE')] * 3)
        self.assertFalse(self.errors.getvalue())

    def test_interrupt_constraints_preserve_completed_job(self):
        with patch.object(runner, 'execute_module', side_effect=[ModuleResult('update-menu-csvs'), KeyboardInterrupt()]):
            self.assertEqual(runner.main(['--menu-item']), 130)
        row = self.latest()
        self.assertEqual(row[1], 'interrupted')
        self.assertEqual(self.query('SELECT status FROM monitoring.etl_job_runs WHERE run_id=%s ORDER BY position', (row[0],)),
                         [('success',), ('interrupted',), ('skipped',)])
        self.assertFalse(self.errors.getvalue())

    def test_module_transaction_rollback_cannot_rollback_monitoring(self):
        def execute(spec, options):
            row = self.latest()
            with closing(psycopg2.connect(**self.parameters)) as module:
                with module.cursor() as cursor:
                    cursor.execute('SELECT 1')
                module.rollback()
            self.assertEqual(self.query('SELECT status FROM monitoring.etl_job_runs WHERE run_id=%s', (row[0],)), [('running',)])
            # No monitoring transaction is held across module execution.
            states = self.query("SELECT state FROM pg_stat_activity WHERE datname=%s AND pid<>pg_backend_pid()", (self.parameters['dbname'],))
            self.assertNotIn(('idle in transaction',), states)
            return ModuleResult(spec.identifier, 'FAILED')
        with patch.object(runner, 'execute_module', side_effect=execute):
            self.assertEqual(runner.main(['--only', 'menu-mapping']), 1)
        self.assertEqual(self.latest()[1], 'failed')
        self.assertFalse(self.errors.getvalue())

    def test_fixture_rejects_skipped_with_start_and_zero_jobs(self):
        monitor = monitoring.MaintenanceMonitor([REGISTRY[0]], datetime.now(timezone.utc), enabled=True)
        with monitor.track():
            monitor.start_run()
            monitor.start_job(1)
            with self.assertRaises(psycopg2.errors.CheckViolation):
                self.query("UPDATE monitoring.etl_job_runs SET status='skipped',finished_at=now() WHERE run_id=%s RETURNING 1", (monitor.run_id,))
            with self.assertRaises(psycopg2.errors.CheckViolation):
                self.query('UPDATE monitoring.etl_runs SET expected_jobs=0 WHERE run_id=%s RETURNING 1', (monitor.run_id,))
            monitor.finish_job(1, ModuleResult('weekly-recipe-costs', 'SKIPPED'))
            monitor.finish_run(0)
        self.assertFalse(self.errors.getvalue())

    def test_monitoring_commit_failure_cannot_rollback_module_work(self):
        with closing(psycopg2.connect(**self.parameters)) as module:
            with module.cursor() as cursor:
                cursor.execute('CREATE TEMP TABLE module_work (value integer)')
                cursor.execute('INSERT INTO module_work VALUES (1)')
            module.commit()
            monitor = monitoring.MaintenanceMonitor([REGISTRY[0]], datetime.now(timezone.utc), enabled=True)
            with monitor.track():
                monitor.start_run()
                with patch.object(monitor.db, 'commit', side_effect=RuntimeError('private commit')):
                    monitor.start_job(1)
                self.assertFalse(monitor.enabled)
                with module.cursor() as cursor:
                    cursor.execute('SELECT value FROM module_work')
                    self.assertEqual(cursor.fetchall(), [(1,)])
            self.assertEqual(self.latest()[1], 'running')
        self.assertEqual(self.errors.getvalue().count('WARNING:'), 1)
        self.assertNotIn('private', self.errors.getvalue())

    def test_operator_queries_are_valid_read_only_sql(self):
        with self.connection.cursor() as cursor:
            cursor.execute(Path('docs/sql/manual-maintenance-monitoring.sql').read_text())
