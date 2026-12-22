"""Best-effort manual execution metadata, independent of maintenance transactions."""

from contextlib import contextmanager
from datetime import datetime, timezone
from functools import wraps
import os
import signal
import sys
import threading
from uuid import UUID, uuid4

from db_utils.dbconnect import DatabaseConnection
from db_utils.v2_config import load_database_parameters


class Terminated(BaseException):
    """Unwind Python cleanup before re-delivering the default SIGTERM."""


def best_effort(stage):
    """Protect monitoring work only, never the maintenance body or BaseExceptions."""
    def decorate(method):
        @wraps(method)
        def guarded(self, *args, **kwargs):
            if not self.enabled:
                return
            try:
                return method(self, *args, **kwargs)
            except Exception:
                self.disable(stage)
        return guarded
    return decorate


def outcome(result):
    """Only allow controlled codes; never inspect free-text diagnostics."""
    code = result.outcome_code if isinstance(result.outcome_code, str) else None
    if result.status == 'SKIPPED':
        allowed = {'DEPENDENCY_BLOCKED', 'OPTIONAL_INPUT_MISSING', 'NOT_ELIGIBLE',
                   'NO_CHANGE', 'ALREADY_PUBLISHED'}
        return 'skipped', code if code in allowed else 'MODULE_SKIPPED'
    if result.status == 'FAILED':
        return 'failed', 'MODULE_FAILED'
    if code in {'NO_CHANGE', 'ALREADY_PUBLISHED'}:
        return 'success', code
    if result.status == 'WARNING':
        return 'success', 'MODULE_WARNING'
    return 'success', None


class MaintenanceMonitor:
    def __init__(self, specs, requested_at=None, *, enabled=False):
        self.enabled = enabled and bool(specs)
        self.run_id = None
        self.specs = specs
        self.requested_at = requested_at
        self.last_at = requested_at
        self.db = None
        self.ready = False
        self.parent_status = 'waiting'
        self.jobs = {}

    def now(self):
        if not self.enabled:
            return
        # Wall-clock corrections must not produce nonchronological transitions.
        at = datetime.now(timezone.utc)
        self.last_at = max(self.last_at, at) if self.last_at is not None else at
        return self.last_at

    def close(self):
        db, self.db = self.db, None
        if db is not None:
            for name in ('cur', 'conn'):
                try:
                    resource = getattr(db, name)
                    if resource is not None:
                        resource.close()
                except Exception:
                    pass

    def rollback(self):
        if self.db is not None:
            try:
                self.db.rollback()
            except Exception:
                pass

    def disable(self, stage):
        if not self.enabled:
            return
        self.enabled = False
        self.rollback()
        self.close()
        try:
            print(f'WARNING: Maintenance monitoring disabled; run_id={self.run_id or "unavailable"}; '
                  f'stage={stage}. Execution history may be incomplete.', file=sys.stderr)
        except Exception:
            pass

    def write(self, stage, action):
        if not self.enabled:
            return False
        try:
            action()
            self.db.commit()
            return True
        except Exception:
            self.disable(stage)
            return False
        except BaseException:
            self.rollback()
            raise

    def execute(self, query, parameters):
        self.db.execute(query, parameters)
        if self.db.cur.rowcount != 1:
            raise RuntimeError('Unexpected monitoring row count')

    @best_effort('initialize')
    def initialize(self):
        run_id = uuid4()
        if not isinstance(run_id, UUID):
            raise ValueError('Monitoring requires a valid UUID')
        self.run_id = run_id
        self.specs = tuple(self.specs)
        self.jobs = {i: 'pending' for i, _ in enumerate(self.specs, 1)}
        if self.requested_at is None:
            self.requested_at = self.now()
        def insert():
            parameters = {**load_database_parameters(), 'connect_timeout': 5,
                          'options': '-c statement_timeout=5000 -c lock_timeout=1000 '
                                     '-c idle_in_transaction_session_timeout=5000'}
            self.db = DatabaseConnection(connection_parameters=parameters)
            self.db.__enter__()
            self.execute('''INSERT INTO monitoring.etl_runs
                (run_id, runner, schedule_name, trigger_kind, requested_at, status, expected_jobs,
                 started_at, finished_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, NULL, NULL)''',
                         (self.run_id, 'datamart-scripts', 'manual-maintenance', 'manual',
                          self.requested_at, 'waiting', len(self.specs)))
            for position, spec in enumerate(self.specs, 1):
                self.execute('''INSERT INTO monitoring.etl_job_runs
                    (run_id, position, job_name, status, started_at, finished_at, error_code)
                    VALUES (%s, %s, %s, %s, NULL, NULL, NULL)''',
                             (self.run_id, position, spec.identifier, 'pending'))
        self.ready = self.write('initialize', insert)

    @best_effort('run-start')
    def start_run(self):
        at = self.now()
        if self.write('run-start', lambda: self.execute('''UPDATE monitoring.etl_runs
                SET status=%s, started_at=%s WHERE run_id=%s AND status=%s''',
                ('running', at, self.run_id, 'waiting'))):
            self.parent_status = 'running'

    @best_effort('job-start')
    def start_job(self, position):
        at = self.now()
        if self.write('job-start', lambda: self.execute('''UPDATE monitoring.etl_job_runs
                SET status=%s, started_at=%s
                WHERE run_id=%s AND position=%s AND status=%s''',
                ('running', at, self.run_id, position, 'pending'))):
            self.jobs[position] = 'running'

    def update_job(self, position, status, code, at):
        self.execute('''UPDATE monitoring.etl_job_runs
            SET status=%s, error_code=%s, finished_at=%s,
                started_at=CASE WHEN %s = 'skipped' THEN NULL ELSE started_at END
            WHERE run_id=%s AND position=%s AND status=%s''',
                     (status, code, at, status, self.run_id, position, self.jobs[position]))

    @best_effort('job-finish')
    def finish_job(self, position, result):
        status, code = outcome(result)
        at = self.now()
        if self.write('job-finish', lambda: self.update_job(position, status, code, at)):
            self.jobs[position] = status

    def update_parent(self, status, at):
        self.execute('''UPDATE monitoring.etl_runs SET status=%s, finished_at=%s
            WHERE run_id=%s AND status=%s''', (status, at, self.run_id, self.parent_status))

    @best_effort('run-finish')
    def finish_run(self, exit_code):
        status = 'failed' if exit_code else 'success'
        at = self.now()
        def finish():
            if any(state in ('pending', 'running') for state in self.jobs.values()):
                raise RuntimeError('Incomplete monitoring transitions')
            self.update_parent(status, at)
        if self.write('run-finish', finish):
            self.parent_status = status

    @best_effort('run-abort')
    def abort(self, status, code):
        if not self.ready or self.parent_status not in ('waiting', 'running'):
            return
        at = self.now()
        def finish():
            for position, state in self.jobs.items():
                if state in ('pending', 'running'):
                    self.update_job(position, 'skipped' if state == 'pending' else status, code, at)
            self.update_parent(status, at)
        if self.write('run-abort', finish):
            self.jobs = {p: ('skipped' if s == 'pending' else status if s == 'running' else s)
                         for p, s in self.jobs.items()}
            self.parent_status = status

    @best_effort('signal-setup')
    def install_sigterm(self, handler):
        if (threading.current_thread() is threading.main_thread()
                and signal.getsignal(signal.SIGTERM) == signal.SIG_DFL):
            signal.signal(signal.SIGTERM, handler)
            return True
        return False

    def restore_sigterm(self, handler):
        # Restoration is necessary even if monitoring was disabled mid-run.
        try:
            if signal.getsignal(signal.SIGTERM) is handler:
                signal.signal(signal.SIGTERM, signal.SIG_DFL)
        except Exception:
            self.disable('signal-restore')

    @contextmanager
    def track(self):
        """Restore default signal semantics after bounded best-effort cleanup."""
        installed = False
        def terminate(signum, frame):
            # Prevent a second SIGTERM from interrupting cleanup recursively.
            signal.signal(signal.SIGTERM, signal.SIG_DFL)
            raise Terminated()
        try:
            try:
                installed = self.install_sigterm(terminate)
                self.initialize()
                yield self
            except (KeyboardInterrupt, Terminated):
                self.abort('interrupted', 'INTERRUPTED')
                raise
            except BaseException:
                self.abort('failed', 'MODULE_FAILED')
                raise
            finally:
                self.close()
                if installed:
                    self.restore_sigterm(terminate)
        except Terminated:
            os.kill(os.getpid(), signal.SIGTERM)
            raise
