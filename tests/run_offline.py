"""Run all offline regressions with synthetic configuration and external I/O blocked.

Usage from repository root: .venv/bin/python tests/run_offline.py
Database acceptance tests are separately opt-in; this command disables them.
"""
import builtins
from contextlib import ExitStack
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def main():
    import psycopg2
    import requests

    environment = {key: value for key, value in os.environ.items()
                   if not key.endswith('_TEST_PG_SOCKET') and key not in (
                       'BUDGET_TEST_DSN', 'INVENTORY_TEST_PG', 'DATAMART_INGESTION_REFERENCE',
                       'DATAMART_MAINTENANCE_MONITORING')}
    original_open = builtins.open
    with ExitStack() as stack:
        directory = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix='maintenance-offline-')))
        settings = {
            'HOST_SERVER': 'offline.invalid', 'PSYCOPG2_DATABASE': 'offline',
            'PSYCOPG2_USER': 'offline', 'PSYCOPG2_PASS': 'synthetic',
            'SRVC_ROOT': 'https://offline.invalid/odata/', 'SRVC_USER': 'offline',
            'SRVC_PSWRD': 'synthetic', 'R365_BASE_URL': 'https://offline.invalid',
            'R365_TOKEN': 'synthetic', 'R365_SECURITY_ID': 'synthetic', 'R365_TENANT_ID': 'synthetic',
            'TOKEN_CACHE_FILE': str(directory / 'token.json'), 'OUTPUT_DIR': str(directory / 'output'),
            'CLIENT_ID': 'synthetic', 'CLIENT_SECRET': 'synthetic',
            'TOAST_API_ACCESS_URL': 'https://offline.invalid', 'LOCATION_DROP_LIST': [],
        }
        def safe_open(file, *args, **kwargs):
            if not isinstance(file, int):
                path = Path(file).absolute()
                if path in (Path('/etc/datamart-scripts/datamart_config.json'),
                            ROOT / '.env/pgdb_config.json'):
                    return io.StringIO(json.dumps(settings))
                if path.is_relative_to(ROOT / '.env'):
                    raise AssertionError('Offline tests cannot access legacy credential files')
            return original_open(file, *args, **kwargs)
        stack.enter_context(patch.dict(os.environ, environment, clear=True))
        stack.enter_context(patch('builtins.open', side_effect=safe_open))
        stack.enter_context(patch('io.open', side_effect=safe_open))
        stack.enter_context(patch.object(psycopg2, 'connect', side_effect=AssertionError('Unexpected database access in offline suite')))
        stack.enter_context(patch.object(requests.sessions.Session, 'request', side_effect=AssertionError('Unexpected HTTP access in offline suite')))
        suite = unittest.defaultTestLoader.discover(str(ROOT / 'tests'))
        result = unittest.TextTestRunner(verbosity=1).run(suite)
        return int(not result.wasSuccessful())


if __name__ == '__main__':
    raise SystemExit(main())
