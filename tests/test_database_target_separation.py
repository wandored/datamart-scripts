"""The legacy runner and explicit V2 writers must use separate targets."""

import importlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from db_utils.dbconnect import DatabaseConnection
from db_utils.legacy_config import load_database_parameters
from src import run_all_updates


LEGACY = {
    "HOST_SERVER": "legacy-host",
    "PSYCOPG2_DATABASE": "legacy-db",
    "PSYCOPG2_USER": "legacy-user",
    "PSYCOPG2_PASS": "legacy-password",
}
PARAMETERS = {
    "host": "v2-host", "database": "v2-db",
    "user": "v2-user", "password": "v2-password",
}


class DatabaseTargetSeparationTests(unittest.TestCase):
    def test_legacy_config_requires_complete_file(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "legacy.json"
            with self.assertRaisesRegex(ValueError, "Cannot read valid legacy"):
                load_database_parameters(path)
            path.write_text(json.dumps({**LEGACY, "PSYCOPG2_DATABASE": ""}))
            with self.assertRaisesRegex(ValueError, "PSYCOPG2_DATABASE"):
                load_database_parameters(path)
            path.write_text(json.dumps(LEGACY))
            self.assertEqual(load_database_parameters(path)["database"], "legacy-db")

    def test_implicit_connection_uses_legacy_config(self):
        legacy = {"host": "legacy-host", "database": "legacy-db",
                  "user": "legacy-user", "password": "legacy-password"}
        with patch("db_utils.legacy_config.load_database_parameters", return_value=legacy) as loader, \
             patch("db_utils.dbconnect.psycopg2.connect") as connect:
            with DatabaseConnection():
                pass
        loader.assert_called_once_with()
        connect.assert_called_once_with(**legacy)

    def test_explicit_v2_connection_bypasses_legacy_config(self):
        with patch("db_utils.legacy_config.load_database_parameters") as loader, \
             patch("db_utils.dbconnect.psycopg2.connect") as connect:
            with DatabaseConnection(connection_parameters=PARAMETERS):
                pass
        loader.assert_not_called()
        connect.assert_called_once_with(**PARAMETERS)

    def test_v1_preflight_rejects_wrong_target_before_modules(self):
        database = MagicMock()
        database.__enter__.return_value.fetchone.return_value = {
            "glaccount": False, "unitsofmeasure": False,
        }
        with patch.object(run_all_updates, "DatabaseConnection", return_value=database), \
             patch.object(run_all_updates, "run_module") as run_module:
            self.assertEqual(run_all_updates.main(), 1)
        run_module.assert_not_called()
        database.__enter__.return_value.execute.assert_any_call("SET TRANSACTION READ ONLY")

    def test_v1_preflight_accepts_legacy_tables(self):
        database = MagicMock()
        database.__enter__.return_value.fetchone.return_value = {
            "glaccount": True, "unitsofmeasure": True,
        }
        with patch.object(run_all_updates, "DatabaseConnection", return_value=database):
            run_all_updates.verify_legacy_target()

    def test_odata_write_failure_aborts_module(self):
        odata = importlib.import_module("src.odata-table-update")
        database = MagicMock()
        with patch.object(odata, "R365Client"), \
             patch.object(odata, "DatabaseConnection", return_value=database), \
             patch.object(odata, "update_glaccount", return_value=1), \
             patch.object(odata, "update_jobtitle") as next_update:
            with self.assertRaisesRegex(RuntimeError, "glaccount update failed"):
                odata.main()
        next_update.assert_not_called()
        self.assertIs(database.__exit__.call_args.args[0], RuntimeError)

    def test_odata_fetch_failure_differs_from_no_changes(self):
        odata = importlib.import_module("src.odata-table-update")
        with patch.object(odata, "get_jobs", return_value=None):
            self.assertEqual(odata.update_jobtitle(MagicMock(), MagicMock()), 1)
        with patch.object(odata, "get_jobs", return_value=[]):
            self.assertEqual(odata.update_jobtitle(MagicMock(), MagicMock()), 0)


if __name__ == "__main__":
    unittest.main()
