"""Shared configuration loading with synthetic settings only."""

import json
from pathlib import Path
import runpy
import unittest
from unittest.mock import mock_open, patch


CONFIG_MODULE = Path(__file__).resolve().parents[1] / "db_utils" / "config.py"
CONFIG_PATH = Path("/etc/datamart-scripts/datamart_config.json")


class ConfigTests(unittest.TestCase):
    def load(self, settings):
        with patch("builtins.open", mock_open(read_data=json.dumps(settings))) as opened:
            config = runpy.run_path(str(CONFIG_MODULE))["Config"]
        opened.assert_called_once_with(CONFIG_PATH, encoding="utf-8")
        return config

    def test_system_labor_settings_take_precedence(self):
        config = self.load({
            "LABOR_CLIENT_ID": "new-id", "LABOR_CLIENT_SECRET": "new-secret",
            "TOAST_LBR_ID": "old-id", "TOAST_LBR_SECRET": "old-secret",
        })
        self.assertEqual(config.TOAST_LBR_ID, "new-id")
        self.assertEqual(config.TOAST_LBR_SECRET, "new-secret")

    def test_old_labor_setting_names_remain_supported(self):
        config = self.load({"TOAST_LBR_ID": "old-id", "TOAST_LBR_SECRET": "old-secret"})
        self.assertEqual(config.TOAST_LBR_ID, "old-id")
        self.assertEqual(config.TOAST_LBR_SECRET, "old-secret")

    def test_missing_system_file_does_not_fall_back(self):
        with patch("builtins.open", side_effect=FileNotFoundError) as opened:
            with self.assertRaises(FileNotFoundError):
                runpy.run_path(str(CONFIG_MODULE))
        opened.assert_called_once_with(CONFIG_PATH, encoding="utf-8")
