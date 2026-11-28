"""Toast credential profiles use synthetic secrets and separate token caches."""

import base64
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from db_utils.config import Config
from db_utils.toast_utils import ToastClient


def token():
    payload = base64.urlsafe_b64encode(json.dumps({"exp": 9999999999}).encode()).decode()
    return f"synthetic.{payload}.synthetic"


class ToastCredentialTests(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.default_cache = Path(directory) / "default.json"
        self.labor_cache = Path(directory) / "labor.json"
        for name, value in {
            "CLIENT_ID": "default-client", "CLIENT_SECRET": "default-placeholder",
            "TOAST_LBR_ID": "labor-client", "TOAST_LBR_SECRET": "labor-placeholder",
            "TOKEN_CACHE_FILE": self.default_cache,
            "TOAST_LBR_TOKEN_CACHE_FILE": self.labor_cache,
            "TOAST_API_ACCESS_URL": "https://example.invalid",
        }.items():
            self.enterContext(patch.object(Config, name, value))
        self.post = self.enterContext(patch("db_utils.toast_utils.requests.post"))
        self.post.return_value = Mock(json=Mock(return_value={"token": {"accessToken": token()}}))

    def test_labor_auth_does_not_use_or_overwrite_default_cache(self):
        original = json.dumps({"token": token()})
        self.default_cache.write_text(original)
        client = ToastClient(load_locations=False, credential_profile="labor")
        self.assertEqual(self.post.call_args.kwargs["json"]["clientId"], "labor-client")
        self.assertEqual(self.post.call_args.kwargs["json"]["clientSecret"], "labor-placeholder")
        self.assertEqual(self.default_cache.read_text(), original)
        self.assertTrue(self.labor_cache.exists())
        self.assertEqual(client.get_access_token(), token())
        self.post.reset_mock()
        ToastClient(load_locations=False, credential_profile="labor")
        self.post.assert_not_called()

    def test_default_profile_retains_original_credentials_and_cache(self):
        ToastClient(load_locations=False)
        self.assertEqual(self.post.call_args.kwargs["json"]["clientId"], "default-client")
        self.assertEqual(self.post.call_args.kwargs["json"]["clientSecret"], "default-placeholder")
        self.assertTrue(self.default_cache.exists())
        self.assertFalse(self.labor_cache.exists())

    def test_missing_labor_credentials_fail_without_falling_back(self):
        with patch.object(Config, "TOAST_LBR_SECRET", None):
            with self.assertRaisesRegex(ValueError, "TOAST_LBR_ID and TOAST_LBR_SECRET"):
                ToastClient(load_locations=False, credential_profile="labor")
        self.post.assert_not_called()

    def test_unknown_profile_does_not_authenticate(self):
        with self.assertRaisesRegex(ValueError, "Unknown Toast credential profile"):
            ToastClient(load_locations=False, credential_profile="typo")
        self.post.assert_not_called()
