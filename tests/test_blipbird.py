import io
import os
import unittest
from unittest.mock import patch

from x_followers_parser.cli import PROVIDER_CLASSES
from x_followers_parser.providers import ProviderError, get_provider


@patch.dict(os.environ, {"TWITTERAPI_IO_KEY": "old", "X_API_KEY": "other"}, clear=True)
class ProfileTests(unittest.TestCase):
    def test_key_is_not_inherited(self):
        with self.assertRaisesRegex(ProviderError, "BLIPBIRD_API_KEY"):
            get_provider("blipbird", api_key="legacy-cli")
        self.assertEqual(get_provider("twitterapi.io").api_key, "old")

    @patch("urllib.request.urlopen")
    def test_profile_and_estimate(self, send):
        os.environ["BLIPBIRD_API_KEY"] = "new"
        send.return_value = io.BytesIO(b'{"data":{"userName":"Ada","followers":0}}')
        reader = get_provider("blipbird", api_key="legacy-cli")
        result = reader.fetch_one("Ada")
        self.assertTrue(result.ok)
        self.assertEqual(result.followers_count, 0)
        req = send.call_args.args[0]
        self.assertEqual(req.full_url, "https://api.blipbird.com/twitter/user/info?userName=Ada")
        self.assertEqual(req.get_header("X-api-key"), "new")
        self.assertNotIn("X-api-key", req.headers)
        self.assertIs(PROVIDER_CLASSES["blipbird"], type(reader))
        self.assertEqual(reader.cost_per_1k_usd, 0.18)

    @patch("urllib.request.urlopen")
    def test_errors_are_not_zero_followers(self, send):
        os.environ["BLIPBIRD_API_KEY"] = "new"
        send.return_value = io.BytesIO(b'{"status":"error","msg":"unavailable"}')
        result = get_provider("blipbird").fetch_one("Ada")
        self.assertFalse(result.ok)
        send.assert_called_once()
