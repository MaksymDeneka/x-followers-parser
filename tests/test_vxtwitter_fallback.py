import unittest
from unittest import mock

from x_followers_parser import providers
from x_followers_parser.providers import (ChainProvider, FxTwitterProvider,
                                          ProviderError, VxTwitterProvider,
                                          get_provider)

FX_404 = 'HTTP 404: {"code":404,"message":"User not found"}'


def fake_http(routes):
    """routes: {url prefix: dict result | ProviderError}"""
    def get(url, headers=None, timeout=15):
        for prefix, out in routes.items():
            if url.startswith(prefix):
                if isinstance(out, Exception):
                    raise out
                return out
        raise AssertionError("unexpected url %s" % url)
    return get


class VxTwitterTests(unittest.TestCase):
    def test_parses_profile(self):
        http = fake_http({"https://api.vxtwitter.com/": {
            "followers_count": 159, "screen_name": "Abc", "name": "A",
            "following_count": 3}})
        with mock.patch.object(providers, "_http_get_json", http):
            r = VxTwitterProvider().fetch_one("abc")
        self.assertTrue(r.ok)
        self.assertEqual((r.username, r.followers_count), ("Abc", 159))

    def test_suspended_http_500_is_suspended_not_transient(self):
        http = fake_http({"https://api.vxtwitter.com/": ProviderError(
            'HTTP 500: {"error": "User is suspended"}')})
        with mock.patch.object(providers, "_http_get_json", http):
            r = VxTwitterProvider().fetch_one("gone")
        self.assertEqual(r.status, "suspended")

    def test_not_found(self):
        http = fake_http({"https://api.vxtwitter.com/": ProviderError(
            'HTTP 404: {"error": "User not found."}')})
        with mock.patch.object(providers, "_http_get_json", http):
            self.assertEqual(VxTwitterProvider().fetch_one("x").status, "not_found")


class ChainTests(unittest.TestCase):
    def run_chain(self, fx, vx, handle="abc"):
        http = fake_http({"https://api.fxtwitter.com/": fx,
                          "https://api.vxtwitter.com/": vx})
        with mock.patch.object(providers, "_http_get_json", http):
            return get_provider("auto").fetch_one(handle)

    def test_auto_is_fx_then_vx(self):
        self.assertEqual(get_provider("auto").name, "fxtwitter+vxtwitter")

    def test_fx_false_not_found_is_rechecked(self):
        r = self.run_chain(ProviderError(FX_404), {"followers_count": 42})
        self.assertTrue(r.ok)
        self.assertEqual(r.followers_count, 42)

    def test_both_not_found_stays_not_found(self):
        r = self.run_chain(ProviderError(FX_404), ProviderError(
            'HTTP 404: {"error": "User not found."}'))
        self.assertEqual(r.status, "not_found")

    def test_fx_suspended_is_not_rechecked(self):
        fx = ProviderError('HTTP 404: {"code":404,"message":"User is suspended",'
                           '"reason":"suspended"}')
        # vx route absent: a call to it would fail the test
        http = fake_http({"https://api.fxtwitter.com/": fx})
        with mock.patch.object(providers, "_http_get_json", http):
            r = get_provider("auto").fetch_one("gone")
        self.assertEqual(r.status, "suspended")

    def test_fx_ok_skips_vx(self):
        http = fake_http({"https://api.fxtwitter.com/": {
            "user": {"followers": 7, "screen_name": "abc"}}})
        with mock.patch.object(providers, "_http_get_json", http):
            r = get_provider("auto").fetch_one("abc")
        self.assertEqual(r.followers_count, 7)

    def test_reliable_head_not_found_is_final(self):
        class Head(providers.BaseProvider):
            name = "head"
            def fetch_one(self, u, timeout=15):
                return providers.FetchResult(username=u, ok=False, error="User not found")
        class Tail(providers.BaseProvider):
            name = "tail"
            def fetch_one(self, u, timeout=15):
                raise AssertionError("must not be called")
        r = ChainProvider([Head(), Tail()]).fetch_one("x")
        self.assertEqual(r.status, "not_found")

    def test_fetch_many_rechecks_not_found(self):
        http = fake_http({
            "https://api.fxtwitter.com/": ProviderError(FX_404),
            "https://api.vxtwitter.com/": {"followers_count": 5}})
        with mock.patch.object(providers, "_http_get_json", http):
            rows = get_provider("auto").fetch_many(["a", "b"])
        self.assertEqual([r.followers_count for r in rows], [5, 5])


if __name__ == "__main__":
    unittest.main()
