"""Operator route GET /v1/moov/payment-methods (READ-ONLY).

Behind the same operator-token auth as /v1/worker/status. Returns the
configured Moov account's payment methods as paymentMethodID +
paymentMethodType only (plus the wallet id on the moov-wallet
method) -- the Moov dashboard shows these IDs only truncated, so this
route is how the full IDs are fetched for host config. 503 when the
Moov key pair is not configured. Performs ZERO Moov writes (GETs
only, apart from the OAuth token fetch).
"""
import dataclasses
import json
import os
import threading
import unittest
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from unittest.mock import patch

# Same base env as tests/test_enroll_route.py (whichever module
# imports app first builds the shared cfg).
os.environ.update({
    "ALLOW_INMEMORY_STORE": "true",
    "DIRECT_INJECTOR_ENABLED": "true",
    "ACH_PULL_ENABLED": "true", "PUSH_ENABLED": "true",
    "WORKER_ENABLED": "true", "SEEDER_ENABLED": "true",
    "OPERATOR_API_TOKEN": "test-operator",
    "MERCURY_API_TOKEN": "test-token",
    "MERCURY_SOURCE_ACCOUNT_ID": "private-source",
    "MERCURY_OWN_RECIPIENT_ID": "private-recipient",
    "PRIVATE_PUSH_METHOD": "ach",
    "PLAID_CLIENT_ID": "c", "PLAID_SECRET": "s", "PLAID_ACCESS_TOKEN": "a",
    "PLAID_ACCOUNT_ID": "acct", "PLAID_LEGAL_NAME": "Meg",
    "PLAID_DEBIT_ACH_CLASS": "ppd", "ACH_AUTHORIZATION_REF": "consent-1",
})
import app
from injector.moov import MoovClient

ACCOUNT = "moov-acct-test"


def _moov_transport(calls):
    def fake(_self, method, url, body=None, form=None, headers=None):
        calls.append({"method": method, "url": url, "body": body,
                      "form": form, "headers": headers or {}})
        if url.endswith("/oauth2/token"):
            return 200, '{"access_token":"tok-1","expires_in":3600}'
        if url.endswith("/payment-methods"):
            # Deliberately includes bank detail fields: the client
            # method must filter them out (IDs + types only).
            return 200, json.dumps([
                {"paymentMethodID": "pm-wallet-1",
                 "paymentMethodType": "moov-wallet",
                 "wallet": {"walletID": "wallet-1"}},
                {"paymentMethodID": "pm-debit-1",
                 "paymentMethodType": "ach-debit-collect",
                 "bankAccount": {"bankName": "Fixture Bank",
                                 "accountNumber": "000111222333",
                                 "routingNumber": "021000021"}},
                {"paymentMethodID": "pm-credit-1",
                 "paymentMethodType": "ach-credit-standard"},
                {"paymentMethodID": "pm-rtp-1",
                 "paymentMethodType": "instant-bank-credit"},
            ])
        raise AssertionError(f"unexpected Moov call: {method} {url}")
    return fake


class MoovPaymentMethodsRouteTests(unittest.TestCase):
    def setUp(self):
        self._saved_cfg = app.cfg
        app._hits.clear()
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), app.Handler)
        self.thread = threading.Thread(target=self.server.serve_forever,
                                       daemon=True)
        self.thread.start()
        self.base = f"http://127.0.0.1:{self.server.server_address[1]}"

    def tearDown(self):
        app.cfg = self._saved_cfg
        self.server.shutdown(); self.server.server_close()

    def _cfg(self, **over):
        app.cfg = dataclasses.replace(self._saved_cfg, **over)

    def _configured(self, **over):
        base = dict(moov_api_key_id="pub-test",
                    moov_api_secret="<redacted>",
                    moov_account_id=ACCOUNT)
        base.update(over)
        self._cfg(**base)

    def _get(self, token=None):
        headers = {}
        if token is not None:
            headers["Authorization"] = f"Bearer {token}"
        req = urllib.request.Request(self.base + "/v1/moov/payment-methods",
                                     method="GET", headers=headers)
        try:
            with urllib.request.urlopen(req) as r:
                return r.status, json.loads(r.read())
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read())

    # -- auth -------------------------------------------------------------
    def test_missing_token_unauthorized(self):
        self._configured()
        status, body = self._get()
        self.assertEqual((status, body["error"]), (401, "unauthorized"))

    def test_wrong_token_unauthorized(self):
        self._configured()
        status, body = self._get(token="wrong-token")
        self.assertEqual((status, body["error"]), (401, "unauthorized"))

    # -- not configured -----------------------------------------------------
    def test_not_configured_503(self):
        self._cfg(moov_api_key_id="", moov_api_secret="",
                  moov_account_id="")
        status, body = self._get(token="test-operator")
        self.assertEqual((status, body["error"]),
                         (503, "moov_not_configured"))

    def test_secret_missing_503(self):
        self._cfg(moov_api_key_id="pub-test", moov_api_secret="",
                  moov_account_id=ACCOUNT)
        status, body = self._get(token="test-operator")
        self.assertEqual((status, body["error"]),
                         (503, "moov_not_configured"))

    # -- provider failure detail --------------------------------------------
    def test_provider_error_detail_surfaced(self):
        # A Moov rejection (here: the token fetch) must surface its
        # status/detail through the route, not a masked message.
        self._configured()
        def failing(_self, method, url, body=None, form=None, headers=None):
            if url.endswith("/oauth2/token"):
                return 401, '{"error":"invalid_client"}'
            raise AssertionError(f"unexpected Moov call: {method} {url}")
        with patch.object(MoovClient, "_request", failing):
            status, body = self._get(token="test-operator")
        self.assertEqual(status, 502)
        self.assertEqual(body["error"], "provider_read_failed")
        self.assertIn("401", body["message"])
        self.assertIn("invalid_client", body["message"])
        self.assertNotIn("moov-secret-test", json.dumps(body))

    def test_browser_user_agent_sent(self):
        # Moov sits behind Cloudflare, which 403s (error 1010) the
        # default Python urllib UA; the client's real _request must
        # send a browser UA on the token fetch.
        from injector.moov import MoovClient as _MC
        client = _MC(dataclasses.replace(
            self._saved_cfg, moov_api_key_id="pub-test",
            moov_api_secret="<redacted>", moov_account_id=ACCOUNT))
        seen = {}
        class _Resp:
            status = 200
            def read(self): return b'{"access_token":"tok-1","expires_in":3600}'
            def __enter__(self): return self
            def __exit__(self, *a): return False
        def fake_urlopen(req, timeout=None):
            seen.update({k.lower(): v for k, v in req.header_items()})
            return _Resp()
        with patch("injector.moov.urllib.request.urlopen", fake_urlopen):
            client._token_value()
        self.assertIn("Mozilla/5.0", seen.get("user-agent", ""))

    def test_origin_header_sent_when_configured(self):
        # A domain-restricted Moov key pair is a web client: token
        # use must carry the registered domain as Origin or Moov
        # answers 401. With MOOV_ORIGIN configured, the payment-
        # methods read carries it; the token fetch does not need it.
        from injector.config import Config
        from injector.moov import MoovClient as _MC
        client = _MC(Config(moov_api_key_id="pub-test",
                            moov_api_secret="<redacted>",
                            moov_account_id=ACCOUNT,
                            moov_origin="https://one-push-and-go.onrender.com"))
        calls = []
        with patch.object(_MC, "_request", _moov_transport(calls)):
            out = client.payment_methods()
        self.assertEqual(len(out), 4)
        get_call = [c for c in calls if c["url"].endswith("/payment-methods")][0]
        self.assertEqual(get_call["headers"].get("Origin"),
                         "https://one-push-and-go.onrender.com")
        self.assertTrue(get_call["headers"]["Authorization"].startswith("Bearer "))

    # -- success shape -------------------------------------------------------
    def test_ok_shape_ids_and_types_only(self):
        self._configured()
        calls = []
        with patch.object(MoovClient, "_request",
                          _moov_transport(calls)):
            status, body = self._get(token="test-operator")
        self.assertEqual(status, 200)
        # ZERO Moov writes: every API call is a GET (the only POST is
        # the OAuth token fetch).
        writes = [c for c in calls if c["method"] != "GET"
                  and "/oauth2/token" not in c["url"]]
        self.assertEqual(writes, [])
        self.assertEqual(body, {"payment_methods": [
            {"payment_method_id": "pm-wallet-1",
             "payment_method_type": "moov-wallet",
             "wallet_id": "wallet-1"},
            {"payment_method_id": "pm-debit-1",
             "payment_method_type": "ach-debit-collect"},
            {"payment_method_id": "pm-credit-1",
             "payment_method_type": "ach-credit-standard"},
            {"payment_method_id": "pm-rtp-1",
             "payment_method_type": "instant-bank-credit"},
        ]})
        # no secret-shaped or bank-detail fields anywhere
        blob = json.dumps(body)
        for forbidden in ("moov-secret-test", "pub-test", "tok-1",
                          "000111222333", "021000021", "Fixture Bank",
                          "accountNumber", "routingNumber", "bankAccount"):
            self.assertNotIn(forbidden, blob)


if __name__ == "__main__":
    unittest.main()
