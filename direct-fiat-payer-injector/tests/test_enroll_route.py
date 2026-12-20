"""Temporary Dwolla sandbox-enrollment route (POST /v1/dwolla/enroll-sandbox).

The door exists only while ALL hold: Dwolla env is sandbox,
DWOLLA_ENROLL_ENABLED=true, a DWOLLA_ENROLL_NONCE is configured, and
the X-Enroll-Nonce header matches it (constant-time). It deliberately
does NOT use the operator token (the door exists for the window
before OPERATOR_API_TOKEN is set). Success runs the enrollment tool's
logic against a mocked Dwolla HTTP layer; the response carries
resource IDs only -- never the Dwolla key/secret or the OAuth token.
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

# Same base env as tests/test_integration.py (whichever module imports
# app first builds the shared cfg), plus Dwolla test credentials.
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
    "DWOLLA_KEY": "test-dwolla-key", "DWOLLA_SECRET": "test-dwolla-secret",
    "DWOLLA_ENV": "sandbox",
})
import app
from injector.dwolla import DwollaPullClient
from tests.test_dwolla_sandbox import _enroll_transport

NONCE = "test-enroll-nonce-0123456789abcdef"


def _transport(self, method, url, body=None, form=None, headers=None):
    return _enroll_transport([])(method, url, body=body, form=form,
                                  headers=headers)


class EnrollRouteTests(unittest.TestCase):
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

    def _post(self, nonce=None):
        headers = {"Content-Type": "application/json"}
        if nonce is not None:
            headers["X-Enroll-Nonce"] = nonce
        req = urllib.request.Request(self.base + "/v1/dwolla/enroll-sandbox",
                                     method="POST", data=b"{}",
                                     headers=headers)
        try:
            with urllib.request.urlopen(req) as r:
                return r.status, json.loads(r.read())
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read())

    def _open_cfg(self, **over):
        base = dict(dwolla_env="sandbox", dwolla_enroll_enabled=True,
                    dwolla_enroll_nonce=NONCE,
                    dwolla_key="test-dwolla-key",
                    dwolla_secret="<redacted>")
        base.update(over)
        self._cfg(**base)

    # -- refusal conditions ---------------------------------------------
    def test_door_disabled_by_default(self):
        status, body = self._post(nonce=NONCE)
        self.assertEqual((status, body["error"]), (403, "enroll_unavailable"))

    def test_empty_nonce_can_never_open(self):
        self._open_cfg(dwolla_enroll_nonce="")
        status, body = self._post(nonce=NONCE)
        self.assertEqual((status, body["error"]), (403, "enroll_unavailable"))
        status, body = self._post(nonce="")
        self.assertEqual((status, body["error"]), (403, "enroll_unavailable"))

    def test_production_env_refused(self):
        self._open_cfg(dwolla_env="production")
        status, body = self._post(nonce=NONCE)
        self.assertEqual((status, body["error"]), (403, "enroll_unavailable"))

    def test_missing_and_wrong_nonce_rejected(self):
        self._open_cfg()
        status, body = self._post()
        self.assertEqual((status, body["error"]), (401, "invalid_enroll_nonce"))
        status, body = self._post(nonce="wrong-nonce")
        self.assertEqual((status, body["error"]), (401, "invalid_enroll_nonce"))

    def test_dwolla_not_configured(self):
        self._open_cfg(dwolla_key="", dwolla_secret="")
        status, body = self._post(nonce=NONCE)
        self.assertEqual((status, body["error"]),
                         (503, "dwolla_not_configured"))

    def test_step_failure_names_the_failing_call(self):
        self._open_cfg()

        def failing(self_, method, url, body=None, form=None, headers=None):
            if url.endswith("/token"):
                return 200, '{"access_token":"tok-1","expires_in":3600}', {}
            if method == "GET" and "/customers?" in url:
                return 200, '{"_embedded":{"customers":[]}}', {}
            if method == "POST" and url.endswith("/customers"):
                return 403, ('{"code":"InvalidResourceState",'
                             '"message":"Resource cannot be modified."}'), {}
            raise AssertionError(f"unexpected Dwolla call: {method} {url}")

        with patch.object(DwollaPullClient, "_request", failing):
            status, body = self._post(nonce=NONCE)
        self.assertEqual(status, 403)
        self.assertEqual(body["error"], "dwolla_step_failed")
        self.assertEqual(body["step"], "create_primary_customer")
        self.assertEqual((body["method"], body["path"]),
                         ("POST", "/customers"))
        self.assertIn("InvalidResourceState", body["message"])
        self.assertNotIn(NONCE, json.dumps(body))

    # -- success shape ----------------------------------------------------
    def test_success_runs_enrollment_ids_only(self):
        self._open_cfg()
        with patch.object(DwollaPullClient, "_request", _transport):
            # No Authorization header: the nonce alone is the credential.
            status, body = self._post(nonce=NONCE)
        self.assertEqual(status, 200)
        self.assertEqual(body["primary_customer_id"], "cust-primary")
        self.assertEqual(body["primary_funding_source_id"], "fs-primary")
        self.assertEqual(body["primary_balance_funding_source_id"],
                         "fs-balance")
        self.assertEqual(body["destination_customer_id"], "cust-destination")
        self.assertEqual(body["destination_funding_source_id"],
                         "fs-destination")
        self.assertEqual(body["suggested_env"]["DWOLLA_CUSTOMER_ID"],
                         "cust-primary")
        self.assertEqual(
            body["suggested_env"]["DWOLLA_MERCURY_FUNDING_SOURCE_ID"],
            "fs-destination")
        blob = json.dumps(body)
        self.assertNotIn("test-dwolla-secret", blob)
        self.assertNotIn("test-dwolla-key", blob)
        self.assertNotIn("tok-1", blob)
        self.assertNotIn(NONCE, blob)


if __name__ == "__main__":
    unittest.main()
