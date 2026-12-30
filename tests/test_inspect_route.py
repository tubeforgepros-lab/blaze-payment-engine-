"""Temporary Dwolla sandbox-inspection route (POST /v1/dwolla/inspect-sandbox).

READ-ONLY sibling of the enrollment door, with the SAME gating: the
Dwolla env is sandbox, DWOLLA_ENROLL_ENABLED=true, a
DWOLLA_ENROLL_NONCE is configured, and the X-Enroll-Nonce header
matches it (constant-time). It performs ZERO Dwolla writes (GETs
only, apart from the OAuth token fetch) and its report carries ids,
names, types, statuses and link relation names ONLY -- never emails,
account/routing numbers, the Dwolla key/secret or the OAuth token.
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
# imports app first builds the shared cfg), plus Dwolla test creds.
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

NONCE = "test-inspect-nonce-0123456789abcdef"
BASE = "https://api-sandbox.dwolla.com"


def _inspect_transport(calls):
    def fake(_self, method, url, body=None, form=None, headers=None):
        calls.append({"method": method, "url": url, "body": body,
                      "form": form, "headers": headers or {}})
        if url.endswith("/token"):
            return 200, '{"access_token":"tok-1","expires_in":3600}', {}
        if url == BASE + "/":
            return 200, json.dumps({"_links": {
                "self": {"href": BASE + "/"},
                "account": {"href": BASE + "/accounts/acct-1"}}}), {}
        if url == BASE + "/accounts/acct-1":
            return 200, json.dumps({
                "id": "acct-1", "name": "TubeForge Digital",
                "timezone": "America/New_York",
                "_links": {"self": {"href": url},
                           "funding-sources": {"href": url + "/funding-sources"},
                           "customers": {"href": BASE + "/customers"}}}), {}
        if url == BASE + "/accounts/acct-1/funding-sources":
            return 200, json.dumps({"_embedded": {"funding-sources": [
                {"name": "Superhero Savings Bank", "type": "bank",
                 "status": "verified",
                 "_links": {"self": {"href": BASE + "/funding-sources/fs-bank"}}},
                {"name": "Balance", "type": "balance", "status": "verified",
                 "_links": {"self": {"href": BASE + "/funding-sources/fs-bal"}}},
            ]}}), {}
        if url.startswith(BASE + "/customers?"):
            # Deliberately includes personal fields: the report must
            # filter them out (id/type/status only).
            return 200, json.dumps({"_embedded": {"customers": [
                {"type": "personal", "status": "verified",
                 "firstName": "verified", "lastName": "Doe",
                 "email": "fixture-primary@example.com",
                 "_links": {"self": {"href": BASE + "/customers/cust-1"}}},
                {"type": "unverified", "status": "unverified",
                 "firstName": "Diag", "lastName": "Doe",
                 "email": "fixture-diagnostic@example.com",
                 "_links": {"self": {"href": BASE + "/customers/cust-2"}}},
            ]}}), {}
        raise AssertionError(f"unexpected Dwolla call: {method} {url}")
    return fake


class InspectRouteTests(unittest.TestCase):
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
        req = urllib.request.Request(self.base + "/v1/dwolla/inspect-sandbox",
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

    # -- refusal conditions (identical to the enroll door) --------------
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

    # -- success shape ----------------------------------------------------
    def test_inspection_is_read_only_and_ids_only(self):
        self._open_cfg()
        calls = []
        with patch.object(DwollaPullClient, "_request",
                          _inspect_transport(calls)):
            status, body = self._post(nonce=NONCE)
        self.assertEqual(status, 200)
        # ZERO Dwolla writes: every API call is a GET (the only POST
        # is the OAuth token fetch on the accounts host).
        writes = [c for c in calls if c["method"] != "GET"
                  and "/token" not in c["url"]]
        self.assertEqual(writes, [])
        # report shape
        self.assertEqual(body["root_links"], ["account", "self"])
        self.assertEqual(body["account_id"], "acct-1")
        self.assertEqual(body["account"]["id"], "acct-1")
        self.assertEqual(body["account"]["name"], "TubeForge Digital")
        self.assertEqual(body["account"]["links"],
                         ["customers", "funding-sources", "self"])
        sources = body["account_funding_sources"]
        self.assertEqual(
            [(s["id"], s["name"], s["type"], s["status"], s["is_balance"])
             for s in sources],
            [("fs-bank", "Superhero Savings Bank", "bank", "verified", False),
             ("fs-bal", "Balance", "balance", "verified", True)])
        customers = body["recent_customers"]
        self.assertEqual(
            [(c["id"], c["type"], c["status"]) for c in customers],
            [("cust-1", "personal", "verified"),
             ("cust-2", "unverified", "unverified")])
        for c in customers:  # id/type/status ONLY -- no personal data
            self.assertEqual(set(c), {"id", "type", "status"})
        # no secret-shaped or personal fields anywhere in the report
        blob = json.dumps(body)
        for forbidden in ("test-dwolla-secret", "test-dwolla-key", "tok-1",
                          NONCE, "fixture-primary@example.com",
                          "fixture-diagnostic@example.com", "email",
                          "firstName", "lastName", "routingNumber",
                          "accountNumber", "America/New_York"):
            self.assertNotIn(forbidden, blob)


if __name__ == "__main__":
    unittest.main()
