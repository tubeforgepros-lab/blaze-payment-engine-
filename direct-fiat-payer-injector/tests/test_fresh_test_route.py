"""Temporary Dwolla fresh-identity route (POST /v1/dwolla/fresh-test-sandbox).

Same gating as the enroll/inspect doors: Dwolla env is sandbox,
DWOLLA_ENROLL_ENABLED=true, a DWOLLA_ENROLL_NONCE is configured, and
the X-Enroll-Nonce header matches it (constant-time). The probe
creates TWO sandbox Customers with fully unique test identities and
ONE bank funding source on each -- those four creates are the ONLY
Dwolla writes; every status read is a GET that happens only after
its Customer exists. The response carries ids/types/statuses and
Dwolla's exact errors ONLY -- never the generated identity values
(SSN, DOB, address, account numbers, names, emails), the Dwolla
key/secret or the OAuth token.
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

# Same base env as tests/test_inspect_route.py (whichever module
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

NONCE = "test-fresh-nonce-0123456789abcdef"
BASE = "https://api-sandbox.dwolla.com"
UNV = BASE + "/customers/fresh-unv-1"
VER = BASE + "/customers/fresh-ver-1"


def _fresh_transport(calls, gets):
    """Stateful fake Dwolla transport. The unverified Customer's
    funding source succeeds and its status stays `unverified`; the
    verified Customer's funding-source create is refused with
    Dwolla's 403 InvalidResourceState, its first status read says
    `verified`, and the post-wait read says `suspended` (the delayed
    flip this probe exists to catch)."""
    def fake(_self, method, url, body=None, form=None, headers=None):
        calls.append({"method": method, "url": url, "body": body,
                      "form": form, "headers": headers or {}})
        if url.endswith("/token"):
            return 200, '{"access_token":"tok-1","expires_in":3600}', {}
        if method == "POST" and url == BASE + "/customers":
            cid = "fresh-unv-1" if body.get("type") == "unverified" \
                else "fresh-ver-1"
            return 201, "", {"Location": f"{BASE}/customers/{cid}"}
        if method == "POST" and url == UNV + "/funding-sources":
            return 201, "", {"Location": BASE + "/funding-sources/fresh-fs-1"}
        if method == "POST" and url == VER + "/funding-sources":
            return 403, json.dumps({
                "code": "InvalidResourceState",
                "message": "Resource cannot be modified."}), {}
        if method == "GET" and url in (UNV, VER):
            gets[url] = gets.get(url, 0) + 1
            if url == UNV:
                status, ctype = "unverified", "unverified"
            else:
                status = "verified" if gets[url] == 1 else "suspended"
                ctype = "personal"
            return 200, json.dumps({
                "status": status, "type": ctype,
                "_links": {"self": {"href": url}}}), {}
        raise AssertionError(f"unexpected Dwolla call: {method} {url}")
    return fake


class FreshTestRouteTests(unittest.TestCase):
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
        req = urllib.request.Request(
            self.base + "/v1/dwolla/fresh-test-sandbox",
            method="POST", data=b"{}", headers=headers)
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

    # -- refusal conditions (identical to the enroll/inspect doors) -----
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

    # -- success shape + call discipline --------------------------------
    def test_fresh_probe_shape_discipline_and_no_identity_leak(self):
        self._open_cfg()
        calls, gets = [], {}
        mod = app._fresh_test_module()
        with patch.object(DwollaPullClient, "_request",
                          _fresh_transport(calls, gets)), \
                patch.object(mod, "_sleep") as mock_sleep:
            status, body = self._post(nonce=NONCE)
        self.assertEqual(status, 200)
        mock_sleep.assert_called_once_with(30)
        self.assertEqual(body["environment"], "sandbox")
        unv, ver = body["unverified_customer"], body["verified_customer"]
        self.assertEqual(
            (unv["id"], unv["type"], unv["status_after_create"],
             unv["funding_source_created"], unv["funding_source_id"],
             unv["funding_source_error"], unv["status_after_30s"]),
            ("fresh-unv-1", "unverified", "unverified", True,
             "fresh-fs-1", None, "unverified"))
        self.assertEqual(
            (ver["id"], ver["type"], ver["status_after_create"],
             ver["funding_source_created"], ver["funding_source_id"],
             ver["status_after_30s"]),
            ("fresh-ver-1", "personal", "verified", False, None,
             "suspended"))
        self.assertIn("InvalidResourceState", ver["funding_source_error"])
        self.assertIn("Resource cannot be modified.",
                      ver["funding_source_error"])
        # Call discipline: apart from the OAuth token fetch, the ONLY
        # writes are the two Customer creates and the two funding-
        # source creates, in probe order; every status GET comes
        # after its Customer's create.
        seq = [(c["method"], c["url"]) for c in calls
               if "/token" not in c["url"]]
        self.assertEqual(seq, [
            ("POST", BASE + "/customers"),
            ("POST", UNV + "/funding-sources"),
            ("GET", UNV),
            ("POST", BASE + "/customers"),
            ("POST", VER + "/funding-sources"),
            ("GET", VER),
            ("GET", UNV),
            ("GET", VER),
        ])
        # The identities really are fresh: unique last names, a
        # unique-format SSN (NOT the published fixture), unique
        # account numbers.
        creates = [c["body"] for c in calls
                   if c["method"] == "POST" and c["url"] == BASE + "/customers"]
        self.assertEqual(len(creates), 2)
        self.assertTrue(creates[0]["lastName"].startswith("Test"))
        self.assertTrue(creates[1]["lastName"].startswith("Test"))
        self.assertNotEqual(creates[0]["lastName"], creates[1]["lastName"])
        self.assertEqual(creates[1]["firstName"], "verified")
        self.assertTrue(creates[1]["ssn"].startswith("123-45-67"))
        self.assertNotEqual(creates[1]["ssn"], "123-45-6789")
        fs_bodies = [c["body"] for c in calls
                     if c["method"] == "POST"
                     and c["url"].endswith("/funding-sources")]
        self.assertEqual(len(fs_bodies), 2)
        for b in fs_bodies:
            self.assertEqual(b["routingNumber"], "222222226")
            self.assertTrue(b["accountNumber"].startswith("98765"))
            self.assertEqual(b["name"], "Fresh Checking")
        self.assertNotEqual(fs_bodies[0]["accountNumber"],
                            fs_bodies[1]["accountNumber"])
        # The response leaks NONE of the identity values or secrets.
        blob = json.dumps(body)
        for forbidden in ("test-dwolla-secret", "test-dwolla-key", "tok-1",
                          NONCE, "ssn", "123-45-67", "dateOfBirth",
                          "Main St", "98765", "example.com",
                          creates[0]["lastName"], creates[1]["lastName"],
                          creates[1]["dateOfBirth"]):
            self.assertNotIn(forbidden, blob)


if __name__ == "__main__":
    unittest.main()
