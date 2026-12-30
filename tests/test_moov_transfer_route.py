"""Operator route GET /v1/moov/transfers/{id} (READ-ONLY).

Behind the same operator-token auth as /v1/worker/status. Returns one
Moov transfer's parsed evidence: id, normalized + raw status, amount
in cents, completedOn, and the source/destination payment method IDs
-- identifiers only, never the raw object's bank details. 503 when
the Moov key pair is not configured. Performs ZERO Moov writes (GETs
only, apart from the OAuth token fetch). Exists so a transfer created
by an ambiguous write (an UNKNOWN record) can be verified against its
record before a manual recovery attaches it.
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

# Same base env as tests/test_moov_payment_methods_route.py (whichever
# module imports app first builds the shared cfg).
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
TRANSFER_ID = "tr-fixture-1"


def _moov_transport(calls, transfer=None):
    def fake(_self, method, url, body=None, form=None, headers=None):
        calls.append({"method": method, "url": url, "body": body,
                      "form": form, "headers": headers or {}})
        if url.endswith("/oauth2/token"):
            return 200, '{"access_token":"tok-1","expires_in":3600}'
        if url.endswith(f"/transfers/{TRANSFER_ID}"):
            # Deliberately includes bank detail fields: the client
            # method must filter them out (IDs/status/amount only).
            return 200, json.dumps(transfer or {
                "transferID": TRANSFER_ID,
                "status": "pending",
                "amount": {"currency": "USD", "valueDecimal": "1.00"},
                "source": {"paymentMethodID": "pm-debit-fund-1",
                           "bankAccount": {"bankName": "Fixture Bank",
                                           "accountNumber": "000111222333",
                                           "routingNumber": "021000021"}},
                "destination": {"paymentMethodID": "pm-wallet-1",
                                "wallet": {"walletID": "wallet-1"}},
                "createdOn": "2026-12-23T21:55:00.000Z",
            })
        raise AssertionError(f"unexpected Moov call: {method} {url}")
    return fake


class MoovTransferRouteTests(unittest.TestCase):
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

    def _get(self, token=None, transfer_id=TRANSFER_ID):
        headers = {}
        if token is not None:
            headers["Authorization"] = f"Bearer {token}"
        req = urllib.request.Request(
            self.base + f"/v1/moov/transfers/{transfer_id}",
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

    # -- success shape -------------------------------------------------------
    def test_ok_shape_ids_status_amount_only(self):
        self._configured()
        calls = []
        with patch.object(MoovClient, "_request", _moov_transport(calls)):
            status, body = self._get(token="test-operator")
        self.assertEqual(status, 200)
        # ZERO Moov writes: every API call is a GET (the only POST is
        # the OAuth token fetch).
        writes = [c for c in calls if c["method"] != "GET"
                  and "/oauth2/token" not in c["url"]]
        self.assertEqual(writes, [])
        self.assertEqual(body, {"transfer": {
            "transfer_id": TRANSFER_ID,
            "status": "pending",
            "raw_status": "pending",
            "amount_cents": 100,
            "completed_on": None,
            "source_payment_method_id": "pm-debit-fund-1",
            "destination_payment_method_id": "pm-wallet-1",
        }})
        # no secret-shaped or bank-detail fields anywhere
        blob = json.dumps(body)
        for forbidden in ("moov-secret-test", "pub-test", "tok-1",
                          "000111222333", "021000021", "Fixture Bank",
                          "accountNumber", "routingNumber", "bankAccount",
                          '"walletID"'):
            self.assertNotIn(forbidden, blob)

    def test_completed_transfer_reports_processed(self):
        self._configured()
        calls = []
        done = {"transferID": TRANSFER_ID, "status": "completed",
                "amount": {"currency": "USD", "valueDecimal": "1.00"},
                "source": {"paymentMethodID": "pm-debit-fund-1"},
                "destination": {"paymentMethodID": "pm-wallet-1"},
                "completedOn": "2026-12-24T10:00:00.000Z"}
        with patch.object(MoovClient, "_request",
                          _moov_transport(calls, transfer=done)):
            status, body = self._get(token="test-operator")
        self.assertEqual(status, 200)
        self.assertEqual(body["transfer"]["status"], "processed")
        self.assertEqual(body["transfer"]["raw_status"], "completed")
        self.assertEqual(body["transfer"]["completed_on"],
                         "2026-12-24T10:00:00.000Z")

    def test_malformed_transfer_is_502(self):
        # A read that cannot be parsed is a Refusal before any write,
        # surfaced with the provider_read_failed code -- never a
        # partial/guessed evidence object.
        self._configured()
        calls = []
        bad = {"transferID": TRANSFER_ID, "status": "not-a-status",
               "amount": {"currency": "USD", "valueDecimal": "1.00"}}
        with patch.object(MoovClient, "_request",
                          _moov_transport(calls, transfer=bad)):
            status, body = self._get(token="test-operator")
        self.assertEqual(status, 502)
        self.assertEqual(body["error"], "provider_read_failed")


if __name__ == "__main__":
    unittest.main()
