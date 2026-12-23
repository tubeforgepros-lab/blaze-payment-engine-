"""Moov sandbox mode.

Sandbox mode (MOOV_SANDBOX_MODE, default ON for this rail) lets a
test-only end-to-end run resolve the Moov flow's Mercury-binding
requirements against Moov test-account stand-ins: the configured
account read is the destination check, and the test wallet's
balance (once the pull reads settled) is the seed's balance
evidence. The push leg runs as ONE Moov transfer inside the test
account. Mercury is never read or called (GuardMercury raises on
any touch), and with the flag off the production Moov binding
requirements apply exactly as before. Moov has ONE API host for
test and production -- which world the keys act on is the account
they belong to -- so the flag alone governs sandbox mode here.
No network anywhere: every test runs under a socket guard.
"""
import pathlib
import socket
import unittest
from unittest.mock import patch

from injector.config import Config
from injector.core import derive_key
from injector.errors import Refusal
from injector.moov import MoovClient, idempotency_uuid
from tests.test_injector import cycle, make
from tests.test_moov import FakeMoov
from tests.test_straddle_sandbox import GuardMercury

ROOT = pathlib.Path(__file__).resolve().parent.parent


class SandboxFakeMoov(FakeMoov):
    """FakeMoov + the sandbox-mode surface core/worker use:
    get_account (the destination check) and sandbox_push (the push
    leg)."""
    def __init__(self, *a, account_ok=True, **kw):
        super().__init__(*a, **kw)
        self.account_ok = account_ok
        self.account_reads = 0
    def get_account(self, account_id=None):
        self.account_reads += 1
        if not self.account_ok:
            raise Refusal("provider_read_failed",
                          "Malformed Moov account read", 502)
        return {"accountID": account_id or "moov-acct-1"}


def make_moov_sandbox(moov=None, mercury=None, **over):
    """A Moov-rail injector with NO Mercury binding at all: sandbox
    mode must satisfy the binding from the Moov stand-ins alone."""
    base = dict(pull_provider="moov", moov_enabled=True,
                moov_pull_enabled=True, moov_sandbox_mode=True,
                moov_api_key_id="pub-1", moov_api_secret="sec-1",
                moov_account_id="moov-acct-1",
                moov_source_payment_method_id="pm-debit-1",
                moov_destination_payment_method_id="pm-credit-1",
                moov_rtp_destination_payment_method_id="pm-rtp-1",
                mercury_api_token="", mercury_source_account_id="",
                mercury_own_recipient_id="", ach_authorization_ref="")
    base.update(over)
    i, m, p = make(mercury=mercury if mercury is not None else GuardMercury(),
                   **base)
    i.moov = moov if moov is not None else SandboxFakeMoov()
    return i, i.moov


class SandboxModeFlowTests(unittest.TestCase):
    def setUp(self):
        self.guard = patch.object(socket, "socket",
                                  side_effect=AssertionError("network escaped"))
        self.guard.start()

    def tearDown(self):
        self.guard.stop()

    def test_flag_defaults_on_for_this_rail(self):
        self.assertTrue(Config().moov_sandbox_mode)
        app = (ROOT / "app.py").read_text()
        self.assertIn('"moov_sandbox_mode"', app)  # /health exposes it

    def test_sandbox_end_to_end_never_touches_mercury(self):
        s = SandboxFakeMoov(status="processed")
        i, s = make_moov_sandbox(moov=s)
        key = "moov-sandbox-e2e-1"
        r = i.one_push_and_go(amount_cents=100, idempotency_key=key)
        self.assertEqual((r["state"], r["pull_provider"]),
                         ("PULL_PENDING", "moov"))
        self.assertEqual(s.writes, 1)
        cycle(i)  # settled -> wallet stage -> sandbox-evidence seed -> push
        r = i.get(key)
        self.assertEqual(r["state"], "SUBMITTED")
        self.assertEqual(r["provider_transaction_id"], "moov-sb-push-1")
        self.assertEqual(s.sandbox_push_calls[0]["idempotency_key"],
                         derive_key(key, "push"))
        seed = r["seed"]
        self.assertEqual((seed["sweep_reference"],
                          seed["moov_balance_cents"],
                          seed["mercury_available_cents"]),
                         ("moov-transfer-1", 100, 100))
        for _ in range(3):  # replay + restarts: nothing duplicates
            cycle(i)
            i.one_push_and_go(amount_cents=100, idempotency_key=key)
        self.assertEqual((s.writes, len(s.sandbox_push_calls),
                          len(i.store.seeds)), (1, 1, 1))

    def test_sandbox_binding_still_requires_moov_ids(self):
        for over in (dict(moov_api_key_id=""), dict(moov_api_secret=""),
                     dict(moov_account_id=""),
                     dict(moov_source_payment_method_id="")):
            i, s = make_moov_sandbox(**over)
            with self.assertRaises(Refusal) as c:
                i.one_push_and_go(amount_cents=100,
                                  idempotency_key="moov-sandbox-bind-1")
            self.assertEqual(c.exception.code, "binding_missing")
            self.assertEqual(s.writes, 0)

    def test_sandbox_destination_unreadable_blocks_before_pull(self):
        s = SandboxFakeMoov(account_ok=False)
        i, s = make_moov_sandbox(moov=s)
        with self.assertRaises(Refusal) as c:
            i.one_push_and_go(amount_cents=100,
                              idempotency_key="moov-sandbox-dest-1")
        self.assertEqual(c.exception.code, "provider_read_failed")
        self.assertEqual(s.writes, 0)

    def test_sandbox_wallet_short_no_seed_no_push(self):
        s = SandboxFakeMoov(status="processed", wallet_cents=50)
        i, s = make_moov_sandbox(moov=s)
        i.one_push_and_go(amount_cents=100,
                          idempotency_key="moov-sandbox-short-1")
        cycle(i); cycle(i)
        r = i.get("moov-sandbox-short-1")
        self.assertEqual(r["state"], "PULL_SETTLED")
        self.assertEqual((r["seed"], len(s.sandbox_push_calls)), (None, 0))

    def test_flag_off_keeps_production_moov_binding(self):
        # Same sandbox-shaped config but the flag OFF: the production
        # binding (Mercury + Moov ids + recorded consent) applies.
        i, s = make_moov_sandbox(moov_sandbox_mode=False)
        self.assertFalse(i.moov_sandbox_mode())
        with self.assertRaises(Refusal) as c:
            i.one_push_and_go(amount_cents=100,
                              idempotency_key="moov-sandbox-off-1")
        self.assertEqual(c.exception.code, "binding_missing")
        self.assertEqual(s.writes, 0)


class SandboxClientTests(unittest.TestCase):
    def setUp(self):
        self.guard = patch.object(socket, "socket",
                                  side_effect=AssertionError("network escaped"))
        self.guard.start()

    def tearDown(self):
        self.guard.stop()

    def client(self, handler, **over):
        base = dict(moov_api_key_id="pub-1", moov_api_secret="sec-1",
                    moov_account_id="acct-1", moov_sandbox_mode=True,
                    moov_source_payment_method_id="pm-debit-1",
                    moov_destination_payment_method_id="pm-credit-1",
                    moov_rtp_destination_payment_method_id="pm-rtp-1")
        base.update(over)
        c = MoovClient(Config(**base))
        c._request = handler
        return c

    @staticmethod
    def transport(calls):
        def fake(method, url, body=None, form=None, headers=None):
            calls.append({"method": method, "url": url, "body": body,
                          "form": form, "headers": headers or {}})
            if url.endswith("/oauth2/token"):
                return 200, '{"access_token":"tok-1","expires_in":3600}'
            if url.endswith("/payment-methods"):
                return 200, ('[{"paymentMethodID":"pm-wallet-1",'
                             '"paymentMethodType":"moov-wallet",'
                             '"wallet":{"walletID":"wallet-1"}}]')
            if url.endswith("/transfers") and method == "POST":
                return 200, ('{"transferID":"transfer-1","status":"pending",'
                             '"amount":{"currency":"USD","value":100,'
                             '"valueDecimal":"1.00"}}')
            raise AssertionError(f"unexpected Moov call: {method} {url}")
        return fake

    def test_sandbox_push_fires_one_transfer_out_of_the_wallet(self):
        calls = []
        c = self.client(self.transport(calls))
        out = c.sandbox_push(amount_cents=100,
                             idempotency_key=derive_key("master-sb", "push"))
        self.assertEqual(out, {"provider_transaction_id": "transfer-1",
                               "provider_status": "pending"})
        posts = [x for x in calls if x["url"].endswith("/transfers")]
        self.assertEqual(len(posts), 1)
        self.assertEqual(posts[0]["body"]["source"],
                         {"paymentMethodID": "pm-wallet-1"})
        self.assertEqual(posts[0]["body"]["destination"],
                         {"paymentMethodID": "pm-credit-1"})
        self.assertEqual(posts[0]["body"]["amount"]["value"], 100)
        self.assertEqual(posts[0]["headers"]["X-Idempotency-Key"],
                         idempotency_uuid(derive_key("master-sb", "push")))

    def test_sandbox_push_rtp_uses_instant_bank_credit_method(self):
        calls = []
        c = self.client(self.transport(calls), moov_push_method="rtp")
        c.sandbox_push(amount_cents=100,
                       idempotency_key=derive_key("master-sb-rtp", "push"))
        posts = [x for x in calls if x["url"].endswith("/transfers")]
        self.assertEqual(posts[0]["body"]["destination"],
                         {"paymentMethodID": "pm-rtp-1"})

    def test_sandbox_push_refuses_when_flag_off(self):
        calls = []
        c = self.client(self.transport(calls), moov_sandbox_mode=False)
        with self.assertRaises(Refusal) as ctx:
            c.sandbox_push(amount_cents=100, idempotency_key="k" * 10)
        self.assertEqual(ctx.exception.code, "moov_sandbox_mode_off")
        self.assertFalse(any(x["url"].endswith("/transfers") for x in calls))


if __name__ == "__main__":
    unittest.main()
