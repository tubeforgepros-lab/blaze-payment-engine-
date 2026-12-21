"""Straddle sandbox mode.

Sandbox mode (STRADDLE_SANDBOX_MODE, default OFF) lets a test-only
end-to-end run resolve the Straddle flow's Mercury-binding
requirements against Straddle sandbox stand-ins: the configured
Customer read is the destination check, and the paid funding
event's amount is the seed's balance evidence. The push leg runs
as ONE Straddle payout to the configured paykey. Mercury is never
read or called (GuardMercury raises on any touch), and with the
flag off -- or in the production environment -- the production
Mercury binding requirements apply exactly as before. No network
anywhere: every test runs under a socket guard.
"""
import pathlib
import socket
import unittest
from unittest.mock import patch

from injector.config import Config
from injector.core import derive_key
from injector.errors import Refusal
from injector.straddle import StraddleClient
from tests.test_injector import cycle, make
from tests.test_straddle import FakeStraddle

ROOT = pathlib.Path(__file__).resolve().parent.parent


class GuardMercury:
    """Any Mercury touch in sandbox mode is a test failure."""
    def source_account(self): raise AssertionError("Mercury read in sandbox mode")
    def recipient(self): raise AssertionError("Mercury read in sandbox mode")
    def transaction_status(self, txn): raise AssertionError("Mercury read in sandbox mode")
    def send(self, **kw): raise AssertionError("Mercury write in sandbox mode")


class SandboxFakeStraddle(FakeStraddle):
    """FakeStraddle + the sandbox-mode surface core/worker use:
    get_customer (the destination check) and sandbox_push (the push
    leg), with a configurable funding-event amount."""
    def __init__(self, *a, customer_status="verified", funding_amount=100,
                 **kw):
        super().__init__(*a, **kw)
        self.customer_status = customer_status
        self.funding_amount = funding_amount
        self.customer_reads = 0; self.sandbox_push_calls = []
    def funding_evidence(self, charge_id):
        ev = super().funding_evidence(charge_id)
        if ev.get("funding_amount_cents") is not None:
            ev["funding_amount_cents"] = self.funding_amount
        return ev
    def get_customer(self, customer_id):
        self.customer_reads += 1
        if self.customer_status is None:
            raise Refusal("provider_read_failed",
                          "Malformed Straddle customer read", 502)
        return {"id": customer_id, "status": self.customer_status}
    def sandbox_push(self, **kw):
        self.sandbox_push_calls.append(kw)
        return {"provider_transaction_id": "sb-payout-1",
                "provider_status": "created"}


def make_straddle_sandbox(straddle=None, mercury=None, **over):
    """A Straddle-rail injector with NO Mercury binding at all:
    sandbox mode must satisfy the binding from the Straddle
    stand-ins alone."""
    base = dict(pull_provider="straddle", straddle_enabled=True,
                straddle_pull_enabled=True, straddle_api_key="k",
                straddle_env="sandbox", straddle_sandbox_mode=True,
                straddle_customer_id="cust-1",
                straddle_paykey="paykey-token-1",
                mercury_api_token="", mercury_source_account_id="",
                mercury_own_recipient_id="", ach_authorization_ref="")
    base.update(over)
    i, m, p = make(mercury=mercury if mercury is not None else GuardMercury(),
                   **base)
    i.straddle = (straddle if straddle is not None
                  else SandboxFakeStraddle())
    return i, i.straddle


class SandboxModeFlowTests(unittest.TestCase):
    def setUp(self):
        self.guard = patch.object(socket, "socket",
                                  side_effect=AssertionError("network escaped"))
        self.guard.start()

    def tearDown(self):
        self.guard.stop()

    def test_new_flag_defaults_off(self):
        self.assertFalse(Config().straddle_sandbox_mode)
        app = (ROOT / "app.py").read_text()
        self.assertIn('"straddle_sandbox_mode"', app)  # /health exposes it

    def test_sandbox_end_to_end_never_touches_mercury(self):
        s = SandboxFakeStraddle(status="paid",
                                funding_statuses=("pending", "paid"))
        i, s = make_straddle_sandbox(straddle=s)
        key = "straddle-sandbox-e2e-1"
        r = i.one_push_and_go(amount_cents=100, idempotency_key=key)
        self.assertEqual((r["state"], r["pull_provider"]),
                         ("PULL_PENDING", "straddle"))
        self.assertEqual(s.writes, 1)
        cycle(i)  # settled -> funding event still pending -> NO seed yet
        r = i.get(key)
        self.assertEqual((r["state"], r["straddle_funding_event_id"],
                          r["straddle_funding_status"], r["seed"]),
                         ("PULL_SETTLED", "fe-1", "pending", None))
        cycle(i)  # funding paid -> sandbox-evidence seed -> sandbox payout
        r = i.get(key)
        self.assertEqual(r["state"], "SUBMITTED")
        self.assertEqual(r["provider_transaction_id"], "sb-payout-1")
        self.assertEqual(s.sandbox_push_calls[0]["idempotency_key"],
                         derive_key(key, "push"))
        seed = r["seed"]
        self.assertEqual((seed["sweep_reference"],
                          seed["straddle_funding_event_id"],
                          seed["mercury_available_cents"]),
                         ("fe-1", "fe-1", 100))
        for _ in range(3):  # replay + restarts: nothing duplicates
            cycle(i)
            i.one_push_and_go(amount_cents=100, idempotency_key=key)
        self.assertEqual((s.writes, len(s.sandbox_push_calls),
                          len(i.store.seeds)), (1, 1, 1))

    def test_sandbox_binding_still_requires_straddle_ids(self):
        for over in (dict(straddle_api_key=""),
                     dict(straddle_customer_id=""),
                     dict(straddle_paykey="")):
            i, s = make_straddle_sandbox(**over)
            with self.assertRaises(Refusal) as c:
                i.one_push_and_go(amount_cents=100,
                                  idempotency_key="straddle-sandbox-bind-1")
            self.assertEqual(c.exception.code, "binding_missing")
            self.assertEqual(s.writes, 0)

    def test_sandbox_destination_unreadable_blocks_before_pull(self):
        s = SandboxFakeStraddle(customer_status=None)
        i, s = make_straddle_sandbox(straddle=s)
        with self.assertRaises(Refusal) as c:
            i.one_push_and_go(amount_cents=100,
                              idempotency_key="straddle-sandbox-dest-1")
        self.assertEqual(c.exception.code, "provider_read_failed")
        self.assertEqual(s.writes, 0)

    def test_sandbox_funding_amount_short_no_seed_no_push(self):
        s = SandboxFakeStraddle(status="paid", funding_statuses=("paid",),
                                funding_amount=50)
        i, s = make_straddle_sandbox(straddle=s)
        i.one_push_and_go(amount_cents=100,
                          idempotency_key="straddle-sandbox-short-1")
        cycle(i); cycle(i)
        r = i.get("straddle-sandbox-short-1")
        self.assertEqual(r["state"], "PULL_SETTLED")
        self.assertEqual((r["seed"], len(s.sandbox_push_calls)), (None, 0))

    def test_flag_off_keeps_production_mercury_binding(self):
        # Same sandbox-shaped config but the flag OFF: the production
        # Mercury binding requirement applies exactly as before.
        i, s = make_straddle_sandbox(straddle_sandbox_mode=False)
        self.assertFalse(i.straddle_sandbox_mode())
        with self.assertRaises(Refusal) as c:
            i.one_push_and_go(amount_cents=100,
                              idempotency_key="straddle-sandbox-off-1")
        self.assertEqual(c.exception.code, "binding_missing")
        self.assertEqual(s.writes, 0)

    def test_flag_ignored_in_production_environment(self):
        # Flag ON but STRADDLE_ENV=production: sandbox mode can never
        # activate; the production binding requirement applies.
        i, s = make_straddle_sandbox(straddle_env="production")
        self.assertFalse(i.straddle_sandbox_mode())
        with self.assertRaises(Refusal) as c:
            i.one_push_and_go(amount_cents=100,
                              idempotency_key="straddle-sandbox-prod-1")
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
        base = dict(straddle_api_key="key-1", straddle_env="sandbox",
                    straddle_sandbox_mode=True,
                    straddle_customer_id="cust-1",
                    straddle_paykey="paykey-token-1")
        base.update(over)
        c = StraddleClient(Config(**base))
        c._request = lambda *a, **k: handler(*a, **k)[:2]  # (status, text)
        return c

    @staticmethod
    def transport(calls):
        def fake(method, url, body=None, headers=None):
            calls.append({"method": method, "url": url, "body": body,
                          "headers": headers or {}})
            if url.endswith("/v1/payouts"):
                return 201, ('{"data": {"id":"payout-1","status":"created",'
                             '"amount":100,"currency":"USD"}}'), {}
            raise AssertionError(f"unexpected Straddle call: {method} {url}")
        return fake

    def test_sandbox_push_fires_one_payout_to_configured_paykey(self):
        calls = []
        c = self.client(self.transport(calls))
        out = c.sandbox_push(amount_cents=100,
                             idempotency_key=derive_key("master-sb", "push"))
        self.assertEqual(out, {"provider_transaction_id": "payout-1",
                               "provider_status": "created"})
        self.assertEqual(len(calls), 1)
        self.assertTrue(calls[0]["url"].endswith("/v1/payouts"))
        self.assertEqual(calls[0]["body"]["paykey"], "paykey-token-1")
        self.assertEqual(calls[0]["body"]["amount"], 100)  # integer cents
        self.assertEqual(calls[0]["body"]["external_id"],
                         derive_key("master-sb", "push"))
        self.assertEqual(calls[0]["headers"]["Idempotency-Key"],
                         derive_key("master-sb", "push")[:40])

    def test_sandbox_push_refuses_without_mode_or_in_production(self):
        calls = []
        c = self.client(self.transport(calls), straddle_sandbox_mode=False)
        with self.assertRaises(Refusal) as ctx:
            c.sandbox_push(amount_cents=100, idempotency_key="k" * 10)
        self.assertEqual(ctx.exception.code, "straddle_sandbox_mode_off")
        c = self.client(self.transport(calls), straddle_env="production")
        with self.assertRaises(Refusal) as ctx:
            c.sandbox_push(amount_cents=100, idempotency_key="k" * 10)
        self.assertEqual(ctx.exception.code, "straddle_sandbox_mode_off")
        self.assertEqual(calls, [])  # refused before any HTTP

    def test_sandbox_push_refuses_without_paykey(self):
        calls = []
        c = self.client(self.transport(calls), straddle_paykey="")
        with self.assertRaises(Refusal) as ctx:
            c.sandbox_push(amount_cents=100, idempotency_key="k" * 10)
        self.assertEqual(ctx.exception.code, "straddle_paykey_missing")
        self.assertEqual(calls, [])  # refused before any HTTP


if __name__ == "__main__":
    unittest.main()
