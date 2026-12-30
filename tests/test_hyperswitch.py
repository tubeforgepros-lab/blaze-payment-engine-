"""Hyperswitch payout rail (default OFF): Blaze drives Juspay's
open-source Hyperswitch Payouts API; in push-only mode the ledger
orchestrator's settled push routes through it to Chase ••9804.

Covered here:
  - config gates default OFF and credential fields blank;
  - gate-off refusals at EVERY entry point (create, refresh,
    webhook routing) with zero HTTP calls;
  - the create payload shape (amount in cents, bank destination by
    payout_token, confirm + auto_fulfill, the derived Idempotency-Key
    header) and idempotent replay returning the original record;
  - the Hyperswitch -> codebase status mapping, via refresh and via
    webhook events routed into the same authoritative GET;
  - failure semantics: definite 4xx -> ProviderDefinite, ambiguous
    outcomes -> ProviderAmbiguous -> the orchestrator's UNKNOWN,
    never resent;
  - the orchestrator's settled push through the adapter: within the
    settled balance it pushes once; beyond it, it refuses before
    any HTTP call;
  - the adapter is push-only: pull() refuses unconditionally.

All HTTP is a mocked transport in the documented Payouts API shapes
(POST /payouts/create -> the payout object; GET /payouts/{id} ->
the payout object). The destination is a TEST payout token and
label only -- no bank account or routing number appears anywhere.
"""
import json, os, pathlib, socket, unittest
from dataclasses import replace
from unittest.mock import patch

from injector.config import Config
from injector.core import derive_key
from injector.double_entry import Ledger, LedgerOrchestrator
from injector.errors import ProviderAmbiguous, ProviderDefinite, Refusal
from injector.hyperswitch import (HyperswitchClient, HyperswitchPayoutService,
                                  HyperswitchRailAdapter,
                                  hyperswitch_configured, map_status)
from injector.store import InMemoryStore

MASTER = "hs-master-key-001"
PAYOUT_ID = "po_test_0001"
ROOT = pathlib.Path(__file__).resolve().parent.parent


class FakeHyperswitchTransport:
    """Mock Hyperswitch Payouts API responses, in the documented
    shapes. create_status / get_statuses drive the payout lifecycle;
    create_http forces an HTTP error status on the create;
    raise_on_create simulates a network failure."""

    def __init__(self, create_status="requires_fulfillment",
                 get_statuses=None, create_http=None, raise_on_create=None,
                 malformed_create=False):
        self.calls = []  # (method, url, body_bytes, headers)
        self.create_status = create_status
        self.get_statuses = list(get_statuses or [])
        self.create_http = create_http
        self.raise_on_create = raise_on_create
        self.malformed_create = malformed_create
        self.amount = None

    def __call__(self, method, url, body, headers, timeout):
        self.calls.append((method, url, body, headers))
        if method == "POST":
            if self.raise_on_create is not None:
                raise self.raise_on_create
            if self.create_http is not None:
                return self.create_http, json.dumps(
                    {"error": {"code": "IR_01",
                               "message": "test rejection"}})
            parsed = json.loads(body)
            self.amount = parsed["amount"]
            if self.malformed_create:
                return 200, json.dumps({"unexpected": True})
            return 200, json.dumps({"payout_id": PAYOUT_ID,
                                    "status": self.create_status,
                                    "amount": self.amount,
                                    "currency": "USD"})
        status = self.get_statuses.pop(0) if self.get_statuses else "success"
        return 200, json.dumps({"payout_id": url.rsplit("/", 1)[1],
                                "status": status,
                                "amount": self.amount,
                                "currency": "USD"})

    def posts(self):
        return [c for c in self.calls if c[0] == "POST"]

    def gets(self):
        return [c for c in self.calls if c[0] == "GET"]


def hs_cfg(**over):
    base = dict(hyperswitch_enabled=True, hyperswitch_push_enabled=True,
                hyperswitch_base_url="https://sandbox.hyperswitch.io",
                hyperswitch_api_key="test-api-key",
                hyperswitch_destination_token="tok_test_chase_9804",
                hyperswitch_destination_label="Chase ••9804 (TEST)",
                hyperswitch_customer_id="cus_test_0001")
    base.update(over)
    return Config(**base)


def hs_service(cfg, transport, audit_store=None):
    return HyperswitchPayoutService(
        cfg, client=HyperswitchClient(cfg, transport=transport),
        audit_store=audit_store)


class SocketGuard(unittest.TestCase):
    def setUp(self):
        self.guard = patch.object(socket, "socket",
                                  side_effect=AssertionError("network escaped"))
        self.guard.start()

    def tearDown(self):
        self.guard.stop()


class HyperswitchConfigTests(SocketGuard):
    def test_gates_default_off_and_fields_blank(self):
        cfg = Config()
        self.assertFalse(cfg.hyperswitch_enabled)
        self.assertFalse(cfg.hyperswitch_push_enabled)
        self.assertEqual(cfg.hyperswitch_base_url, "")
        self.assertEqual(cfg.hyperswitch_api_key, "")
        self.assertEqual(cfg.hyperswitch_destination_token, "")
        self.assertFalse(hyperswitch_configured(cfg))

    def test_from_env(self):
        env = {"HYPERSWITCH_ENABLED": "true",
               "HYPERSWITCH_PUSH_ENABLED": "true",
               "HYPERSWITCH_BASE_URL": "https://sandbox.hyperswitch.io/",
               "HYPERSWITCH_API_KEY": "test-api-key",
               "HYPERSWITCH_DESTINATION_TOKEN": "tok_test_chase_9804"}
        with patch.dict(os.environ, env, clear=False):
            cfg = Config.from_env()
        self.assertTrue(cfg.hyperswitch_enabled)
        self.assertTrue(cfg.hyperswitch_push_enabled)
        self.assertEqual(cfg.hyperswitch_base_url,
                         "https://sandbox.hyperswitch.io")
        self.assertTrue(hyperswitch_configured(cfg))

    def test_health_reports_the_gates(self):
        app = (ROOT / "app.py").read_text()
        self.assertIn('"hyperswitch_enabled"', app)
        self.assertIn('"hyperswitch_configured"', app)


class HyperswitchGateTests(SocketGuard):
    def test_all_entry_points_refuse_with_gates_off_zero_http(self):
        transport = FakeHyperswitchTransport()
        svc = hs_service(Config(), transport)  # every gate off, unconfigured
        with self.assertRaises(Refusal) as c:
            svc.create_payout({"idempotency_key": MASTER, "amount_cents": 100})
        self.assertEqual(c.exception.code, "hyperswitch_disabled")
        with self.assertRaises(Refusal) as c:
            svc.refresh_status(MASTER)
        self.assertEqual(c.exception.code, "hyperswitch_disabled")
        with self.assertRaises(Refusal) as c:
            svc.handle_webhook_event(
                {"content": {"object": {"payout_id": PAYOUT_ID}}})
        self.assertEqual(c.exception.code, "hyperswitch_disabled")
        self.assertEqual(transport.calls, [])  # zero HTTP calls

    def test_push_gate_off_refuses_before_http(self):
        transport = FakeHyperswitchTransport()
        svc = hs_service(hs_cfg(hyperswitch_push_enabled=False), transport)
        with self.assertRaises(Refusal) as c:
            svc.create_payout({"idempotency_key": MASTER, "amount_cents": 100})
        self.assertEqual(c.exception.code, "hyperswitch_push_disabled")
        self.assertEqual(transport.calls, [])

    def test_unconfigured_refuses_before_http(self):
        transport = FakeHyperswitchTransport()
        svc = hs_service(hs_cfg(hyperswitch_destination_token=""), transport)
        with self.assertRaises(Refusal) as c:
            svc.create_payout({"idempotency_key": MASTER, "amount_cents": 100})
        self.assertEqual(c.exception.code, "hyperswitch_not_configured")
        self.assertEqual(transport.calls, [])


class HyperswitchCreateTests(SocketGuard):
    def test_create_payload_shape_and_record(self):
        transport = FakeHyperswitchTransport()
        store = InMemoryStore()
        svc = hs_service(hs_cfg(), transport, audit_store=store)
        rec = svc.create_payout({"idempotency_key": MASTER,
                                 "amount_cents": 2500})
        self.assertEqual(rec["state"], "PENDING")
        self.assertEqual(rec["hyperswitch_status"], "requires_fulfillment")
        self.assertEqual(rec["payout_id"], PAYOUT_ID)
        self.assertEqual(rec["destination_label"], "Chase ••9804 (TEST)")
        self.assertEqual(len(transport.posts()), 1)
        method, url, body, headers = transport.posts()[0]
        self.assertEqual(url,
                         "https://sandbox.hyperswitch.io/payouts/create")
        self.assertEqual(headers["api-key"], "test-api-key")
        self.assertEqual(headers["Idempotency-Key"],
                         derive_key(MASTER, "hyperswitch-payout"))
        parsed = json.loads(body)
        self.assertEqual(parsed["amount"], 2500)  # integer cents
        self.assertEqual(parsed["currency"], "USD")
        self.assertEqual(parsed["payout_type"], "bank")
        # Destination by vault token only -- never bank details.
        self.assertEqual(parsed["payout_token"], "tok_test_chase_9804")
        self.assertNotIn("bank_account_number", json.dumps(parsed))
        self.assertNotIn("bank_routing_number", json.dumps(parsed))
        self.assertIs(parsed["confirm"], True)
        self.assertIs(parsed["auto_fulfill"], True)
        self.assertEqual(parsed["customer_id"], "cus_test_0001")
        self.assertIn("hyperswitch_payout_created",
                      [a["event"] for a in store.audits])

    def test_create_replay_returns_original_no_second_call(self):
        transport = FakeHyperswitchTransport()
        svc = hs_service(hs_cfg(), transport)
        first = svc.create_payout({"idempotency_key": MASTER,
                                   "amount_cents": 2500})
        again = svc.create_payout({"idempotency_key": MASTER,
                                   "amount_cents": 2500})
        self.assertEqual(again["payout_id"], first["payout_id"])
        self.assertEqual(len(transport.posts()), 1)
        with self.assertRaises(Refusal) as c:
            svc.create_payout({"idempotency_key": MASTER,
                               "amount_cents": 2501})
        self.assertEqual(c.exception.status, 409)
        self.assertEqual(len(transport.posts()), 1)

    def test_create_synchronous_terminal_states(self):
        svc = hs_service(hs_cfg(), FakeHyperswitchTransport(
            create_status="success"))
        rec = svc.create_payout({"idempotency_key": MASTER,
                                 "amount_cents": 100})
        self.assertEqual(rec["state"], "SUCCEEDED")
        svc2 = hs_service(hs_cfg(), FakeHyperswitchTransport(
            create_status="failed"))
        rec2 = svc2.create_payout({"idempotency_key": MASTER,
                                   "amount_cents": 100})
        self.assertEqual(rec2["state"], "FAILED")


class HyperswitchStatusTests(SocketGuard):
    def test_status_mapping(self):
        self.assertEqual(map_status("success"), "SUCCEEDED")
        for s in ("failed", "cancelled", "expired", "not_permitted",
                  "reversed"):
            self.assertEqual(map_status(s), "FAILED", s)
        for s in ("requires_payout_method_data", "requires_confirmation",
                  "requires_fulfillment", "requires_review", "initiated",
                  "pending", "processing"):
            self.assertEqual(map_status(s), "PENDING", s)

    def test_refresh_transitions_via_authoritative_get(self):
        transport = FakeHyperswitchTransport(get_statuses=["success"])
        store = InMemoryStore()
        svc = hs_service(hs_cfg(), transport, audit_store=store)
        svc.create_payout({"idempotency_key": MASTER, "amount_cents": 700})
        rec = svc.refresh_status(MASTER)
        self.assertEqual(rec["state"], "SUCCEEDED")
        self.assertEqual(len(transport.gets()), 1)
        self.assertTrue(transport.gets()[0][1].endswith(f"/payouts/{PAYOUT_ID}"))
        self.assertIn("hyperswitch_payout_status",
                      [a["event"] for a in store.audits])
        # Final states never change: a second refresh makes no call.
        svc.refresh_status(MASTER)
        self.assertEqual(len(transport.gets()), 1)

    def test_refresh_pending_stays_pending(self):
        transport = FakeHyperswitchTransport(
            get_statuses=["requires_fulfillment"])
        svc = hs_service(hs_cfg(), transport)
        svc.create_payout({"idempotency_key": MASTER, "amount_cents": 700})
        self.assertEqual(svc.refresh_status(MASTER)["state"], "PENDING")


class HyperswitchFailureTests(SocketGuard):
    def test_create_definite_rejection(self):
        svc = hs_service(hs_cfg(), FakeHyperswitchTransport(create_http=400))
        with self.assertRaises(ProviderDefinite):
            svc.create_payout({"idempotency_key": MASTER, "amount_cents": 100})

    def test_create_ambiguous_outcomes(self):
        svc = hs_service(hs_cfg(), FakeHyperswitchTransport(create_http=500))
        with self.assertRaises(ProviderAmbiguous):
            svc.create_payout({"idempotency_key": MASTER, "amount_cents": 100})
        svc = hs_service(hs_cfg(), FakeHyperswitchTransport(
            raise_on_create=TimeoutError("boom")))
        with self.assertRaises(ProviderAmbiguous):
            svc.create_payout({"idempotency_key": MASTER, "amount_cents": 100})
        svc = hs_service(hs_cfg(), FakeHyperswitchTransport(
            malformed_create=True))
        with self.assertRaises(ProviderAmbiguous):
            svc.create_payout({"idempotency_key": MASTER, "amount_cents": 100})


class HyperswitchWebhookTests(SocketGuard):
    def _payload(self, payout_id=PAYOUT_ID, event_type="payout_success"):
        return {"event_type": event_type,
                "content": {"type": "payout",
                            "object": {"payout_id": payout_id}}}

    def test_webhook_routes_into_the_refresh_read(self):
        transport = FakeHyperswitchTransport(get_statuses=["success"])
        svc = hs_service(hs_cfg(), transport)
        svc.create_payout({"idempotency_key": MASTER, "amount_cents": 700})
        out = svc.handle_webhook_event(self._payload())
        self.assertTrue(out["handled"])
        self.assertEqual(out["state"], "SUCCEEDED")
        self.assertEqual(out["master_key"], MASTER)
        self.assertEqual(len(transport.gets()), 1)  # the GET decided

    def test_webhook_unknown_payout_and_malformed_payload(self):
        svc = hs_service(hs_cfg(), FakeHyperswitchTransport())
        with self.assertRaises(Refusal) as c:
            svc.handle_webhook_event(self._payload("po_unknown_9999"))
        self.assertEqual(c.exception.code, "hyperswitch_webhook_unknown_payout")
        with self.assertRaises(Refusal) as c:
            svc.handle_webhook_event({"event_type": "payout_success"})
        self.assertEqual(c.exception.code, "hyperswitch_webhook_malformed")


def settled_orchestrator(adapter, amount=100_000):
    """Push-only orchestrator whose pool holds ONLY settled funds,
    recorded via the evidence-gated replenishment path (the same
    helper shape as tests/test_push_only.py)."""
    cfg = replace(Config(), ledger_enabled=True,
                  ledger_orchestrator_enabled=True, push_only_mode=True)
    led = Ledger(cfg)
    led.record_replenishment(amount_cents=amount,
                             master_key="replenish-key-hs1",
                             rail="hyperswitch",
                             evidence="settled funding event fe-hs-0000001")
    return LedgerOrchestrator(cfg, led, rail=adapter), led


class HyperswitchAdapterTests(SocketGuard):
    def test_adapter_pull_refuses_unconditionally(self):
        adapter = HyperswitchRailAdapter(hs_service(hs_cfg(),
                                                    FakeHyperswitchTransport()))
        with self.assertRaises(Refusal) as c:
            adapter.pull(amount_cents=100, idempotency_key="whatever-key-1")
        self.assertEqual(c.exception.code, "push_only_rail")

    def test_orchestrator_settled_push_within_balance(self):
        transport = FakeHyperswitchTransport()
        adapter = HyperswitchRailAdapter(hs_service(hs_cfg(), transport))
        orch, led = settled_orchestrator(adapter)
        r = orch.execute_settled_push(master_key="hs-push-key-001",
                                      amount_cents=40_000, rail="hyperswitch")
        self.assertEqual(r["state"], "PUSHED")
        self.assertEqual(r["provider_transaction_id"], PAYOUT_ID)
        self.assertEqual(len(transport.posts()), 1)
        self.assertEqual(led.balance("blaze_pool"), 60_000)
        # Replay: the original record, no second payout.
        again = orch.execute_settled_push(master_key="hs-push-key-001",
                                          amount_cents=40_000,
                                          rail="hyperswitch")
        self.assertEqual(again["pushed_entry_id"], r["pushed_entry_id"])
        self.assertEqual(len(transport.posts()), 1)

    def test_orchestrator_push_beyond_settled_balance_refused_no_http(self):
        transport = FakeHyperswitchTransport()
        adapter = HyperswitchRailAdapter(hs_service(hs_cfg(), transport))
        orch, led = settled_orchestrator(adapter, amount=500)
        with self.assertRaises(Refusal) as c:
            orch.execute_settled_push(master_key="hs-push-key-002",
                                      amount_cents=501, rail="hyperswitch")
        self.assertEqual(c.exception.code, "insufficient_settled_balance")
        self.assertEqual(transport.calls, [])  # zero HTTP calls
        self.assertEqual(led.balance("blaze_pool"), 500)

    def test_orchestrator_push_definite_failure_posts_nothing(self):
        transport = FakeHyperswitchTransport(create_http=400)
        adapter = HyperswitchRailAdapter(hs_service(hs_cfg(), transport))
        orch, led = settled_orchestrator(adapter)
        r = orch.execute_settled_push(master_key="hs-push-key-003",
                                      amount_cents=10_000, rail="hyperswitch")
        self.assertEqual(r["state"], "FAILED")
        self.assertEqual(led.balance("blaze_pool"), 100_000)
        self.assertEqual(led.entries("hs-push-key-003"), [])

    def test_orchestrator_push_sync_failed_status_lands_failed(self):
        transport = FakeHyperswitchTransport(create_status="failed")
        adapter = HyperswitchRailAdapter(hs_service(hs_cfg(), transport))
        orch, led = settled_orchestrator(adapter)
        r = orch.execute_settled_push(master_key="hs-push-key-004",
                                      amount_cents=10_000, rail="hyperswitch")
        self.assertEqual(r["state"], "FAILED")
        self.assertEqual(led.balance("blaze_pool"), 100_000)

    def test_orchestrator_push_ambiguous_lands_unknown_never_resent(self):
        transport = FakeHyperswitchTransport(
            raise_on_create=TimeoutError("boom"))
        adapter = HyperswitchRailAdapter(hs_service(hs_cfg(), transport))
        orch, led = settled_orchestrator(adapter)
        r = orch.execute_settled_push(master_key="hs-push-key-005",
                                      amount_cents=10_000, rail="hyperswitch")
        self.assertEqual((r["state"], r["unknown_stage"]), ("UNKNOWN", "push"))
        again = orch.execute_settled_push(master_key="hs-push-key-005",
                                          amount_cents=10_000,
                                          rail="hyperswitch")
        self.assertEqual(again["state"], "UNKNOWN")
        self.assertEqual(len(transport.posts()), 1)  # never resent


if __name__ == "__main__":
    unittest.main()
