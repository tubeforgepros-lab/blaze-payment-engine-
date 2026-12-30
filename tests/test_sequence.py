"""Sequence rail + account mirror (default OFF): Blaze fires a
pre-configured Sequence rule with a MANUAL trigger for the push,
and a strictly read-only mirror records Sequence-observed settled
balances in the double-entry ledger as settlement evidence.

Covered here:
  - config gates default OFF (rail, push, mirror) and credential
    fields blank;
  - gate-off refusals at every service entry point with zero HTTP
    calls;
  - the trigger payload shape (amount in cents, destination by
    LABEL only, the derived Idempotency-Key header, Bearer auth)
    and idempotent replay returning the original record;
  - the Sequence -> codebase status mapping;
  - failure semantics: definite 4xx -> ProviderDefinite, ambiguous
    outcomes (409 / 429 / 5xx / timeout / malformed) ->
    ProviderAmbiguous -> the orchestrator's UNKNOWN, never resent;
  - the orchestrator's settled push through the adapter;
  - the adapter is push-only: pull() refuses unconditionally;
  - router registration: "sequence" sits AFTER the five default
    rails (DEFAULT_RAIL_ORDER unchanged), a definite failure on an
    earlier rail falls through to it, an ambiguous outcome stops
    before it fires;
  - the mirror: disabled by default; a settled snapshot posts the
    delta through Ledger.record_mirror_replenishment (debits ==
    credits, hash chain verifies) onto the chart's dedicated
    money_account -- the "Money Account" -- whose derived balance
    carries the mirrored settled position while blaze_pool grows
    exactly as with any rail's replenishment; re-syncing the same
    snapshot posts nothing new; a balance drop posts nothing
    ("diverged"); the mirror issues GET requests ONLY and never
    touches the trigger endpoint.

All HTTP is a mocked transport. The rule id, api key and account
ids are TEST values -- no real key, rule id, bank account or
routing number appears anywhere.
"""
import json, os, pathlib, socket, unittest
from dataclasses import replace
from unittest.mock import patch

from injector.config import Config
from injector.core import derive_key
from injector.double_entry import Ledger, LedgerOrchestrator
from injector.double_entry.accounts import ACCOUNTS
from injector.errors import ProviderAmbiguous, ProviderDefinite, Refusal
from injector.hyperswitch import (HyperswitchClient,
                                  HyperswitchPayoutService)
from injector.push_router import (DEFAULT_RAIL_ORDER, build_push_router,
                                  push_rail_readiness)
from injector.sequence import (MirrorSync, SequenceAccountReader,
                               SequenceClient, SequenceRailAdapter,
                               SequenceRuleService, map_status,
                               sequence_configured)
from injector.store import InMemoryStore

MASTER = "seq-master-key-001"
RUN_ID = "run_test_0001"
ACCOUNT_ID = "acct_test_1"
ROOT = pathlib.Path(__file__).resolve().parent.parent

BANK_FIELD_NAMES = {"account_number", "routing_number",
                    "bank_account_number", "bank_routing_number",
                    "bank_account", "account", "routing", "iban",
                    "sort_code"}


def all_keys(obj):
    keys = set()
    if isinstance(obj, dict):
        for k, v in obj.items():
            keys.add(k)
            keys |= all_keys(v)
    elif isinstance(obj, list):
        for v in obj:
            keys |= all_keys(v)
    return keys


def accounts_payload(settled=100_000, seq="snap-0001",
                     account_id=ACCOUNT_ID):
    return [{"id": account_id, "label": "Chase ••9804 (TEST)",
             "settled_cents": settled, "available_cents": settled,
             "snapshot_seq": seq}]


class FakeSequenceTransport:
    """Mock Sequence API responses. POST is the rule trigger;
    GETs serve the account list and per-account transactions.
    trigger_http forces an HTTP error status on the trigger;
    raise_on_trigger simulates a network failure."""

    def __init__(self, trigger_status="pending", trigger_http=None,
                 raise_on_trigger=None, malformed_trigger=False,
                 accounts=None):
        self.calls = []  # (method, url, body_bytes, headers)
        self.trigger_status = trigger_status
        self.trigger_http = trigger_http
        self.raise_on_trigger = raise_on_trigger
        self.malformed_trigger = malformed_trigger
        self.accounts = accounts if accounts is not None \
            else accounts_payload()

    def __call__(self, method, url, body, headers, timeout):
        self.calls.append((method, url, body, headers))
        if method == "POST":
            if self.raise_on_trigger is not None:
                raise self.raise_on_trigger
            if self.trigger_http is not None:
                return self.trigger_http, json.dumps(
                    {"error": {"code": "test_error",
                               "message": "test rejection"}})
            if self.malformed_trigger:
                return 200, json.dumps({"unexpected": True})
            return 200, json.dumps({"id": RUN_ID,
                                    "status": self.trigger_status})
        if url.endswith("/transactions"):
            return 200, json.dumps(
                {"transactions": [{"id": "txn_test_1",
                                   "amount_cents": 500}]})
        return 200, json.dumps({"accounts": self.accounts})

    def posts(self):
        return [c for c in self.calls if c[0] == "POST"]

    def gets(self):
        return [c for c in self.calls if c[0] == "GET"]


class FakeHyperswitchTransport:
    """Trimmed copy of tests/test_hyperswitch.py's fake, for the
    router fall-through tests."""

    def __init__(self, create_http=None, raise_on_create=None):
        self.calls = []
        self.create_http = create_http
        self.raise_on_create = raise_on_create

    def __call__(self, method, url, body, headers, timeout):
        self.calls.append((method, url, body, headers))
        if self.raise_on_create is not None:
            raise self.raise_on_create
        if self.create_http is not None:
            return self.create_http, json.dumps(
                {"error": {"code": "IR_01", "message": "test rejection"}})
        parsed = json.loads(body)
        return 200, json.dumps({"payout_id": "po_test_0001",
                                "status": "requires_fulfillment",
                                "amount": parsed["amount"],
                                "currency": "USD"})

    def posts(self):
        return [c for c in self.calls if c[0] == "POST"]


def seq_cfg(**over):
    base = dict(sequence_enabled=True, sequence_push_enabled=True,
                sequence_base_url="https://api.getsequence.io",
                sequence_api_key="test-api-key",
                sequence_rule_id="rule_test_0001",
                sequence_destination_label="Chase ••9804 (TEST)")
    base.update(over)
    return Config(**base)


def seq_service(cfg, transport, audit_store=None):
    return SequenceRuleService(
        cfg, client=SequenceClient(cfg, transport=transport),
        audit_store=audit_store)


def hs_service(transport):
    cfg = Config(hyperswitch_enabled=True, hyperswitch_push_enabled=True,
                 hyperswitch_base_url="https://sandbox.hyperswitch.io",
                 hyperswitch_api_key="test-api-key",
                 hyperswitch_destination_token="tok_test_chase_9804")
    return HyperswitchPayoutService(
        cfg, client=HyperswitchClient(cfg, transport=transport))


class SocketGuard(unittest.TestCase):
    def setUp(self):
        self.guard = patch.object(socket, "socket",
                                  side_effect=AssertionError("network escaped"))
        self.guard.start()

    def tearDown(self):
        self.guard.stop()


class SequenceConfigTests(SocketGuard):
    def test_gates_default_off_and_fields_blank(self):
        cfg = Config()
        self.assertFalse(cfg.sequence_enabled)
        self.assertFalse(cfg.sequence_push_enabled)
        self.assertFalse(cfg.sequence_mirror_enabled)
        self.assertEqual(cfg.sequence_base_url, "")
        self.assertEqual(cfg.sequence_api_key, "")
        self.assertEqual(cfg.sequence_rule_id, "")
        self.assertFalse(sequence_configured(cfg))

    def test_from_env(self):
        env = {"SEQUENCE_ENABLED": "true",
               "SEQUENCE_PUSH_ENABLED": "true",
               "SEQUENCE_MIRROR_ENABLED": "true",
               "SEQUENCE_API_KEY": "test-api-key",
               "SEQUENCE_RULE_ID": "rule_test_0001"}
        with patch.dict(os.environ, env, clear=False):
            cfg = Config.from_env()
        self.assertTrue(cfg.sequence_enabled)
        self.assertTrue(cfg.sequence_push_enabled)
        self.assertTrue(cfg.sequence_mirror_enabled)
        self.assertEqual(cfg.sequence_base_url,
                         "https://api.getsequence.io")
        self.assertTrue(sequence_configured(cfg))

    def test_health_reports_the_gates(self):
        app = (ROOT / "app.py").read_text()
        self.assertIn('"sequence_enabled"', app)
        self.assertIn('"sequence_configured"', app)
        self.assertIn('"sequence_mirror_enabled"', app)


class SequenceGateTests(SocketGuard):
    def test_entry_points_refuse_with_gates_off_zero_http(self):
        transport = FakeSequenceTransport()
        svc = seq_service(Config(), transport)  # gates off, unconfigured
        with self.assertRaises(Refusal) as c:
            svc.trigger_push({"idempotency_key": MASTER,
                              "amount_cents": 100})
        self.assertEqual(c.exception.code, "sequence_disabled")
        with self.assertRaises(Refusal) as c:
            svc.get(MASTER)
        self.assertEqual(c.exception.code, "sequence_disabled")
        self.assertEqual(transport.calls, [])  # zero HTTP calls

    def test_push_gate_off_refuses_before_http(self):
        transport = FakeSequenceTransport()
        svc = seq_service(seq_cfg(sequence_push_enabled=False), transport)
        with self.assertRaises(Refusal) as c:
            svc.trigger_push({"idempotency_key": MASTER,
                              "amount_cents": 100})
        self.assertEqual(c.exception.code, "sequence_push_disabled")
        self.assertEqual(transport.calls, [])

    def test_unconfigured_refuses_before_http(self):
        transport = FakeSequenceTransport()
        svc = seq_service(seq_cfg(sequence_rule_id=""), transport)
        with self.assertRaises(Refusal) as c:
            svc.trigger_push({"idempotency_key": MASTER,
                              "amount_cents": 100})
        self.assertEqual(c.exception.code, "sequence_not_configured")
        self.assertEqual(transport.calls, [])


class SequenceTriggerTests(SocketGuard):
    def test_trigger_payload_shape_and_record(self):
        transport = FakeSequenceTransport()
        store = InMemoryStore()
        svc = seq_service(seq_cfg(), transport, audit_store=store)
        rec = svc.trigger_push({"idempotency_key": MASTER,
                                "amount_cents": 2500})
        self.assertEqual(rec["state"], "PENDING")
        self.assertEqual(rec["sequence_status"], "pending")
        self.assertEqual(rec["run_id"], RUN_ID)
        self.assertEqual(rec["destination_label"], "Chase ••9804 (TEST)")
        self.assertEqual(len(transport.posts()), 1)
        method, url, body, headers = transport.posts()[0]
        self.assertEqual(
            url, "https://api.getsequence.io/api/v1/rules/"
                 "rule_test_0001/trigger")
        self.assertEqual(headers["Authorization"], "Bearer test-api-key")
        self.assertEqual(headers["Idempotency-Key"],
                         derive_key(MASTER, "sequence-rule-trigger"))
        parsed = json.loads(body)
        self.assertEqual(parsed["amount_cents"], 2500)
        self.assertEqual(parsed["destination_label"],
                         "Chase ••9804 (TEST)")
        self.assertEqual(parsed["metadata"]["blaze_master_key"], MASTER)
        # Destination by label only -- never bank details, anywhere
        # in the body, at any depth.
        self.assertFalse(all_keys(parsed) & BANK_FIELD_NAMES)
        self.assertIn("sequence_rule_triggered",
                      [a["event"] for a in store.audits])

    def test_trigger_replay_returns_original_no_second_call(self):
        transport = FakeSequenceTransport()
        svc = seq_service(seq_cfg(), transport)
        first = svc.trigger_push({"idempotency_key": MASTER,
                                  "amount_cents": 2500})
        again = svc.trigger_push({"idempotency_key": MASTER,
                                  "amount_cents": 2500})
        self.assertEqual(again["run_id"], first["run_id"])
        self.assertEqual(len(transport.posts()), 1)
        with self.assertRaises(Refusal) as c:
            svc.trigger_push({"idempotency_key": MASTER,
                              "amount_cents": 2501})
        self.assertEqual(c.exception.status, 409)
        self.assertEqual(len(transport.posts()), 1)

    def test_trigger_synchronous_terminal_states(self):
        svc = seq_service(seq_cfg(), FakeSequenceTransport(
            trigger_status="completed"))
        rec = svc.trigger_push({"idempotency_key": MASTER,
                                "amount_cents": 100})
        self.assertEqual(rec["state"], "SUCCEEDED")
        svc2 = seq_service(seq_cfg(), FakeSequenceTransport(
            trigger_status="failed"))
        rec2 = svc2.trigger_push({"idempotency_key": MASTER,
                                  "amount_cents": 100})
        self.assertEqual(rec2["state"], "FAILED")

    def test_status_mapping(self):
        for s in ("succeeded", "success", "completed", "complete",
                  "executed", "transferred", "settled"):
            self.assertEqual(map_status(s), "SUCCEEDED", s)
        for s in ("failed", "failure", "error", "rejected",
                  "cancelled", "canceled", "declined"):
            self.assertEqual(map_status(s), "FAILED", s)
        for s in ("pending", "processing", "queued", "", None):
            self.assertEqual(map_status(s), "PENDING", s)


class SequenceFailureTests(SocketGuard):
    def test_trigger_definite_rejection(self):
        svc = seq_service(seq_cfg(), FakeSequenceTransport(trigger_http=400))
        with self.assertRaises(ProviderDefinite):
            svc.trigger_push({"idempotency_key": MASTER,
                              "amount_cents": 100})

    def test_trigger_ambiguous_outcomes(self):
        for transport in (
                FakeSequenceTransport(trigger_http=409),
                FakeSequenceTransport(trigger_http=429),
                FakeSequenceTransport(trigger_http=500),
                FakeSequenceTransport(
                    raise_on_trigger=TimeoutError("boom")),
                FakeSequenceTransport(malformed_trigger=True)):
            svc = seq_service(seq_cfg(), transport)
            with self.assertRaises(ProviderAmbiguous):
                svc.trigger_push({"idempotency_key": MASTER,
                                  "amount_cents": 100})


def settled_orchestrator(adapter, amount=100_000):
    """Push-only orchestrator whose pool holds ONLY settled funds,
    recorded via the evidence-gated replenishment path (the same
    helper shape as tests/test_hyperswitch.py)."""
    cfg = replace(Config(), ledger_enabled=True,
                  ledger_orchestrator_enabled=True, push_only_mode=True)
    led = Ledger(cfg)
    led.record_replenishment(amount_cents=amount,
                             master_key="replenish-key-seq1",
                             rail="sequence",
                             evidence="settled funding event fe-seq-0000001")
    return LedgerOrchestrator(cfg, led, rail=adapter), led


class SequenceAdapterTests(SocketGuard):
    def test_adapter_pull_refuses_unconditionally(self):
        adapter = SequenceRailAdapter(seq_service(
            seq_cfg(), FakeSequenceTransport()))
        with self.assertRaises(Refusal) as c:
            adapter.pull(amount_cents=100, idempotency_key="whatever-key-1")
        self.assertEqual(c.exception.code, "push_only_rail")

    def test_orchestrator_settled_push_within_balance(self):
        transport = FakeSequenceTransport()
        adapter = SequenceRailAdapter(seq_service(seq_cfg(), transport))
        orch, led = settled_orchestrator(adapter)
        r = orch.execute_settled_push(master_key="seq-push-key-001",
                                      amount_cents=40_000, rail="sequence")
        self.assertEqual(r["state"], "PUSHED")
        self.assertEqual(r["provider_transaction_id"], RUN_ID)
        self.assertEqual(len(transport.posts()), 1)
        self.assertEqual(led.balance("blaze_pool"), 60_000)
        again = orch.execute_settled_push(master_key="seq-push-key-001",
                                          amount_cents=40_000,
                                          rail="sequence")
        self.assertEqual(again["pushed_entry_id"], r["pushed_entry_id"])
        self.assertEqual(len(transport.posts()), 1)

    def test_orchestrator_push_beyond_settled_balance_refused_no_http(self):
        transport = FakeSequenceTransport()
        adapter = SequenceRailAdapter(seq_service(seq_cfg(), transport))
        orch, led = settled_orchestrator(adapter, amount=500)
        with self.assertRaises(Refusal) as c:
            orch.execute_settled_push(master_key="seq-push-key-002",
                                      amount_cents=501, rail="sequence")
        self.assertEqual(c.exception.code, "insufficient_settled_balance")
        self.assertEqual(transport.calls, [])  # zero HTTP calls
        self.assertEqual(led.balance("blaze_pool"), 500)

    def test_orchestrator_push_definite_failure_posts_nothing(self):
        transport = FakeSequenceTransport(trigger_http=400)
        adapter = SequenceRailAdapter(seq_service(seq_cfg(), transport))
        orch, led = settled_orchestrator(adapter)
        r = orch.execute_settled_push(master_key="seq-push-key-003",
                                      amount_cents=10_000, rail="sequence")
        self.assertEqual(r["state"], "FAILED")
        self.assertEqual(led.balance("blaze_pool"), 100_000)
        self.assertEqual(led.entries("seq-push-key-003"), [])

    def test_orchestrator_push_sync_failed_status_lands_failed(self):
        transport = FakeSequenceTransport(trigger_status="failed")
        adapter = SequenceRailAdapter(seq_service(seq_cfg(), transport))
        orch, led = settled_orchestrator(adapter)
        r = orch.execute_settled_push(master_key="seq-push-key-004",
                                      amount_cents=10_000, rail="sequence")
        self.assertEqual(r["state"], "FAILED")
        self.assertEqual(led.balance("blaze_pool"), 100_000)

    def test_orchestrator_push_ambiguous_lands_unknown_never_resent(self):
        transport = FakeSequenceTransport(
            raise_on_trigger=TimeoutError("boom"))
        adapter = SequenceRailAdapter(seq_service(seq_cfg(), transport))
        orch, led = settled_orchestrator(adapter)
        r = orch.execute_settled_push(master_key="seq-push-key-005",
                                      amount_cents=10_000, rail="sequence")
        self.assertEqual((r["state"], r["unknown_stage"]), ("UNKNOWN", "push"))
        again = orch.execute_settled_push(master_key="seq-push-key-005",
                                          amount_cents=10_000,
                                          rail="sequence")
        self.assertEqual(again["state"], "UNKNOWN")
        self.assertEqual(len(transport.posts()), 1)  # never resent


class SequenceRouterTests(SocketGuard):
    def test_default_rail_order_unchanged_sequence_last(self):
        self.assertEqual(DEFAULT_RAIL_ORDER,
                         ("straddle", "moov", "plaid", "hyperswitch",
                          "nacha"))
        table = push_rail_readiness(Config())
        self.assertEqual([r["rail"] for r in table],
                         ["straddle", "moov", "plaid", "hyperswitch",
                          "nacha", "sequence"])
        seq = table[-1]
        self.assertFalse(seq["ready"])
        self.assertEqual(seq["reason"], "gate_off")

    def test_readiness_ready_when_gates_on_and_configured(self):
        table = {r["rail"]: r for r in push_rail_readiness(seq_cfg())}
        self.assertTrue(table["sequence"]["ready"])

    def test_router_push_via_sequence(self):
        transport = FakeSequenceTransport()
        cfg = replace(seq_cfg(), per_transfer_cap_cents=100_000)
        router = build_push_router(
            cfg, sequence_service=seq_service(cfg, transport))
        out = router.push(amount_cents=2500, idempotency_key=MASTER)
        self.assertEqual(out["rail"], "sequence")
        self.assertEqual(out["method"], "ach")
        self.assertEqual(out["provider_transaction_id"], RUN_ID)
        self.assertEqual(len(transport.posts()), 1)

    def test_router_no_ready_rail_when_sequence_off(self):
        transport = FakeSequenceTransport()
        router = build_push_router(
            Config(), sequence_service=seq_service(Config(), transport))
        with self.assertRaises(Refusal) as c:
            router.push(amount_cents=2500, idempotency_key=MASTER)
        self.assertEqual(c.exception.code, "no_ready_rail")
        self.assertIn("sequence", c.exception.message)
        self.assertEqual(transport.calls, [])

    def test_router_definite_failure_falls_through_to_sequence(self):
        hs_transport = FakeHyperswitchTransport(create_http=400)
        seq_transport = FakeSequenceTransport()
        cfg = replace(seq_cfg(
            hyperswitch_enabled=True, hyperswitch_push_enabled=True,
            hyperswitch_base_url="https://sandbox.hyperswitch.io",
            hyperswitch_api_key="test-api-key",
            hyperswitch_destination_token="tok_test_chase_9804"),
            per_transfer_cap_cents=100_000)
        router = build_push_router(
            cfg, hyperswitch_service=hs_service(hs_transport),
            sequence_service=seq_service(cfg, seq_transport))
        out = router.push(amount_cents=2500, idempotency_key=MASTER)
        self.assertEqual(out["rail"], "sequence")
        self.assertEqual(out["attempts"][0]["rail"], "hyperswitch")
        self.assertEqual(out["attempts"][0]["outcome"], "failed")
        self.assertEqual(len(seq_transport.posts()), 1)

    def test_router_ambiguous_outcome_stops_before_sequence(self):
        hs_transport = FakeHyperswitchTransport(
            raise_on_create=TimeoutError("boom"))
        seq_transport = FakeSequenceTransport()
        cfg = replace(seq_cfg(
            hyperswitch_enabled=True, hyperswitch_push_enabled=True,
            hyperswitch_base_url="https://sandbox.hyperswitch.io",
            hyperswitch_api_key="test-api-key",
            hyperswitch_destination_token="tok_test_chase_9804"),
            per_transfer_cap_cents=100_000)
        router = build_push_router(
            cfg, hyperswitch_service=hs_service(hs_transport),
            sequence_service=seq_service(cfg, seq_transport))
        with self.assertRaises(ProviderAmbiguous):
            router.push(amount_cents=2500, idempotency_key=MASTER)
        self.assertEqual(seq_transport.calls, [])  # never fired


def mirror_cfg(**over):
    base = dict(sequence_mirror_enabled=True,
                sequence_base_url="https://api.getsequence.io",
                sequence_api_key="test-api-key",
                ledger_enabled=True)
    base.update(over)
    return Config(**base)


def mirror_sync(cfg, transport, audit_store=None):
    led = Ledger(cfg)
    reader = SequenceAccountReader(
        cfg, client=SequenceClient(cfg, transport=transport))
    return MirrorSync(cfg, led, reader=reader,
                      audit_store=audit_store), led


class SequenceMirrorTests(SocketGuard):
    def test_mirror_disabled_by_default_zero_http(self):
        transport = FakeSequenceTransport()
        cfg = Config(ledger_enabled=True)  # mirror gate off by default
        sync, led = mirror_sync(cfg, transport)
        with self.assertRaises(Refusal) as c:
            sync.sync_once()
        self.assertEqual(c.exception.code, "sequence_mirror_disabled")
        self.assertEqual(transport.calls, [])
        self.assertEqual(led.entries(), [])

    def test_mirror_unconfigured_refuses_before_http(self):
        transport = FakeSequenceTransport()
        sync, led = mirror_sync(
            mirror_cfg(sequence_api_key=""), transport)
        with self.assertRaises(Refusal) as c:
            sync.sync_once()
        self.assertEqual(c.exception.code, "sequence_not_configured")
        self.assertEqual(transport.calls, [])

    def test_snapshot_posts_balanced_settlement_entry(self):
        transport = FakeSequenceTransport()
        store = InMemoryStore()
        sync, led = mirror_sync(mirror_cfg(), transport,
                                audit_store=store)
        out = sync.sync_once()
        self.assertEqual(len(out), 1)
        r = out[0]
        self.assertEqual(r["outcome"], "posted")
        self.assertEqual(r["delta_cents"], 100_000)
        entries = led.entries()
        self.assertEqual(len(entries), 1)
        e = entries[0]
        self.assertEqual(e["posting_type"], "replenishment")
        self.assertEqual(e["master_key"],
                         f"sequence-mirror:{ACCOUNT_ID}:snap-0001")
        debits = sum(p["debit_cents"] for p in e["postings"])
        credits = sum(p["credit_cents"] for p in e["postings"])
        self.assertEqual(debits, credits)
        self.assertEqual(debits, 100_000)
        # Dual double ledger: Dr blaze_pool / Cr money_account --
        # the pool grows exactly as with a rail replenishment, and
        # the mirrored position is carried on the Money Account,
        # NOT on the generic rail_settlement subaccount.
        by_account = {p["account"]: p for p in e["postings"]}
        self.assertEqual(by_account["blaze_pool"]["debit_cents"],
                         100_000)
        self.assertEqual(by_account["money_account"]["credit_cents"],
                         100_000)
        self.assertNotIn("rail_settlement", by_account)
        self.assertEqual(led.balance("blaze_pool"), 100_000)
        self.assertEqual(led.balance("money_account"), 100_000)
        self.assertEqual(led.balance("rail_settlement", "sequence"), 0)
        self.assertTrue(led.verify_chain())
        self.assertIn("sequence_mirror_posted",
                      [a["event"] for a in store.audits])

    def test_resync_same_snapshot_posts_nothing_new(self):
        transport = FakeSequenceTransport()
        sync, led = mirror_sync(mirror_cfg(), transport)
        sync.sync_once()
        out = sync.sync_once()
        self.assertEqual(out[0]["outcome"], "unchanged")
        self.assertEqual(out[0]["delta_cents"], 0)
        self.assertEqual(len(led.entries()), 1)
        self.assertEqual(led.balance("blaze_pool"), 100_000)
        self.assertEqual(led.balance("money_account"), 100_000)

    def test_new_snapshot_posts_only_the_delta(self):
        transport = FakeSequenceTransport()
        sync, led = mirror_sync(mirror_cfg(), transport)
        sync.sync_once()
        transport.accounts = accounts_payload(settled=150_000,
                                              seq="snap-0002")
        out = sync.sync_once()
        self.assertEqual(out[0]["outcome"], "posted")
        self.assertEqual(out[0]["delta_cents"], 50_000)
        self.assertEqual(len(led.entries()), 2)
        self.assertEqual(led.balance("blaze_pool"), 150_000)
        self.assertEqual(led.balance("money_account"), 150_000)
        self.assertTrue(led.verify_chain())

    def test_balance_drop_posts_nothing_and_reports_diverged(self):
        transport = FakeSequenceTransport()
        sync, led = mirror_sync(mirror_cfg(), transport)
        sync.sync_once()
        transport.accounts = accounts_payload(settled=40_000,
                                              seq="snap-0002")
        out = sync.sync_once()
        self.assertEqual(out[0]["outcome"], "diverged")
        self.assertEqual(out[0]["delta_cents"], -60_000)
        self.assertIsNone(out[0]["entry_id"])
        self.assertEqual(len(led.entries()), 1)
        self.assertEqual(led.balance("blaze_pool"), 100_000)
        self.assertEqual(led.balance("money_account"), 100_000)

    def test_malformed_snapshot_refused(self):
        transport = FakeSequenceTransport(
            accounts=[{"id": ACCOUNT_ID, "settled_cents": 100}])
        sync, led = mirror_sync(mirror_cfg(), transport)
        with self.assertRaises(Refusal) as c:
            sync.sync_once()
        self.assertEqual(c.exception.code, "sequence_malformed")
        self.assertEqual(led.entries(), [])

    def test_mirror_issues_only_get_requests_never_triggers(self):
        transport = FakeSequenceTransport()
        cfg = mirror_cfg()
        reader = SequenceAccountReader(
            cfg, client=SequenceClient(cfg, transport=transport))
        accounts = reader.list_accounts()
        self.assertEqual(accounts[0]["settled_cents"], 100_000)
        txns = reader.list_transactions(ACCOUNT_ID)
        self.assertEqual(txns[0]["id"], "txn_test_1")
        sync, led = mirror_sync(cfg, transport)
        sync.sync_once()
        self.assertTrue(transport.calls)
        for method, url, body, headers in transport.calls:
            self.assertEqual(method, "GET")
            self.assertNotIn("/trigger", url)
            self.assertIsNone(body)
        # And the mirror module itself holds no write call at all.
        src = (ROOT / "injector" / "sequence" / "mirror.py").read_text()
        self.assertNotIn("/trigger", src)
        self.assertNotIn('"POST"', src)


class SequenceMoneyAccountTests(SocketGuard):
    """The dual double ledger (Meg, 2026-12-30): ONE journal, two
    linked roles -- the double-entry ledger is the book, and the
    Sequence mirror's settled position is carried on the chart's
    dedicated money_account, displayed as the "Money Account"."""

    def test_chart_carries_money_account_with_megs_name(self):
        acct = ACCOUNTS.get("money_account")
        self.assertIsNotNone(acct)
        self.assertEqual(acct.name, "Money Account")
        self.assertEqual(acct.normal_side, "credit")
        # Still Meg's rule: it is not a deposit or prefunding account.
        self.assertNotIn("deposit", acct.id)
        self.assertNotIn("prefund", acct.id)

    def test_health_surface_names_the_money_account(self):
        app = (ROOT / "app.py").read_text()
        self.assertIn('"sequence_money_account":"Money Account"', app)

    def test_money_account_carries_position_pool_stays_consistent(self):
        transport = FakeSequenceTransport()
        sync, led = mirror_sync(mirror_cfg(), transport)
        sync.sync_once()
        # The Money Account's own balance IS the mirrored position,
        # and the pool matches it cent for cent.
        self.assertEqual(led.balance("money_account"), 100_000)
        self.assertEqual(led.balance("blaze_pool"), 100_000)
        transport.accounts = accounts_payload(settled=175_000,
                                              seq="snap-0002")
        out = sync.sync_once()
        self.assertEqual(out[0]["delta_cents"], 75_000)
        self.assertEqual(led.balance("money_account"), 175_000)
        self.assertEqual(led.balance("blaze_pool"), 175_000)
        self.assertTrue(led.verify_chain())

    def test_money_account_is_sequence_only_in_a_mixed_journal(self):
        # One journal: opening equity + another rail's replenishment
        # + the mirror. The Money Account carries ONLY the mirrored
        # Sequence position; the pool carries everything; the other
        # rail still settles through rail_settlement, unchanged.
        transport = FakeSequenceTransport()
        sync, led = mirror_sync(mirror_cfg(), transport)
        led.open_pool(amount_cents=20_000, master_key="open-key-0001")
        led.record_replenishment(
            amount_cents=30_000, master_key="rail-key-0001",
            rail="straddle",
            evidence="straddle settled evidence for the mixed journal")
        sync.sync_once()
        self.assertEqual(led.balance("money_account"), 100_000)
        self.assertEqual(led.balance("blaze_pool"), 150_000)
        self.assertEqual(led.balance("rail_settlement", "straddle"),
                         -30_000)
        self.assertEqual(led.balance("rail_settlement", "sequence"), 0)
        self.assertEqual(led.balance("equity_opening"), 20_000)
        self.assertTrue(led.verify_chain())

    def test_mirror_replenishment_requires_evidence(self):
        cfg = mirror_cfg()
        led = Ledger(cfg)
        with self.assertRaises(Refusal) as c:
            led.record_mirror_replenishment(
                amount_cents=1_000, master_key="mirror-key-001",
                evidence="short")
        self.assertEqual(c.exception.code, "evidence_required")
        self.assertEqual(led.entries(), [])


if __name__ == "__main__":
    unittest.main()
