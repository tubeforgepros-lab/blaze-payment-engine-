"""Sequence rail + account mirror (default OFF): Blaze fires a
pre-configured Sequence rule with a MANUAL trigger for the push,
and a strictly read-only mirror records Sequence-observed settled
balances in the double-entry ledger as settlement evidence.

Covered here:
  - config gates default OFF (rail, push, mirror) and credential
    fields blank;
  - gate-off refusals at every service entry point with zero HTTP
    calls;
  - the trigger payload shape on the VERIFIED Platform API
    (base https://api.getsequence.io/platform/v1, body =
    {"executeAmount": cents} per the OpenAPI TriggerRuleRequest,
    the destination configured inside the rule itself, the derived
    Idempotency-Key header capped at the spec's 36 chars, Bearer
    auth, the 202 envelope's data.executionId) and idempotent
    replay returning the original record;
  - the DIRECT TRANSFER path (POST /transfers, the push when no
    rule id is configured): the CreateTransferRequest body
    ({"sourceAccountId", "destinationAccountId", "amountInCents"}
    -- the account ids exactly as host-configured, the
    destination id with NO default and NO fallback), the API's
    100-cent floor refused locally before any HTTP call, the
    rule trigger preferred when both paths are configured, and
    the transfer status mapping;
  - SIMULATION mode (SEQUENCE_SIMULATION, default OFF): both
    writes carry the spec's simulation flag and the record is
    marked, only while the flag is on;
  - the Sequence Platform -> codebase status mapping (EXECUTED /
    FAILED / APPROVAL_DENIED terminal, PARTIAL stays PENDING);
  - failure semantics: definite 4xx -> ProviderDefinite, ambiguous
    outcomes (409 / 429 / 5xx / timeout / malformed) ->
    ProviderAmbiguous -> the orchestrator's UNKNOWN, never resent;
  - the orchestrator's settled push through the adapter, on both
    execution paths;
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
routing number appears anywhere. In particular the destination
account id in the fixtures is a test id for the Chase ••9804
account; the other Chase account Meg has linked in Sequence is a
different account, and no code or fixture here may stand it in
as the destination.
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
                               map_transfer_status, sequence_configured,
                               sequence_transfer_configured)
from injector.store import InMemoryStore

MASTER = "seq-master-key-001"
# The Platform trigger answers 202 with data.executionId (a uuid);
# RUN_ID is that execution id in the fixtures below.
RUN_ID = "9b7f2c1e-0000-4000-8000-000000000001"
# The Platform transfer create answers with the transfer object;
# TRANSFER_ID is its id in the fixtures below.
TRANSFER_ID = "7a1e5d30-0000-4000-8000-000000000002"
ACCOUNT_ID = "acct_test_1"
RULE_ID_2 = "rule_test_0002"
# Direct-transfer fixtures: the source pod (an "Income"-shaped pod
# id) and the destination external account id. DST_ID stands for
# the Sequence id of Meg's Chase ••9804 account -- a TEST id for
# that account only, never for any other account of hers.
SRC_ID = "acct_test_income"
DST_ID = "acct_test_chase_9804"
ROOT = pathlib.Path(__file__).resolve().parent.parent
PLATFORM_BASE = "https://api.getsequence.io/platform/v1"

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


def accounts_payload(settled=100_000, seq="2026-12-31T08:54:51.298Z",
                     account_id=ACCOUNT_ID, available=None,
                     name="Meg", account_type="EXTERNAL_ACCOUNT",
                     institution="Chase"):
    """One account spec for the fake, shaped after Meg's real
    Platform accounts (names/types only; test ids, test stamps).
    The fake renders it as a list summary plus a balance-bearing
    detail, exactly like the Platform API. A spec without
    "settled" renders a null balance (balance data unavailable)."""
    spec = {"id": account_id, "name": name, "type": account_type,
            "institutionName": institution, "updatedAt": seq}
    if settled is not None:
        spec["settled"] = settled
        spec["available"] = settled if available is None else available
    return [spec]


def _summary(spec):
    return {"id": spec["id"], "name": spec["name"],
            "type": spec["type"], "description": None,
            "externalAccountType":
                "DEPOSITORY" if spec["type"] == "EXTERNAL_ACCOUNT"
                else None,
            "beneficiaryName": "TEST USER",
            "institutionName": spec["institutionName"],
            "canBeSource": True, "canBeDestination": True,
            "backupSourceApproval": None,
            "backupSourceCapInCents": None, "oneTimeRecipient": False,
            "linkedAccount": None,
            "createdAt": "2026-12-31T08:54:36.032Z",
            "updatedAt": spec["updatedAt"], "deletedAt": None}


def _detail(spec):
    acct = _summary(spec)
    if "settled" in spec:
        acct["balance"] = {
            "balanceInCents": spec["settled"],
            "availableBalanceInCents": spec["available"],
            "holdInCents": spec["settled"] - spec["available"],
            "balanceLastUpdatedAt": spec["updatedAt"],
            "error": None}
    else:
        acct["balance"] = None
    acct["routingNumber"] = None
    acct["bankAccountNumber"] = None
    acct["savingsTargetInCents"] = None
    return acct


def _envelope(data):
    return {"data": data, "requestId": "req_test_1"}


def _page(items):
    return {"items": items,
            "pagination": {"page": 1, "pageSize": 10,
                           "hasNextPage": False}}


# Meg's real rule NAMES with test ids (fixtures only).
RULES_PAYLOAD = [
    {"id": "rule_test_0001", "name": "Chase Account Saving",
     "description": "Income -> Chase account pod, 100%",
     "status": "ENABLED", "isSupported": True,
     "createdAt": "2026-12-31T08:52:00.000Z",
     "updatedAt": "2026-12-31T08:52:00.000Z", "deletedAt": None},
    {"id": RULE_ID_2, "name": "Income Allocation",
     "description": "Meg -> Income, 100%",
     "status": "ENABLED", "isSupported": True,
     "createdAt": "2026-12-31T08:52:00.000Z",
     "updatedAt": "2026-12-31T08:52:00.000Z", "deletedAt": None}]


class FakeSequenceTransport:
    """Mock Sequence Platform API responses. POSTs are the rule
    trigger (202 envelope with data.executionId) and the direct
    transfer create (envelope with the transfer object); GETs serve
    the account list (summaries), per-account detail (with
    balance), per-account history, and the rules list -- the
    verified Platform shapes. trigger_http / transfer_http force an
    HTTP error status on the respective write; raise_on_* simulate
    a network failure."""

    def __init__(self, trigger_status="IN_PROGRESS", trigger_http=None,
                 raise_on_trigger=None, malformed_trigger=False,
                 transfer_status="PENDING", transfer_http=None,
                 raise_on_transfer=None, malformed_transfer=False,
                 accounts=None, rules=None):
        self.calls = []  # (method, url, body_bytes, headers)
        self.trigger_status = trigger_status
        self.trigger_http = trigger_http
        self.raise_on_trigger = raise_on_trigger
        self.malformed_trigger = malformed_trigger
        self.transfer_status = transfer_status
        self.transfer_http = transfer_http
        self.raise_on_transfer = raise_on_transfer
        self.malformed_transfer = malformed_transfer
        self.accounts = accounts if accounts is not None \
            else accounts_payload()
        self.rules = rules if rules is not None else RULES_PAYLOAD

    def __call__(self, method, url, body, headers, timeout):
        self.calls.append((method, url, body, headers))
        if method == "POST" and url.endswith("/transfers"):
            if self.raise_on_transfer is not None:
                raise self.raise_on_transfer
            if self.transfer_http is not None:
                return self.transfer_http, json.dumps(
                    {"error": {"code": "test_error",
                               "message": "test rejection"}})
            if self.malformed_transfer:
                return 201, json.dumps({"unexpected": True})
            parsed = json.loads(body) if body else {}
            return 201, json.dumps(_envelope(
                {"id": TRANSFER_ID, "status": self.transfer_status,
                 "sourceAccountId": parsed.get("sourceAccountId"),
                 "destinationAccountId":
                     parsed.get("destinationAccountId"),
                 "amountInCents": parsed.get("amountInCents")}))
        if method == "POST":
            if self.raise_on_trigger is not None:
                raise self.raise_on_trigger
            if self.trigger_http is not None:
                return self.trigger_http, json.dumps(
                    {"error": {"code": "test_error",
                               "message": "test rejection"}})
            if self.malformed_trigger:
                return 202, json.dumps({"unexpected": True})
            return 202, json.dumps(_envelope(
                {"executionId": RUN_ID, "status": self.trigger_status,
                 "holdReason": None}))
        if url.endswith("/rules"):
            return 200, json.dumps(_envelope(_page(self.rules)))
        if url.endswith("/history"):
            return 200, json.dumps(_envelope(_page(
                [{"id": "txn_test_1", "amount_cents": 500}])))
        if url.endswith("/accounts"):
            return 200, json.dumps(_envelope(
                _page([_summary(s) for s in self.accounts])))
        # GET /accounts/{id} -> balance-bearing detail.
        account_id = url.rsplit("/", 1)[-1]
        for spec in self.accounts:
            if spec["id"] == account_id:
                return 200, json.dumps(_envelope(_detail(spec)))
        return 404, json.dumps(
            {"error": {"code": "not_found", "message": "no account"}})

    def posts(self):
        return [c for c in self.calls if c[0] == "POST"]

    def triggers(self):
        return [c for c in self.posts() if "/trigger" in c[1]]

    def transfers(self):
        return [c for c in self.posts() if c[1].endswith("/transfers")]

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
                sequence_base_url=PLATFORM_BASE,
                sequence_api_key="test-api-key",
                sequence_rule_id="rule_test_0001",
                sequence_destination_label="Chase ••9804 (TEST)")
    base.update(over)
    return Config(**base)


def seq_service(cfg, transport, audit_store=None):
    return SequenceRuleService(
        cfg, client=SequenceClient(cfg, transport=transport),
        audit_store=audit_store)


def xfer_cfg(**over):
    """Config for the DIRECT TRANSFER path: gates on, base + key
    set, NO rule id, and both transfer account ids configured."""
    base = dict(sequence_enabled=True, sequence_push_enabled=True,
                sequence_base_url=PLATFORM_BASE,
                sequence_api_key="test-api-key",
                sequence_rule_id="",
                sequence_source_account_id=SRC_ID,
                sequence_destination_account_id=DST_ID,
                sequence_destination_label="Chase ••9804 (TEST)")
    base.update(over)
    return Config(**base)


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

    def test_transfer_fields_default_blank_no_default_destination(self):
        # The destination account id has NO default: an unconfigured
        # host must read as "not configured", never as some other
        # account silently standing in as the destination.
        cfg = Config()
        self.assertEqual(cfg.sequence_source_account_id, "")
        self.assertEqual(cfg.sequence_destination_account_id, "")
        self.assertFalse(cfg.sequence_simulation)
        self.assertFalse(sequence_transfer_configured(cfg))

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
                         "https://api.getsequence.io/platform/v1")
        self.assertTrue(sequence_configured(cfg))

    def test_from_env_transfer_path_and_simulation(self):
        env = {"SEQUENCE_ENABLED": "true",
               "SEQUENCE_PUSH_ENABLED": "true",
               "SEQUENCE_API_KEY": "test-api-key",
               "SEQUENCE_SOURCE_ACCOUNT_ID": SRC_ID,
               "SEQUENCE_DESTINATION_ACCOUNT_ID": DST_ID,
               "SEQUENCE_SIMULATION": "true"}
        with patch.dict(os.environ, env, clear=False):
            cfg = Config.from_env()
        self.assertEqual(cfg.sequence_rule_id, "")
        self.assertEqual(cfg.sequence_source_account_id, SRC_ID)
        self.assertEqual(cfg.sequence_destination_account_id, DST_ID)
        self.assertTrue(cfg.sequence_simulation)
        # No rule id, yet the rail is configured -- through the
        # transfer path alone.
        self.assertTrue(sequence_transfer_configured(cfg))
        self.assertTrue(sequence_configured(cfg))

    def test_transfer_configured_needs_both_account_ids(self):
        self.assertTrue(sequence_transfer_configured(xfer_cfg()))
        self.assertFalse(sequence_transfer_configured(
            xfer_cfg(sequence_destination_account_id="")))
        self.assertFalse(sequence_transfer_configured(
            xfer_cfg(sequence_source_account_id="")))
        self.assertFalse(sequence_configured(
            xfer_cfg(sequence_destination_account_id="")))

    def test_health_reports_the_gates(self):
        app = (ROOT / "app.py").read_text()
        self.assertIn('"sequence_enabled"', app)
        self.assertIn('"sequence_configured"', app)
        self.assertIn('"sequence_mirror_enabled"', app)
        self.assertIn('"sequence_simulation"', app)

    def test_no_other_chase_account_stands_in_as_destination(self):
        # Guard: the Sequence package and the config must never
        # carry the digits of Meg's OTHER linked Chase account --
        # the ••9804 destination is configured by id, by the host,
        # and nothing in code may substitute a different account.
        files = list((ROOT / "injector" / "sequence").glob("*.py"))
        files.append(ROOT / "injector" / "config.py")
        self.assertTrue(files)
        for f in files:
            self.assertNotIn("3894", f.read_text(), f.name)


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
        self.assertEqual(rec["sequence_status"], "IN_PROGRESS")
        self.assertEqual(rec["run_id"], RUN_ID)
        self.assertEqual(rec["destination_label"], "Chase ••9804 (TEST)")
        self.assertEqual(len(transport.posts()), 1)
        method, url, body, headers = transport.posts()[0]
        self.assertEqual(
            url, "https://api.getsequence.io/platform/v1/rules/"
                 "rule_test_0001/trigger")
        self.assertEqual(headers["Authorization"], "Bearer test-api-key")
        # The spec caps Idempotency-Key at 36 chars; the header is
        # the derived leg key truncated to that cap (still a stable
        # function of the master key).
        self.assertEqual(headers["Idempotency-Key"],
                         derive_key(MASTER, "sequence-rule-trigger")[:36])
        self.assertLessEqual(len(headers["Idempotency-Key"]), 36)
        parsed = json.loads(body)
        # The Platform TriggerRuleRequest carries ONLY the amount,
        # as executeAmount. The destination lives inside the rule;
        # no label, no metadata, and never bank details, anywhere
        # in the body, at any depth.
        self.assertEqual(parsed, {"executeAmount": 2500})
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
            trigger_status="EXECUTED"))
        rec = svc.trigger_push({"idempotency_key": MASTER,
                                "amount_cents": 100})
        self.assertEqual(rec["state"], "SUCCEEDED")
        for status in ("FAILED", "APPROVAL_DENIED"):
            svc2 = seq_service(seq_cfg(), FakeSequenceTransport(
                trigger_status=status))
            rec2 = svc2.trigger_push({"idempotency_key": MASTER,
                                      "amount_cents": 100})
            self.assertEqual(rec2["state"], "FAILED", status)
        # PARTIAL moved some money and failed some: never a clean
        # FAILED -- it stays PENDING for manual review.
        svc3 = seq_service(seq_cfg(), FakeSequenceTransport(
            trigger_status="PARTIAL"))
        rec3 = svc3.trigger_push({"idempotency_key": MASTER,
                                  "amount_cents": 100})
        self.assertEqual(rec3["state"], "PENDING")

    def test_status_mapping(self):
        # The Platform RuleExecutionStatus enum.
        self.assertEqual(map_status("EXECUTED"), "SUCCEEDED")
        for s in ("FAILED", "APPROVAL_DENIED"):
            self.assertEqual(map_status(s), "FAILED", s)
        for s in ("PARTIAL", "IN_PROGRESS", "ON_HOLD",
                  "APPROVAL_PENDING", "", None):
            self.assertEqual(map_status(s), "PENDING", s)
        # Legacy words still map as before.
        for s in ("succeeded", "success", "completed", "complete",
                  "executed", "transferred", "settled"):
            self.assertEqual(map_status(s), "SUCCEEDED", s)
        for s in ("failed", "failure", "error", "rejected",
                  "cancelled", "canceled", "declined"):
            self.assertEqual(map_status(s), "FAILED", s)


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


class SequenceTransferTests(SocketGuard):
    def test_transfer_payload_shape_and_record(self):
        transport = FakeSequenceTransport()
        store = InMemoryStore()
        svc = seq_service(xfer_cfg(), transport, audit_store=store)
        rec = svc.push({"idempotency_key": MASTER, "amount_cents": 2500})
        self.assertEqual(rec["mode"], "transfer")
        self.assertEqual(rec["state"], "PENDING")
        self.assertEqual(rec["sequence_status"], "PENDING")
        self.assertEqual(rec["run_id"], TRANSFER_ID)
        self.assertEqual(rec["source_account_id"], SRC_ID)
        self.assertEqual(rec["destination_account_id"], DST_ID)
        self.assertFalse(rec["simulation"])
        self.assertEqual(rec["destination_label"], "Chase ••9804 (TEST)")
        self.assertEqual(len(transport.posts()), 1)
        self.assertEqual(transport.triggers(), [])
        method, url, body, headers = transport.transfers()[0]
        self.assertEqual(url, PLATFORM_BASE + "/transfers")
        self.assertEqual(headers["Authorization"], "Bearer test-api-key")
        # Same derived-key discipline as the trigger: the leg key
        # for the transfer leg, capped at the spec's 36 chars.
        self.assertEqual(headers["Idempotency-Key"],
                         derive_key(MASTER, "sequence-transfer")[:36])
        self.assertLessEqual(len(headers["Idempotency-Key"]), 36)
        parsed = json.loads(body)
        # The CreateTransferRequest body: exactly the configured
        # source id, the configured destination id, and the amount.
        # No ACH description label, no metadata, and never bank
        # details, anywhere in the body, at any depth.
        self.assertEqual(parsed, {"sourceAccountId": SRC_ID,
                                  "destinationAccountId": DST_ID,
                                  "amountInCents": 2500})
        self.assertFalse(all_keys(parsed) & BANK_FIELD_NAMES)
        self.assertIn("sequence_transfer_created",
                      [a["event"] for a in store.audits])

    def test_transfer_terminal_status_mapping(self):
        self.assertEqual(map_transfer_status("COMPLETED"), "SUCCEEDED")
        for s in ("complete", "succeeded", "executed", "settled",
                  "transferred", "paid", "processed"):
            self.assertEqual(map_transfer_status(s), "SUCCEEDED", s)
        for s in ("FAILED", "failed", "rejected", "cancelled",
                  "returned", "reversed", "approval_denied"):
            self.assertEqual(map_transfer_status(s), "FAILED", s)
        for s in ("PENDING", "IN_PROGRESS", "ON_HOLD", "", None):
            self.assertEqual(map_transfer_status(s), "PENDING", s)

    def test_transfer_synchronous_terminal_states(self):
        svc = seq_service(xfer_cfg(), FakeSequenceTransport(
            transfer_status="COMPLETED"))
        rec = svc.push({"idempotency_key": MASTER, "amount_cents": 100})
        self.assertEqual(rec["state"], "SUCCEEDED")
        svc2 = seq_service(xfer_cfg(), FakeSequenceTransport(
            transfer_status="FAILED"))
        rec2 = svc2.push({"idempotency_key": MASTER, "amount_cents": 100})
        self.assertEqual(rec2["state"], "FAILED")

    def test_transfer_replay_returns_original_no_second_call(self):
        transport = FakeSequenceTransport()
        svc = seq_service(xfer_cfg(), transport)
        first = svc.push({"idempotency_key": MASTER, "amount_cents": 2500})
        again = svc.push({"idempotency_key": MASTER, "amount_cents": 2500})
        self.assertEqual(again["run_id"], first["run_id"])
        self.assertEqual(len(transport.transfers()), 1)
        with self.assertRaises(Refusal) as c:
            svc.push({"idempotency_key": MASTER, "amount_cents": 2501})
        self.assertEqual(c.exception.status, 409)
        self.assertEqual(len(transport.transfers()), 1)

    def test_transfer_missing_account_ids_refused_zero_http(self):
        for over in (dict(sequence_destination_account_id=""),
                     dict(sequence_source_account_id="")):
            transport = FakeSequenceTransport()
            svc = seq_service(xfer_cfg(**over), transport)
            with self.assertRaises(Refusal) as c:
                svc.push({"idempotency_key": MASTER,
                          "amount_cents": 2500})
            self.assertEqual(c.exception.code, "sequence_not_configured")
            self.assertEqual(transport.calls, [])

    def test_push_with_no_path_configured_refused_zero_http(self):
        transport = FakeSequenceTransport()
        cfg = Config(sequence_enabled=True, sequence_push_enabled=True,
                     sequence_base_url=PLATFORM_BASE,
                     sequence_api_key="test-api-key")
        svc = seq_service(cfg, transport)
        with self.assertRaises(Refusal) as c:
            svc.push({"idempotency_key": MASTER, "amount_cents": 2500})
        self.assertEqual(c.exception.code, "sequence_not_configured")
        self.assertEqual(transport.calls, [])

    def test_transfer_below_api_minimum_refused_zero_http(self):
        transport = FakeSequenceTransport()
        svc = seq_service(xfer_cfg(), transport)
        with self.assertRaises(Refusal) as c:
            svc.push({"idempotency_key": MASTER, "amount_cents": 99})
        self.assertEqual(c.exception.code,
                         "sequence_transfer_below_minimum")
        self.assertEqual(transport.calls, [])
        # The floor itself is accepted.
        rec = svc.push({"idempotency_key": MASTER, "amount_cents": 100})
        self.assertEqual(rec["run_id"], TRANSFER_ID)
        self.assertEqual(len(transport.transfers()), 1)

    def test_rule_trigger_preferred_when_both_paths_configured(self):
        transport = FakeSequenceTransport()
        cfg = xfer_cfg(sequence_rule_id="rule_test_0001")
        svc = seq_service(cfg, transport)
        rec = svc.push({"idempotency_key": MASTER, "amount_cents": 2500})
        self.assertEqual(rec["mode"], "rule_trigger")
        self.assertEqual(rec["run_id"], RUN_ID)
        self.assertEqual(len(transport.triggers()), 1)
        self.assertEqual(transport.transfers(), [])

    def test_transfer_definite_rejection(self):
        svc = seq_service(xfer_cfg(),
                          FakeSequenceTransport(transfer_http=400))
        with self.assertRaises(ProviderDefinite):
            svc.push({"idempotency_key": MASTER, "amount_cents": 2500})

    def test_transfer_ambiguous_outcomes(self):
        for transport in (
                FakeSequenceTransport(transfer_http=409),
                FakeSequenceTransport(transfer_http=429),
                FakeSequenceTransport(transfer_http=500),
                FakeSequenceTransport(
                    raise_on_transfer=TimeoutError("boom")),
                FakeSequenceTransport(malformed_transfer=True)):
            svc = seq_service(xfer_cfg(), transport)
            with self.assertRaises(ProviderAmbiguous):
                svc.push({"idempotency_key": MASTER,
                          "amount_cents": 2500})

    def test_transfer_gates_off_refuse_zero_http(self):
        transport = FakeSequenceTransport()
        svc = seq_service(Config(), transport)  # gates off entirely
        with self.assertRaises(Refusal) as c:
            svc.push({"idempotency_key": MASTER, "amount_cents": 2500})
        self.assertEqual(c.exception.code, "sequence_disabled")
        self.assertEqual(transport.calls, [])


class SequenceSimulationTests(SocketGuard):
    def test_trigger_carries_simulation_flag_only_in_simulation_mode(self):
        transport = FakeSequenceTransport()
        svc = seq_service(seq_cfg(sequence_simulation=True), transport)
        rec = svc.trigger_push({"idempotency_key": MASTER,
                                "amount_cents": 2500})
        self.assertTrue(rec["simulation"])
        parsed = json.loads(transport.triggers()[0][2])
        self.assertEqual(parsed, {"executeAmount": 2500,
                                  "simulation": True})
        # And with the flag off (the default) the body is exactly
        # the amount, as before -- asserted again here so the two
        # modes can never blur.
        transport2 = FakeSequenceTransport()
        svc2 = seq_service(seq_cfg(), transport2)
        rec2 = svc2.trigger_push({"idempotency_key": MASTER,
                                  "amount_cents": 2500})
        self.assertFalse(rec2["simulation"])
        self.assertEqual(json.loads(transport2.triggers()[0][2]),
                         {"executeAmount": 2500})

    def test_transfer_carries_simulation_flag(self):
        transport = FakeSequenceTransport()
        svc = seq_service(xfer_cfg(sequence_simulation=True), transport)
        rec = svc.push({"idempotency_key": MASTER, "amount_cents": 2500})
        self.assertTrue(rec["simulation"])
        parsed = json.loads(transport.transfers()[0][2])
        self.assertEqual(parsed, {"sourceAccountId": SRC_ID,
                                  "destinationAccountId": DST_ID,
                                  "amountInCents": 2500,
                                  "simulation": True})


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


class SequenceTransferOrchestratorTests(SocketGuard):
    """The orchestrator's settled push carried by the DIRECT
    TRANSFER path: same settled-balance discipline, same failure
    semantics as the rule-trigger path."""

    def test_orchestrator_transfer_push_within_balance(self):
        transport = FakeSequenceTransport(transfer_status="COMPLETED")
        adapter = SequenceRailAdapter(seq_service(xfer_cfg(), transport))
        orch, led = settled_orchestrator(adapter)
        r = orch.execute_settled_push(master_key="seq-xfer-key-001",
                                      amount_cents=40_000, rail="sequence")
        self.assertEqual(r["state"], "PUSHED")
        self.assertEqual(r["provider_transaction_id"], TRANSFER_ID)
        self.assertEqual(len(transport.transfers()), 1)
        self.assertEqual(transport.triggers(), [])
        self.assertEqual(led.balance("blaze_pool"), 60_000)
        again = orch.execute_settled_push(master_key="seq-xfer-key-001",
                                          amount_cents=40_000,
                                          rail="sequence")
        self.assertEqual(again["pushed_entry_id"], r["pushed_entry_id"])
        self.assertEqual(len(transport.transfers()), 1)

    def test_orchestrator_transfer_beyond_settled_balance_refused(self):
        transport = FakeSequenceTransport()
        adapter = SequenceRailAdapter(seq_service(xfer_cfg(), transport))
        orch, led = settled_orchestrator(adapter, amount=500)
        with self.assertRaises(Refusal) as c:
            orch.execute_settled_push(master_key="seq-xfer-key-002",
                                      amount_cents=501, rail="sequence")
        self.assertEqual(c.exception.code, "insufficient_settled_balance")
        self.assertEqual(transport.calls, [])  # zero HTTP calls
        self.assertEqual(led.balance("blaze_pool"), 500)

    def test_orchestrator_transfer_gate_off_refused_no_http(self):
        transport = FakeSequenceTransport()
        adapter = SequenceRailAdapter(seq_service(Config(), transport))
        orch, led = settled_orchestrator(adapter)
        with self.assertRaises(Refusal) as c:
            orch.execute_settled_push(master_key="seq-xfer-key-003",
                                      amount_cents=10_000, rail="sequence")
        self.assertEqual(c.exception.code, "sequence_disabled")
        self.assertEqual(transport.calls, [])
        self.assertEqual(led.balance("blaze_pool"), 100_000)

    def test_orchestrator_transfer_definite_failure_posts_nothing(self):
        transport = FakeSequenceTransport(transfer_http=400)
        adapter = SequenceRailAdapter(seq_service(xfer_cfg(), transport))
        orch, led = settled_orchestrator(adapter)
        r = orch.execute_settled_push(master_key="seq-xfer-key-004",
                                      amount_cents=10_000, rail="sequence")
        self.assertEqual(r["state"], "FAILED")
        self.assertEqual(led.balance("blaze_pool"), 100_000)
        self.assertEqual(led.entries("seq-xfer-key-004"), [])

    def test_orchestrator_transfer_sync_failed_status_lands_failed(self):
        transport = FakeSequenceTransport(transfer_status="FAILED")
        adapter = SequenceRailAdapter(seq_service(xfer_cfg(), transport))
        orch, led = settled_orchestrator(adapter)
        r = orch.execute_settled_push(master_key="seq-xfer-key-005",
                                      amount_cents=10_000, rail="sequence")
        self.assertEqual(r["state"], "FAILED")
        self.assertEqual(led.balance("blaze_pool"), 100_000)

    def test_orchestrator_transfer_ambiguous_unknown_never_resent(self):
        transport = FakeSequenceTransport(
            raise_on_transfer=TimeoutError("boom"))
        adapter = SequenceRailAdapter(seq_service(xfer_cfg(), transport))
        orch, led = settled_orchestrator(adapter)
        r = orch.execute_settled_push(master_key="seq-xfer-key-006",
                                      amount_cents=10_000, rail="sequence")
        self.assertEqual((r["state"], r["unknown_stage"]),
                         ("UNKNOWN", "push"))
        again = orch.execute_settled_push(master_key="seq-xfer-key-006",
                                          amount_cents=10_000,
                                          rail="sequence")
        self.assertEqual(again["state"], "UNKNOWN")
        self.assertEqual(len(transport.transfers()), 1)  # never resent


class SequenceRouterTests(SocketGuard):
    def test_default_rail_order_unchanged_sequence_last(self):
        self.assertEqual(DEFAULT_RAIL_ORDER,
                         ("straddle", "moov", "plaid", "hyperswitch",
                          "nacha"))
        table = push_rail_readiness(Config())
        self.assertEqual([r["rail"] for r in table],
                         ["straddle", "moov", "plaid", "hyperswitch",
                          "nacha", "sequence", "lithic"])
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

    def test_router_readiness_ready_in_transfer_mode(self):
        table = {r["rail"]: r for r in push_rail_readiness(xfer_cfg())}
        self.assertTrue(table["sequence"]["ready"])

    def test_router_push_via_sequence_transfer(self):
        transport = FakeSequenceTransport(transfer_status="COMPLETED")
        cfg = replace(xfer_cfg(), per_transfer_cap_cents=100_000)
        router = build_push_router(
            cfg, sequence_service=seq_service(cfg, transport))
        out = router.push(amount_cents=2500, idempotency_key=MASTER)
        self.assertEqual(out["rail"], "sequence")
        self.assertEqual(out["method"], "ach")
        self.assertEqual(out["provider_transaction_id"], TRANSFER_ID)
        self.assertEqual(len(transport.transfers()), 1)
        self.assertEqual(transport.triggers(), [])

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
                sequence_base_url=PLATFORM_BASE,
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
                         f"sequence-mirror:{ACCOUNT_ID}:2026-12-31T08:54:51.298Z")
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
        # The Platform detail for this account carries a null
        # balance (balance data unavailable): no integer settled
        # balance exists to mirror, so the sync refuses.
        transport = FakeSequenceTransport(
            accounts=accounts_payload(settled=None))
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


class SequencePlatformReadTests(SocketGuard):
    """The verified Platform read shapes: account summaries carry
    no balance, the balance lives on the per-account detail, and
    the rules list parses into validated summaries. Fixtures use
    Meg's real account/rule NAMES and types with test ids only."""

    def _reader(self, transport):
        cfg = mirror_cfg()
        return SequenceAccountReader(
            cfg, client=SequenceClient(cfg, transport=transport))

    def test_rules_list_parsing(self):
        transport = FakeSequenceTransport()
        rules = self._reader(transport).list_rules()
        self.assertEqual([r["name"] for r in rules],
                         ["Chase Account Saving", "Income Allocation"])
        self.assertTrue(all(r["status"] == "ENABLED" for r in rules))
        self.assertTrue(all(r["is_supported"] for r in rules))
        self.assertEqual(rules[0]["rule_id"], "rule_test_0001")
        # A read-only GET, nothing else.
        self.assertEqual(len(transport.calls), 1)
        self.assertEqual(transport.calls[0][0], "GET")
        self.assertTrue(transport.calls[0][1].endswith("/rules"))

    def test_account_snapshots_parse_platform_balance(self):
        specs = accounts_payload(
            settled=25_000, available=20_000,
            seq="2026-12-31T08:51:47.867Z", account_id="acct_test_income",
            name="Income", account_type="INCOME_SOURCE",
            institution="Thread Bank")
        specs += accounts_payload(
            settled=100_000, seq="2026-12-31T08:54:51.298Z")
        transport = FakeSequenceTransport(accounts=specs)
        accounts = self._reader(transport).list_accounts()
        self.assertEqual(len(accounts), 2)
        income, meg = accounts
        # settled = balanceInCents; available keeps its own value
        # (balanceInCents == available + hold on the Platform).
        self.assertEqual(income["settled_cents"], 25_000)
        self.assertEqual(income["available_cents"], 20_000)
        self.assertEqual(income["account_type"], "INCOME_SOURCE")
        self.assertEqual(income["institution_name"], "Thread Bank")
        self.assertEqual(income["snapshot_seq"],
                         "2026-12-31T08:51:47.867Z")
        self.assertEqual(meg["label"], "Meg")
        self.assertEqual(meg["settled_cents"], 100_000)
        self.assertEqual(meg["available_cents"], 100_000)
        # One list GET + one detail GET per account; all reads.
        self.assertTrue(all(c[0] == "GET" for c in transport.calls))
        self.assertEqual(len(transport.calls), 3)

    def test_client_trigger_uses_platform_rule_path(self):
        # The client alone, no service: the write goes to the
        # Platform base + /rules/{id}/trigger and the execution id
        # comes out of the 202 envelope's data.
        transport = FakeSequenceTransport()
        client = SequenceClient(seq_cfg(), transport=transport)
        run = client.trigger_rule({"executeAmount": 500},
                                  idempotency_key="k" * 40)
        self.assertEqual(run["id"], RUN_ID)
        self.assertEqual(run["executionId"], RUN_ID)
        self.assertEqual(run["status"], "IN_PROGRESS")
        method, url, body, headers = transport.posts()[0]
        self.assertEqual(url, PLATFORM_BASE
                         + "/rules/rule_test_0001/trigger")
        self.assertEqual(headers["Idempotency-Key"], "k" * 36)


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
