"""Lithic rail + account mirror (default OFF): Blaze pushes one
ACH credit origination out of the program's OPERATING financial
account to the configured external bank account (Chase ••9804)
through Lithic's Payments API, and a strictly read-only mirror
records the OPERATING account's settled (available) balance in
the double-entry ledger as settlement evidence.

Covered here:
  - config gates default OFF (rail, push, mirror) and credential /
    token fields blank, with NO default for either account token;
  - from_env: LITHIC_BASE_URL defaults to the SANDBOX base and the
    key is read from the environment only;
  - gate-off refusals at every service entry point with zero HTTP
    calls;
  - the create payload shape on the documented Payments API
    (POST /payments, type "PAYMENT" -- the current docs' ACH credit
    type -- method ACH_NEXT_DAY, sec_code CCD, both accounts named
    by Lithic tokens, integer-cent amount, the derived
    Idempotency-Key header, and the payment body's own "token"
    field carrying the same derivation as a uuid, Lithic's
    documented idempotency token), with the API key sent as the
    RAW Authorization header value (no Bearer prefix);
  - idempotent replay returning the original record, and the 409
    hash mismatch on a same-key/different-amount repeat;
  - the Lithic -> codebase status mapping (SETTLED terminal
    success; DECLINED / EXPIRED / VOIDED / RETURNED / REVERSED and
    a DECLINED result terminal failure; PENDING otherwise) and
    the authoritative GET refresh path (final records are never
    re-queried);
  - failure semantics: definite 4xx -> ProviderDefinite, ambiguous
    outcomes (409 / 429 / 5xx / timeout / malformed) ->
    ProviderAmbiguous -> the orchestrator's UNKNOWN, never resent;
  - the external bank account enrollment calls at client level
    (MICRO_DEPOSIT verification, sandbox amounts 19/89);
  - the orchestrator's settled push through the adapter (within
    balance, beyond balance refused with zero HTTP, definite
    failure posts nothing, ambiguous lands UNKNOWN);
  - the adapter is push-only: pull() refuses unconditionally;
  - router registration: "lithic" is the SEVENTH rail, after
    "sequence" (DEFAULT_RAIL_ORDER unchanged), a definite failure
    on an earlier rail falls through to it, an ambiguous outcome
    stops before it fires;
  - the mirror: disabled by default; a settled snapshot posts the
    delta through Ledger.record_mirror_replenishment (debits ==
    credits, hash chain verifies) onto the Money Account, whose
    derived balance carries the mirrored settled position while
    blaze_pool grows exactly as with any rail's replenishment;
    only the AVAILABLE balance is booked (pending originations
    are not settlement evidence); re-syncing the same snapshot
    posts nothing new; a balance drop posts nothing ("diverged");
    a configured token naming a non-OPERATING account is refused;
    the mirror issues GET requests ONLY and never touches the
    payments endpoint.

All HTTP is a mocked transport. The api key and account tokens
are TEST values -- no real key, token, bank account or routing
number appears anywhere (the financial-account fixtures carry
Lithic-shaped program account numbers, which the reader never
reads, to prove exactly that).
"""
import json, os, pathlib, re, socket, unittest
from dataclasses import replace
from unittest.mock import patch

from injector.config import Config
from injector.core import derive_key
from injector.double_entry import Ledger, LedgerOrchestrator
from injector.errors import ProviderAmbiguous, ProviderDefinite, Refusal
from injector.hyperswitch import (HyperswitchClient,
                                  HyperswitchPayoutService)
from injector.lithic import (LithicAccountReader, LithicClient,
                             LithicMirrorSync, LithicPaymentService,
                             LithicRailAdapter, lithic_configured,
                             map_status, payment_token_for)
from injector.push_router import (DEFAULT_RAIL_ORDER, build_push_router,
                                  push_rail_readiness)
from injector.store import InMemoryStore

MASTER = "lithic-master-key-001"
OP_TOKEN = "fa_test_operating_0001"
RESERVE_TOKEN = "fa_test_reserve_0002"
EBA_TOKEN = "eba_test_chase_9804"
SANDBOX_BASE = "https://sandbox.lithic.com/v1"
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


def _payment(token, amount, status, result=None):
    if result is None:
        result = "DECLINED" if status == "DECLINED" else "APPROVED"
    return {"token": token, "category": "ACH", "status": status,
            "result": result,
            "method_attributes": {"sec_code": "CCD"},
            "financial_account_token": OP_TOKEN,
            "external_bank_account_token": EBA_TOKEN,
            "direction": "CREDIT", "source": "CUSTOMER",
            "method": "ACH_NEXT_DAY", "amount": amount,
            "settled_amount": amount if status == "SETTLED" else 0,
            "pending_amount": 0 if status == "SETTLED" else amount,
            "currency": "USD", "events": [],
            "descriptor": "1 Push and", "user_defined_id": None,
            "created": "2026-12-31T08:00:00Z",
            "updated": "2026-12-31T08:00:00Z"}


class FakeLithicTransport:
    """Mock Lithic API responses, shaped after the documented
    objects. POST /payments echoes the body's customer token as
    the transaction token (Lithic's documented behavior);
    payment_http / raise_on_create / malformed_create force write
    failures; get_status drives the GET read after creation."""

    def __init__(self, create_status="PENDING", get_status=None,
                 payment_http=None, raise_on_create=None,
                 malformed_create=False, available=100_000,
                 pending=0, total=None,
                 balance_seq="2026-12-31T08:54:51.298Z",
                 accounts=None):
        self.calls = []  # (method, url, body_bytes, headers)
        self.create_status = create_status
        self.get_status = get_status
        self.payment_http = payment_http
        self.raise_on_create = raise_on_create
        self.malformed_create = malformed_create
        self.payments = {}  # token -> payment object
        self.available = available
        self.pending = pending
        self.total = (available + pending) if total is None else total
        self.balance_seq = balance_seq
        self.accounts = accounts if accounts is not None else [
            {"token": OP_TOKEN, "type": "OPERATING", "status": "OPEN",
             "account_number": "19692645025634",
             "routing_number": "021115084"},
            {"token": RESERVE_TOKEN, "type": "RESERVE",
             "status": "OPEN", "account_number": "19692820433598",
             "routing_number": "021115084"}]

    def __call__(self, method, url, body, headers, timeout):
        self.calls.append((method, url, body, headers))
        path = url[len(SANDBOX_BASE):] if url.startswith(SANDBOX_BASE) \
            else url
        if method == "POST" and path == "/payments":
            if self.raise_on_create is not None:
                raise self.raise_on_create
            if self.payment_http is not None:
                return self.payment_http, json.dumps(
                    {"error": {"code": "test_error",
                               "message": "test rejection"}})
            if self.malformed_create:
                return 202, json.dumps({"unexpected": True})
            parsed = json.loads(body)
            payment = _payment(parsed["token"], parsed["amount"],
                               self.create_status)
            self.payments[payment["token"]] = payment
            return 202, json.dumps(payment)
        if method == "GET" and path.startswith("/payments/"):
            token = path.rsplit("/", 1)[-1]
            payment = self.payments.get(token)
            if payment is None:
                return 404, json.dumps(
                    {"error": {"message": "no payment"}})
            if self.get_status is not None:
                payment = _payment(token, payment["amount"],
                                   self.get_status)
            return 200, json.dumps(payment)
        if method == "POST" and path == "/external_bank_accounts":
            return 200, json.dumps(
                {"token": EBA_TOKEN, "type": "CHECKING",
                 "verification_method": "MICRO_DEPOSIT",
                 "owner_type": "BUSINESS", "state": "ENABLED",
                 "verification_state": "PENDING",
                 "routing_number": "021000021", "last_four": "6789",
                 "currency": "USD", "country": "US"})
        if method == "POST" and path.endswith("/micro_deposits"):
            return 200, json.dumps(
                {"token": EBA_TOKEN, "type": "CHECKING",
                 "verification_method": "MICRO_DEPOSIT",
                 "owner_type": "BUSINESS", "state": "ENABLED",
                 "verification_state": "ENABLED",
                 "routing_number": "021000021", "last_four": "6789",
                 "currency": "USD", "country": "US"})
        if method == "GET" and path == "/financial_accounts":
            return 200, json.dumps({"data": self.accounts,
                                    "has_more": False})
        if method == "GET" and path.endswith("/balances"):
            token = path.split("/")[2]
            acct = next((a for a in self.accounts
                         if a["token"] == token), None)
            if acct is None:
                return 404, json.dumps(
                    {"error": {"message": "no account"}})
            return 200, json.dumps({"data": [{
                "available_amount": self.available,
                "pending_amount": self.pending,
                "total_amount": self.total,
                "currency": "USD",
                "financial_account_token": token,
                "financial_account_type": acct["type"],
                "created": "2026-12-31T08:00:00.000Z",
                "updated": self.balance_seq,
                "last_transaction_token": "txn_test_1",
                "last_transaction_event_token": "evt_test_1"}],
                "has_more": False})
        return 404, json.dumps({"error": {"message": "no route"}})

    def posts(self):
        return [c for c in self.calls if c[0] == "POST"]

    def payment_posts(self):
        return [c for c in self.posts()
                if c[1].endswith("/payments")]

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


def lithic_cfg(**over):
    base = dict(lithic_enabled=True, lithic_push_enabled=True,
                lithic_base_url=SANDBOX_BASE,
                lithic_api_key="test-api-key",
                lithic_operating_account_token=OP_TOKEN,
                lithic_external_bank_account_token=EBA_TOKEN,
                lithic_destination_label="Chase ••9804 (TEST)")
    base.update(over)
    return Config(**base)


def lithic_service(cfg, transport, audit_store=None):
    return LithicPaymentService(
        cfg, client=LithicClient(cfg, transport=transport),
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


class LithicConfigTests(SocketGuard):
    def test_gates_default_off_and_fields_blank(self):
        cfg = Config()
        self.assertFalse(cfg.lithic_enabled)
        self.assertFalse(cfg.lithic_push_enabled)
        self.assertFalse(cfg.lithic_mirror_enabled)
        self.assertEqual(cfg.lithic_base_url, "")
        self.assertEqual(cfg.lithic_api_key, "")
        # NO default for either account token: an unconfigured host
        # must read as "not configured", never as some other
        # account silently standing in.
        self.assertEqual(cfg.lithic_operating_account_token, "")
        self.assertEqual(cfg.lithic_external_bank_account_token, "")
        self.assertFalse(lithic_configured(cfg))

    def test_from_env_defaults_to_sandbox_base(self):
        env = {"LITHIC_ENABLED": "true",
               "LITHIC_PUSH_ENABLED": "true",
               "LITHIC_API_KEY": "test-api-key",
               "LITHIC_OPERATING_ACCOUNT_TOKEN": OP_TOKEN,
               "LITHIC_EXTERNAL_BANK_ACCOUNT_TOKEN": EBA_TOKEN}
        with patch.dict(os.environ, env, clear=False):
            cfg = Config.from_env()
        self.assertTrue(cfg.lithic_enabled)
        self.assertTrue(cfg.lithic_push_enabled)
        self.assertEqual(cfg.lithic_base_url,
                         "https://sandbox.lithic.com/v1")
        self.assertEqual(cfg.lithic_api_key, "test-api-key")
        self.assertEqual(cfg.lithic_operating_account_token, OP_TOKEN)
        self.assertEqual(cfg.lithic_external_bank_account_token, EBA_TOKEN)
        self.assertTrue(lithic_configured(cfg))

    def test_from_env_production_base_override(self):
        env = {"LITHIC_BASE_URL": "https://api.lithic.com/v1"}
        with patch.dict(os.environ, env, clear=False):
            cfg = Config.from_env()
        self.assertEqual(cfg.lithic_base_url,
                         "https://api.lithic.com/v1")

    def test_configured_needs_every_piece(self):
        self.assertTrue(lithic_configured(lithic_cfg()))
        for over in (dict(lithic_base_url=""),
                     dict(lithic_api_key=""),
                     dict(lithic_operating_account_token=""),
                     dict(lithic_external_bank_account_token="")):
            self.assertFalse(lithic_configured(lithic_cfg(**over)), over)

    def test_health_reports_the_gates(self):
        app = (ROOT / "app.py").read_text()
        self.assertIn('"lithic_enabled"', app)
        self.assertIn('"lithic_push_enabled"', app)
        self.assertIn('"lithic_configured"', app)
        self.assertIn('"lithic_mirror_enabled"', app)


class LithicGateTests(SocketGuard):
    def test_entry_points_refuse_with_gates_off_zero_http(self):
        transport = FakeLithicTransport()
        svc = lithic_service(Config(), transport)  # gates off
        for call in (lambda: svc.push({"idempotency_key": MASTER,
                                       "amount_cents": 100}),
                     lambda: svc.get(MASTER),
                     lambda: svc.refresh_status(MASTER)):
            with self.assertRaises(Refusal) as c:
                call()
            self.assertEqual(c.exception.code, "lithic_disabled")
        self.assertEqual(transport.calls, [])  # zero HTTP calls

    def test_push_gate_off_refuses_before_http(self):
        transport = FakeLithicTransport()
        svc = lithic_service(lithic_cfg(lithic_push_enabled=False),
                             transport)
        with self.assertRaises(Refusal) as c:
            svc.push({"idempotency_key": MASTER, "amount_cents": 100})
        self.assertEqual(c.exception.code, "lithic_push_disabled")
        self.assertEqual(transport.calls, [])

    def test_unconfigured_refuses_before_http(self):
        for over in (dict(lithic_external_bank_account_token=""),
                     dict(lithic_operating_account_token=""),
                     dict(lithic_api_key="")):
            transport = FakeLithicTransport()
            svc = lithic_service(lithic_cfg(**over), transport)
            with self.assertRaises(Refusal) as c:
                svc.push({"idempotency_key": MASTER,
                          "amount_cents": 100})
            self.assertEqual(c.exception.code, "lithic_not_configured")
            self.assertEqual(transport.calls, [])


class LithicPushTests(SocketGuard):
    def test_push_payload_shape_and_record(self):
        transport = FakeLithicTransport()
        store = InMemoryStore()
        svc = lithic_service(lithic_cfg(), transport, audit_store=store)
        rec = svc.push({"idempotency_key": MASTER, "amount_cents": 2500})
        self.assertEqual(rec["state"], "PENDING")
        self.assertEqual(rec["lithic_status"], "PENDING")
        self.assertEqual(rec["payment_id"], payment_token_for(MASTER))
        self.assertEqual(rec["destination_label"], "Chase ••9804 (TEST)")
        self.assertEqual(len(transport.payment_posts()), 1)
        method, url, body, headers = transport.payment_posts()[0]
        self.assertEqual(url, SANDBOX_BASE + "/payments")
        # Lithic auth: the key is the RAW Authorization value --
        # no Bearer prefix, no Basic encoding.
        self.assertEqual(headers["Authorization"], "test-api-key")
        self.assertEqual(headers["Idempotency-Key"],
                         derive_key(MASTER, "lithic-payment"))
        parsed = json.loads(body)
        # The Create Payment body: the current docs' ACH credit
        # type, the docs' worked-example method + sec_code, both
        # accounts as Lithic tokens, the integer-cent amount, and
        # the derived uuid as Lithic's own idempotency token. No
        # bank-detail field anywhere, at any depth.
        self.assertEqual(parsed, {
            "type": "PAYMENT",
            "method": "ACH_NEXT_DAY",
            "method_attributes": {"sec_code": "CCD"},
            "financial_account_token": OP_TOKEN,
            "external_bank_account_token": EBA_TOKEN,
            "amount": 2500,
            "memo": "1 Push and Go payout",
            "token": payment_token_for(MASTER)})
        self.assertFalse(all_keys(parsed) & BANK_FIELD_NAMES)
        self.assertIn("lithic_payment_created",
                      [a["event"] for a in store.audits])

    def test_payment_token_is_the_derived_key_as_uuid(self):
        token = payment_token_for(MASTER)
        self.assertIsNotNone(re.fullmatch(
            r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-"
            r"[0-9a-f]{12}", token))
        self.assertEqual(token.replace("-", ""),
                         derive_key(MASTER, "lithic-payment")[:32])
        self.assertEqual(token, payment_token_for(MASTER))
        self.assertNotEqual(token, payment_token_for("other-master"))

    def test_push_replay_returns_original_no_second_call(self):
        transport = FakeLithicTransport()
        svc = lithic_service(lithic_cfg(), transport)
        first = svc.push({"idempotency_key": MASTER,
                          "amount_cents": 2500})
        again = svc.push({"idempotency_key": MASTER,
                          "amount_cents": 2500})
        self.assertEqual(again["payment_id"], first["payment_id"])
        self.assertEqual(len(transport.payment_posts()), 1)
        with self.assertRaises(Refusal) as c:
            svc.push({"idempotency_key": MASTER, "amount_cents": 2501})
        self.assertEqual(c.exception.status, 409)
        self.assertEqual(len(transport.payment_posts()), 1)

    def test_status_mapping(self):
        self.assertEqual(map_status("SETTLED"), "SUCCEEDED")
        for s in ("DECLINED", "EXPIRED", "VOIDED", "RETURNED",
                  "REVERSED"):
            self.assertEqual(map_status(s), "FAILED", s)
        self.assertEqual(map_status("PENDING"), "PENDING")
        self.assertEqual(map_status(""), "PENDING")
        self.assertEqual(map_status(None), "PENDING")
        # A DECLINED result is a definite failure even if a status
        # lags behind it.
        self.assertEqual(map_status("PENDING", "DECLINED"), "FAILED")
        self.assertEqual(map_status("PENDING", "APPROVED"), "PENDING")

    def test_push_synchronous_terminal_states(self):
        svc = lithic_service(lithic_cfg(), FakeLithicTransport(
            create_status="SETTLED"))
        rec = svc.push({"idempotency_key": MASTER, "amount_cents": 100})
        self.assertEqual(rec["state"], "SUCCEEDED")
        svc2 = lithic_service(lithic_cfg(), FakeLithicTransport(
            create_status="DECLINED"))
        rec2 = svc2.push({"idempotency_key": MASTER,
                          "amount_cents": 100})
        self.assertEqual(rec2["state"], "FAILED")


class LithicFailureTests(SocketGuard):
    def test_push_definite_rejections(self):
        for http in (400, 401, 403, 404, 422):
            svc = lithic_service(lithic_cfg(), FakeLithicTransport(
                payment_http=http))
            with self.assertRaises(ProviderDefinite, msg=str(http)):
                svc.push({"idempotency_key": MASTER,
                          "amount_cents": 100})

    def test_push_ambiguous_outcomes(self):
        for transport in (
                FakeLithicTransport(payment_http=409),
                FakeLithicTransport(payment_http=429),
                FakeLithicTransport(payment_http=500),
                FakeLithicTransport(
                    raise_on_create=TimeoutError("boom")),
                FakeLithicTransport(malformed_create=True)):
            svc = lithic_service(lithic_cfg(), transport)
            with self.assertRaises(ProviderAmbiguous):
                svc.push({"idempotency_key": MASTER,
                          "amount_cents": 100})


class LithicRefreshTests(SocketGuard):
    def test_refresh_transitions_from_the_authoritative_get(self):
        transport = FakeLithicTransport(get_status="SETTLED")
        store = InMemoryStore()
        svc = lithic_service(lithic_cfg(), transport, audit_store=store)
        rec = svc.push({"idempotency_key": MASTER, "amount_cents": 2500})
        self.assertEqual(rec["state"], "PENDING")
        out = svc.refresh_status(MASTER)
        self.assertEqual(out["state"], "SUCCEEDED")
        self.assertEqual(out["lithic_status"], "SETTLED")
        self.assertIn("lithic_payment_status",
                      [a["event"] for a in store.audits])
        # A final record is never re-queried.
        gets_before = len(transport.gets())
        again = svc.refresh_status(MASTER)
        self.assertEqual(again["state"], "SUCCEEDED")
        self.assertEqual(len(transport.gets()), gets_before)

    def test_refresh_unknown_record_is_not_found(self):
        svc = lithic_service(lithic_cfg(), FakeLithicTransport())
        with self.assertRaises(Refusal) as c:
            svc.refresh_status("no-such-key")
        self.assertEqual(c.exception.code, "not_found")


class LithicEnrollmentClientTests(SocketGuard):
    """The enrollment calls exist at client level (the host runs
    them deliberately during setup); the push path never uses
    them."""

    def test_create_external_bank_account_shape(self):
        transport = FakeLithicTransport()
        client = LithicClient(lithic_cfg(), transport=transport)
        body = {"verification_method": "MICRO_DEPOSIT",
                "owner_type": "BUSINESS", "owner": "TEST OWNER",
                "type": "CHECKING", "routing_number": "021000021",
                "account_number": "123456789", "name": "Funding",
                "country": "US", "currency": "USD"}
        acct = client.create_external_bank_account(body)
        self.assertEqual(acct["token"], EBA_TOKEN)
        self.assertEqual(acct["verification_state"], "PENDING")
        method, url, sent, headers = transport.posts()[0]
        self.assertEqual(url, SANDBOX_BASE + "/external_bank_accounts")
        self.assertEqual(headers["Authorization"], "test-api-key")
        self.assertEqual(json.loads(sent), body)

    def test_verify_micro_deposits_shape(self):
        transport = FakeLithicTransport()
        client = LithicClient(lithic_cfg(), transport=transport)
        acct = client.verify_micro_deposits(EBA_TOKEN, [19, 89])
        self.assertEqual(acct["verification_state"], "ENABLED")
        method, url, sent, headers = transport.posts()[0]
        self.assertEqual(
            url, SANDBOX_BASE
            + f"/external_bank_accounts/{EBA_TOKEN}/micro_deposits")
        self.assertEqual(json.loads(sent),
                         {"micro_deposits": ["19", "89"]})

    def test_enrollment_definite_and_ambiguous(self):
        # A transport that answers 400 to everything: the
        # enrollment write is a definite rejection.
        def reject(method, url, body, headers, timeout):
            return 400, json.dumps({"error": {"message": "bad"}})
        client2 = LithicClient(lithic_cfg(), transport=reject)
        with self.assertRaises(ProviderDefinite):
            client2.create_external_bank_account({})
        def boom(method, url, body, headers, timeout):
            raise TimeoutError("boom")
        client3 = LithicClient(lithic_cfg(), transport=boom)
        with self.assertRaises(ProviderAmbiguous):
            client3.verify_micro_deposits(EBA_TOKEN, [19, 89])


def settled_orchestrator(adapter, amount=100_000):
    """Push-only orchestrator whose pool holds ONLY settled funds,
    recorded via the evidence-gated replenishment path (the same
    helper shape as tests/test_sequence.py)."""
    cfg = replace(Config(), ledger_enabled=True,
                  ledger_orchestrator_enabled=True, push_only_mode=True)
    led = Ledger(cfg)
    led.record_replenishment(amount_cents=amount,
                             master_key="replenish-key-lithic1",
                             rail="lithic",
                             evidence="settled funding event fe-lithic-0001")
    return LedgerOrchestrator(cfg, led, rail=adapter), led


class LithicAdapterTests(SocketGuard):
    def test_adapter_pull_refuses_unconditionally(self):
        adapter = LithicRailAdapter(lithic_service(
            lithic_cfg(), FakeLithicTransport()))
        with self.assertRaises(Refusal) as c:
            adapter.pull(amount_cents=100, idempotency_key="whatever-key-1")
        self.assertEqual(c.exception.code, "push_only_rail")

    def test_orchestrator_settled_push_within_balance(self):
        transport = FakeLithicTransport()
        adapter = LithicRailAdapter(lithic_service(lithic_cfg(), transport))
        orch, led = settled_orchestrator(adapter)
        r = orch.execute_settled_push(master_key="lithic-push-key-001",
                                      amount_cents=40_000, rail="lithic")
        self.assertEqual(r["state"], "PUSHED")
        # The payment token derives from the leg key the
        # orchestrator handed the adapter.
        self.assertEqual(r["provider_transaction_id"],
                         payment_token_for(r["push_idempotency_key"]))
        self.assertEqual(len(transport.payment_posts()), 1)
        self.assertEqual(led.balance("blaze_pool"), 60_000)
        again = orch.execute_settled_push(master_key="lithic-push-key-001",
                                          amount_cents=40_000,
                                          rail="lithic")
        self.assertEqual(again["pushed_entry_id"], r["pushed_entry_id"])
        self.assertEqual(len(transport.payment_posts()), 1)

    def test_orchestrator_push_beyond_settled_balance_refused_no_http(self):
        transport = FakeLithicTransport()
        adapter = LithicRailAdapter(lithic_service(lithic_cfg(), transport))
        orch, led = settled_orchestrator(adapter, amount=500)
        with self.assertRaises(Refusal) as c:
            orch.execute_settled_push(master_key="lithic-push-key-002",
                                      amount_cents=501, rail="lithic")
        self.assertEqual(c.exception.code, "insufficient_settled_balance")
        self.assertEqual(transport.calls, [])  # zero HTTP calls
        self.assertEqual(led.balance("blaze_pool"), 500)

    def test_orchestrator_push_definite_failure_posts_nothing(self):
        transport = FakeLithicTransport(payment_http=400)
        adapter = LithicRailAdapter(lithic_service(lithic_cfg(), transport))
        orch, led = settled_orchestrator(adapter)
        r = orch.execute_settled_push(master_key="lithic-push-key-003",
                                      amount_cents=10_000, rail="lithic")
        self.assertEqual(r["state"], "FAILED")
        self.assertEqual(led.balance("blaze_pool"), 100_000)
        self.assertEqual(led.entries("lithic-push-key-003"), [])

    def test_orchestrator_push_sync_failed_status_lands_failed(self):
        transport = FakeLithicTransport(create_status="DECLINED")
        adapter = LithicRailAdapter(lithic_service(lithic_cfg(), transport))
        orch, led = settled_orchestrator(adapter)
        r = orch.execute_settled_push(master_key="lithic-push-key-004",
                                      amount_cents=10_000, rail="lithic")
        self.assertEqual(r["state"], "FAILED")
        self.assertEqual(led.balance("blaze_pool"), 100_000)

    def test_orchestrator_push_ambiguous_lands_unknown_never_resent(self):
        transport = FakeLithicTransport(
            raise_on_create=TimeoutError("boom"))
        adapter = LithicRailAdapter(lithic_service(lithic_cfg(), transport))
        orch, led = settled_orchestrator(adapter)
        r = orch.execute_settled_push(master_key="lithic-push-key-005",
                                      amount_cents=10_000, rail="lithic")
        self.assertEqual((r["state"], r["unknown_stage"]), ("UNKNOWN", "push"))
        again = orch.execute_settled_push(master_key="lithic-push-key-005",
                                          amount_cents=10_000,
                                          rail="lithic")
        self.assertEqual(again["state"], "UNKNOWN")
        self.assertEqual(len(transport.payment_posts()), 1)  # never resent


class LithicRouterTests(SocketGuard):
    def test_default_order_unchanged_lithic_is_seventh(self):
        self.assertEqual(DEFAULT_RAIL_ORDER,
                         ("straddle", "moov", "plaid", "hyperswitch",
                          "nacha"))
        table = push_rail_readiness(Config())
        self.assertEqual([r["rail"] for r in table],
                         ["straddle", "moov", "plaid", "hyperswitch",
                          "nacha", "sequence", "lithic"])
        lithic = table[-1]
        self.assertFalse(lithic["ready"])
        self.assertEqual(lithic["reason"], "gate_off")

    def test_readiness_ready_when_gates_on_and_configured(self):
        table = {r["rail"]: r for r in push_rail_readiness(lithic_cfg())}
        self.assertTrue(table["lithic"]["ready"])

    def test_router_push_via_lithic(self):
        transport = FakeLithicTransport()
        cfg = replace(lithic_cfg(), per_transfer_cap_cents=100_000)
        router = build_push_router(
            cfg, lithic_service=lithic_service(cfg, transport))
        out = router.push(amount_cents=2500, idempotency_key=MASTER)
        self.assertEqual(out["rail"], "lithic")
        self.assertEqual(out["method"], "ach")
        # The router hands the adapter the master key itself, so
        # the payment token derives from it directly.
        self.assertEqual(out["provider_transaction_id"],
                         payment_token_for(MASTER))
        self.assertEqual(len(transport.payment_posts()), 1)

    def test_router_no_ready_rail_when_lithic_off(self):
        transport = FakeLithicTransport()
        router = build_push_router(
            Config(), lithic_service=lithic_service(Config(), transport))
        with self.assertRaises(Refusal) as c:
            router.push(amount_cents=2500, idempotency_key=MASTER)
        self.assertEqual(c.exception.code, "no_ready_rail")
        self.assertIn("lithic", c.exception.message)
        self.assertEqual(transport.calls, [])

    def test_router_definite_failure_falls_through_to_lithic(self):
        hs_transport = FakeHyperswitchTransport(create_http=400)
        lithic_transport = FakeLithicTransport()
        cfg = replace(lithic_cfg(
            hyperswitch_enabled=True, hyperswitch_push_enabled=True,
            hyperswitch_base_url="https://sandbox.hyperswitch.io",
            hyperswitch_api_key="test-api-key",
            hyperswitch_destination_token="tok_test_chase_9804"),
            per_transfer_cap_cents=100_000)
        router = build_push_router(
            cfg, hyperswitch_service=hs_service(hs_transport),
            lithic_service=lithic_service(cfg, lithic_transport))
        out = router.push(amount_cents=2500, idempotency_key=MASTER)
        self.assertEqual(out["rail"], "lithic")
        self.assertEqual(out["attempts"][0]["rail"], "hyperswitch")
        self.assertEqual(out["attempts"][0]["outcome"], "failed")
        self.assertEqual(len(lithic_transport.payment_posts()), 1)

    def test_router_ambiguous_outcome_stops_before_lithic(self):
        hs_transport = FakeHyperswitchTransport(
            raise_on_create=TimeoutError("boom"))
        lithic_transport = FakeLithicTransport()
        cfg = replace(lithic_cfg(
            hyperswitch_enabled=True, hyperswitch_push_enabled=True,
            hyperswitch_base_url="https://sandbox.hyperswitch.io",
            hyperswitch_api_key="test-api-key",
            hyperswitch_destination_token="tok_test_chase_9804"),
            per_transfer_cap_cents=100_000)
        router = build_push_router(
            cfg, hyperswitch_service=hs_service(hs_transport),
            lithic_service=lithic_service(cfg, lithic_transport))
        with self.assertRaises(ProviderAmbiguous):
            router.push(amount_cents=2500, idempotency_key=MASTER)
        self.assertEqual(lithic_transport.calls, [])  # never fired


def mirror_cfg(**over):
    base = dict(lithic_mirror_enabled=True,
                lithic_base_url=SANDBOX_BASE,
                lithic_api_key="test-api-key",
                lithic_operating_account_token=OP_TOKEN,
                ledger_enabled=True)
    base.update(over)
    return Config(**base)


def mirror_sync(cfg, transport, audit_store=None):
    led = Ledger(cfg)
    reader = LithicAccountReader(
        cfg, client=LithicClient(cfg, transport=transport))
    return LithicMirrorSync(cfg, led, reader=reader,
                            audit_store=audit_store), led


class LithicMirrorTests(SocketGuard):
    def test_mirror_disabled_by_default_zero_http(self):
        transport = FakeLithicTransport()
        cfg = Config(ledger_enabled=True)  # mirror gate off by default
        sync, led = mirror_sync(cfg, transport)
        with self.assertRaises(Refusal) as c:
            sync.sync_once()
        self.assertEqual(c.exception.code, "lithic_mirror_disabled")
        self.assertEqual(transport.calls, [])
        self.assertEqual(led.entries(), [])

    def test_mirror_unconfigured_refuses_before_http(self):
        transport = FakeLithicTransport()
        sync, led = mirror_sync(mirror_cfg(lithic_api_key=""), transport)
        with self.assertRaises(Refusal) as c:
            sync.sync_once()
        self.assertEqual(c.exception.code, "lithic_not_configured")
        self.assertEqual(transport.calls, [])

    def test_snapshot_posts_balanced_settlement_entry(self):
        transport = FakeLithicTransport()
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
        self.assertEqual(
            e["master_key"],
            f"lithic-mirror:{OP_TOKEN}:2026-12-31T08:54:51.298Z")
        debits = sum(p["debit_cents"] for p in e["postings"])
        credits = sum(p["credit_cents"] for p in e["postings"])
        self.assertEqual(debits, credits)
        self.assertEqual(debits, 100_000)
        # Dr blaze_pool / Cr money_account (the "Money Account"):
        # the pool grows as with any rail's replenishment and the
        # Money Account carries the mirrored settled position.
        self.assertEqual(led.balance("blaze_pool"), 100_000)
        self.assertEqual(led.balance("money_account"), 100_000)
        self.assertTrue(led.verify_chain())
        self.assertIn("lithic_mirror_posted",
                      [a["event"] for a in store.audits])
        # The mirror is read-only: GETs only, and it never touches
        # the payments endpoint.
        self.assertTrue(transport.calls)
        self.assertEqual(transport.posts(), [])
        self.assertTrue(all("/payments" not in c[1]
                            for c in transport.calls))

    def test_only_available_balance_is_booked_not_pending(self):
        # $1,000 total, of which $400 still sits in pending (an
        # unreleased ACH debit origination): only the $600
        # available -- settled and released -- is evidence.
        transport = FakeLithicTransport(available=60_000, pending=40_000)
        sync, led = mirror_sync(mirror_cfg(), transport)
        out = sync.sync_once()
        self.assertEqual(out[0]["settled_cents"], 60_000)
        self.assertEqual(out[0]["total_cents"], 100_000)
        self.assertEqual(out[0]["pending_cents"], 40_000)
        self.assertEqual(led.balance("blaze_pool"), 60_000)

    def test_resync_same_snapshot_posts_nothing_new(self):
        transport = FakeLithicTransport()
        sync, led = mirror_sync(mirror_cfg(), transport)
        sync.sync_once()
        out = sync.sync_once()
        self.assertEqual(out[0]["outcome"], "unchanged")
        self.assertEqual(out[0]["delta_cents"], 0)
        self.assertEqual(len(led.entries()), 1)

    def test_growth_posts_only_the_delta(self):
        transport = FakeLithicTransport()
        sync, led = mirror_sync(mirror_cfg(), transport)
        sync.sync_once()
        transport.available = 150_000
        transport.total = 150_000
        transport.balance_seq = "2026-12-31T09:54:51.298Z"
        out = sync.sync_once()
        self.assertEqual(out[0]["outcome"], "posted")
        self.assertEqual(out[0]["delta_cents"], 50_000)
        self.assertEqual(len(led.entries()), 2)
        self.assertEqual(led.balance("blaze_pool"), 150_000)
        self.assertTrue(led.verify_chain())

    def test_balance_drop_posts_nothing_and_reports_diverged(self):
        transport = FakeLithicTransport()
        sync, led = mirror_sync(mirror_cfg(), transport)
        sync.sync_once()
        transport.available = 25_000
        transport.total = 25_000
        transport.balance_seq = "2026-12-31T10:54:51.298Z"
        out = sync.sync_once()
        self.assertEqual(out[0]["outcome"], "diverged")
        self.assertEqual(len(led.entries()), 1)  # nothing clawed back
        self.assertEqual(led.balance("blaze_pool"), 100_000)

    def test_configured_token_must_name_the_operating_account(self):
        # The host token points at the RESERVE account: the reader
        # refuses rather than mirroring the wrong account.
        transport = FakeLithicTransport()
        sync, led = mirror_sync(
            mirror_cfg(lithic_operating_account_token=RESERVE_TOKEN),
            transport)
        with self.assertRaises(Refusal) as c:
            sync.sync_once()
        self.assertEqual(c.exception.code, "lithic_malformed")
        self.assertEqual(led.entries(), [])
        # And a token Lithic does not know at all is refused too.
        sync2, led2 = mirror_sync(
            mirror_cfg(lithic_operating_account_token="fa_unknown"),
            FakeLithicTransport())
        with self.assertRaises(Refusal) as c2:
            sync2.sync_once()
        self.assertEqual(c2.exception.code, "lithic_malformed")
        self.assertEqual(led2.entries(), [])


if __name__ == "__main__":
    unittest.main()
