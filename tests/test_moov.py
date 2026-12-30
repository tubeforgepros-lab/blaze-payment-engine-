import pathlib, socket, unittest, urllib.error, uuid
from unittest.mock import patch

from injector.config import Config
from injector.core import Injector, derive_key
from injector.errors import ProviderAmbiguous, ProviderDefinite, Refusal
from injector.moov import API_VERSION, MoovClient, idempotency_uuid
from injector.store import InMemoryStore
from injector.worker import SeederWorker, justification_hash
from tests.test_injector import FakeMercury, FakePlaid, cycle, make

ROOT = pathlib.Path(__file__).resolve().parent.parent


class FakeMoov:
    """Mock Moov rail (core-vocabulary statuses, as the real client
    returns after normalization): ACH debit pull into the wallet,
    wallet balance/stage reads, assigned-account interface and the
    wallet -> bank push."""
    def __init__(self, status="pending", wallet_cents=100,
                 pull_error=None, binding=True, push_error=None):
        self.writes = 0; self.push_writes = 0; self.balance_reads = 0
        self.calls = []; self.push_calls = []; self.create_calls = []
        self.sandbox_push_calls = []
        self.status = status; self.wallet_cents = wallet_cents
        self.pull_error = pull_error; self.binding = binding
        self.push_error = push_error
    def available_cents(self): return None  # Moov cannot read the bank balance
    def pull(self, **kw):
        self.writes += 1; self.calls.append(kw)
        if self.pull_error: raise self.pull_error
        return {"pull_transaction_id": "moov-transfer-1",
                "pull_status": "pending"}
    def pull_evidence(self, txn):
        return {"pull_transaction_id": txn, "pull_status": self.status,
                "settled_at": "2026-12-23T00:00:00Z"
                if self.status == "processed" else None}
    def pull_status(self, txn): return self.status
    def balance(self):
        self.balance_reads += 1
        return {"available_cents": self.wallet_cents}
    def get_account(self, account_id=None):
        return {"accountID": account_id or "moov-acct-1"}
    def token_configured(self): return self.binding
    def create_assigned_account(self, enrollment=None, *, idempotency_key):
        self.create_calls.append({"enrollment": enrollment,
                                  "idempotency_key": idempotency_key})
        return {"provider_customer_id": "moov-acct-1",
                "funding_source_id": "pm-debit-1", "status": "verified"}
    def push(self, **kw):
        self.push_writes += 1; self.push_calls.append(kw)
        if self.push_error: raise self.push_error
        return {"provider_transaction_id": "moov-push-1",
                "provider_status": "pending"}
    def sandbox_push(self, **kw):
        self.sandbox_push_calls.append(kw)
        if self.push_error: raise self.push_error
        return {"provider_transaction_id": "moov-sb-push-1",
                "provider_status": "pending"}


def make_moov(moov=None, mercury=None, **over):
    base = dict(enabled=True, ach_pull_enabled=True, push_enabled=True,
                worker_enabled=True, seeder_enabled=True,
                per_transfer_cap_cents=100, daily_cap_cents=100,
                mercury_api_token="x", mercury_source_account_id="src",
                mercury_own_recipient_id="own",
                plaid_client_id="c", plaid_secret="s", plaid_access_token="a",
                plaid_account_id="acct", plaid_legal_name="Meg",
                plaid_debit_ach_class="ppd", ach_authorization_ref="consent-1",
                pull_provider="moov", moov_enabled=True,
                moov_pull_enabled=True, moov_sandbox_mode=False,
                moov_api_key_id="pub-1", moov_api_secret="sec-1",
                moov_account_id="moov-acct-1",
                moov_source_payment_method_id="pm-debit-1",
                moov_destination_payment_method_id="pm-credit-1",
                moov_rtp_destination_payment_method_id="pm-rtp-1")
    base.update(over)
    mercury = mercury or FakeMercury()
    fake = moov if moov is not None else FakeMoov()
    inj = Injector(Config(**base), InMemoryStore(), mercury, FakePlaid(),
                   moov=fake)
    return inj, mercury, fake


class MoovWorkerTests(unittest.TestCase):
    def setUp(self):
        self.guard = patch.object(socket, "socket",
                                  side_effect=AssertionError("network escaped"))
        self.guard.start()

    def tearDown(self):
        self.guard.stop()

    def test_new_gates_default_off(self):
        cfg = Config()
        self.assertFalse(cfg.moov_enabled or cfg.moov_pull_enabled)
        self.assertEqual(cfg.pull_provider, "plaid")
        # sandbox mode defaults ON for this rail; the gates and the
        # missing keys are what keep it inert
        self.assertTrue(cfg.moov_sandbox_mode)
        self.assertEqual(cfg.moov_push_method, "ach")
        self.assertEqual((cfg.moov_api_key_id, cfg.moov_api_secret,
                          cfg.moov_account_id,
                          cfg.moov_source_payment_method_id,
                          cfg.moov_destination_payment_method_id,
                          cfg.moov_rtp_destination_payment_method_id),
                         ("", "", "", "", "", ""))
        app = (ROOT / "app.py").read_text()
        self.assertIn('"moov_enabled"', app)  # /health exposes the gates
        self.assertIn('"moov_pull_enabled"', app)
        self.assertIn('"moov_configured"', app)
        self.assertIn('"moov_sandbox_mode"', app)
        self.assertIn('"moov_push_method"', app)

    def test_moov_gates_block_the_command(self):
        for over, code in [(dict(moov_enabled=False), "disabled"),
                           (dict(moov_pull_enabled=False), "pull_disabled")]:
            i, m, s = make_moov(**over)
            with self.assertRaises(Refusal) as c:
                i.one_push_and_go(amount_cents=100, idempotency_key="moov-gate-1")
            self.assertEqual(c.exception.code, code)
            self.assertEqual((s.writes, m.writes), (0, 0))

    def test_cap_refusal_before_any_write(self):
        i, m, s = make_moov()
        with self.assertRaises(Refusal) as c:
            i.one_push_and_go(amount_cents=101, idempotency_key="moov-cap-1")
        self.assertEqual(c.exception.code, "per_transfer_cap_exceeded")
        self.assertEqual((s.writes, m.writes), (0, 0))

    def test_invalid_push_method_refused_before_any_write(self):
        i, m, s = make_moov(moov_push_method="wire")
        with self.assertRaises(Refusal) as c:
            i.one_push_and_go(amount_cents=100, idempotency_key="moov-method-1")
        self.assertEqual(c.exception.code, "invalid_push_method")
        self.assertEqual((s.writes, m.writes), (0, 0))

    def test_production_flow_seeds_then_holds_without_assigned(self):
        # Production Moov has NO Mercury fallback push: with the
        # assigned gate off the operation seeds and HOLDS at SEEDED.
        i, m, s = make_moov(moov=FakeMoov(status="processed"))
        key = "moov-hold-1"
        r = i.one_push_and_go(amount_cents=100, idempotency_key=key)
        self.assertEqual((r["state"], r["pull_provider"]),
                         ("PULL_PENDING", "moov"))
        self.assertEqual(s.calls[0]["idempotency_key"], derive_key(key, "pull"))
        cycle(i)  # settled -> wallet stage -> justified seed -> hold
        r = i.get(key)
        self.assertEqual(r["state"], "SEEDED")
        self.assertEqual(r["sweep_reference"], "moov-transfer-1")
        seed = r["seed"]
        self.assertEqual((seed["sweep_reference"], seed["settled_status"],
                          seed["moov_balance_cents"],
                          seed["pull_transaction_id"]),
                         ("moov-transfer-1", "processed", 100,
                          "moov-transfer-1"))
        self.assertTrue(seed["moov_observed_at"])
        self.assertEqual(seed["justification_hash"], justification_hash(seed))
        # nothing pushed anywhere: no Mercury write, no Moov push
        self.assertEqual((m.writes, s.push_writes), (0, 0))
        cycle(i)  # still holding; nothing duplicates
        self.assertEqual(i.get(key)["state"], "SEEDED")
        self.assertEqual((m.writes, s.push_writes, len(i.store.seeds)), (0, 0, 1))

    def test_assigned_push_runs_through_moov_wallet(self):
        i, m, s = make_moov(moov=FakeMoov(status="processed"),
                            assigned_account_enabled=True)
        acct = i.create_assigned_account(
            "moov", {}, idempotency_key="moov-enroll-1")
        self.assertEqual((acct["provider_customer_id"], acct["status"]),
                         ("moov-acct-1", "verified"))
        self.assertTrue(i.assigned_account_configured())
        key = "moov-assigned-1"
        i.one_push_and_go(amount_cents=100, idempotency_key=key)
        cycle(i)  # settled -> seed -> assigned Moov push, no Mercury push
        r = i.get(key)
        self.assertEqual(r["state"], "SUBMITTED")
        self.assertEqual((s.push_writes, m.writes), (1, 0))
        self.assertEqual(s.push_calls[0]["idempotency_key"],
                         derive_key(key, "push"))
        self.assertEqual(r["provider_transaction_id"], "moov-push-1")
        cycle(i)  # replay: no second push
        self.assertEqual(s.push_writes, 1)

    def test_assigned_creation_gate_off_refuses(self):
        i, m, s = make_moov()  # assigned_account_enabled defaults False
        with self.assertRaises(Refusal) as c:
            i.create_assigned_account("moov", {},
                                      idempotency_key="moov-enroll-2")
        self.assertEqual(c.exception.code, "assigned_account_disabled")
        self.assertEqual(s.create_calls, [])

    def test_failed_or_returned_pull_never_seeds_or_pushes(self):
        for status in ("failed", "reversed", "cancelled"):
            i, m, s = make_moov(moov=FakeMoov(status=status))
            key = f"moov-{status}-1"
            i.one_push_and_go(amount_cents=100, idempotency_key=key)
            cycle(i); cycle(i)
            r = i.get(key)
            self.assertEqual(r["state"], "PULL_RETURNED")
            self.assertEqual((r["seed"], m.writes, s.push_writes), (None, 0, 0))

    def test_wallet_balance_short_no_seed(self):
        i, m, s = make_moov(moov=FakeMoov(status="processed", wallet_cents=50))
        i.one_push_and_go(amount_cents=100, idempotency_key="moov-short-1")
        cycle(i); cycle(i)
        r = i.get("moov-short-1")
        self.assertEqual(r["state"], "PULL_SETTLED")
        self.assertEqual((r["moov_balance_cents"], r["seed"]), (50, None))
        s.wallet_cents = 100  # funds land in the wallet: next cycle seeds
        cycle(i)
        self.assertEqual(i.get("moov-short-1")["state"], "SEEDED")

    def test_pull_unknown_blocks_and_never_resends(self):
        i, m, s = make_moov(
            moov=FakeMoov(pull_error=ProviderAmbiguous("timeout")),
            daily_cap_cents=1000)
        r = i.one_push_and_go(amount_cents=100, idempotency_key="moov-unk-1")
        self.assertEqual((r["state"], r["unknown_stage"]), ("UNKNOWN", "pull"))
        self.assertEqual(cycle(i)["claimed"], 0)  # UNKNOWN blocks the worker
        cycle(i)
        self.assertEqual(s.writes, 1)  # never blindly resent
        with self.assertRaises(Refusal) as c:
            i.one_push_and_go(amount_cents=50, idempotency_key="moov-unk-2")
        self.assertEqual(c.exception.code, "unknown_blocking")
        self.assertEqual(m.writes, 0)

    def test_pull_definite_is_rejected(self):
        i, m, s = make_moov(moov=FakeMoov(
            pull_error=ProviderDefinite("Moov rejected with 422", 422)))
        r = i.one_push_and_go(amount_cents=100, idempotency_key="moov-rej-1")
        self.assertEqual(r["state"], "REJECTED")
        self.assertEqual((r["seed"], m.writes, s.writes), (None, 0, 1))


class MoovClientTests(unittest.TestCase):
    def setUp(self):
        self.guard = patch.object(socket, "socket",
                                  side_effect=AssertionError("network escaped"))
        self.guard.start()

    def tearDown(self):
        self.guard.stop()

    def client(self, handler, **over):
        base = dict(moov_api_key_id="pub-1", moov_api_secret="sec-1",
                    moov_account_id="acct-1",
                    moov_source_payment_method_id="pm-debit-1",
                    moov_destination_payment_method_id="pm-credit-1",
                    moov_rtp_destination_payment_method_id="pm-rtp-1")
        base.update(over)
        c = MoovClient(Config(**base))
        c._request = handler
        return c

    @staticmethod
    def transport(calls, transfer_status="pending", wallet_cents=100,
                  completed_on=None):
        def fake(method, url, body=None, form=None, headers=None):
            calls.append({"method": method, "url": url, "body": body,
                          "form": form, "headers": headers or {}})
            if url.endswith("/oauth2/token"):
                return 200, '{"access_token":"tok-1","expires_in":3600}'
            if url.endswith("/payment-methods"):
                return 200, ('[{"paymentMethodID":"pm-wallet-1",'
                             '"paymentMethodType":"moov-wallet",'
                             '"wallet":{"walletID":"wallet-1"}},'
                             '{"paymentMethodID":"pm-debit-1",'
                             '"paymentMethodType":"ach-debit-collect"}]')
            if url.endswith("/wallets"):
                return 200, ('[{"walletID":"wallet-1","walletType":"default",'
                             '"status":"active","availableBalance":'
                             '{"currency":"USD","value":%d}}]' % wallet_cents)
            if url.endswith("/transfers") and method == "POST":
                # docs-accurate v2026.10 shape: the response amount
                # carries currency + valueDecimal only (no integer
                # "value" -- that is request-side only)
                return 200, ('{"transferID":"transfer-1","status":"%s",'
                             '"amount":{"currency":"USD",'
                             '"valueDecimal":"1.00"}}' % transfer_status)
            if "/transfers/" in url:
                extra = (',"completedOn":"%s"' % completed_on) if completed_on else ""
                return 200, ('{"transferID":"transfer-1","status":"%s",'
                             '"amount":{"currency":"USD",'
                             '"valueDecimal":"1.00"}%s}'
                             % (transfer_status, extra))
            if url.endswith("/accounts/acct-1"):
                return 200, '{"accountID":"acct-1","displayName":"TubeForge Digital"}'
            raise AssertionError(f"unexpected Moov call: {method} {url}")
        return fake

    def test_token_fetch_then_pull_creation_with_idempotency(self):
        calls = []
        c = self.client(self.transport(calls))
        out = c.pull(amount_cents=100,
                     idempotency_key=derive_key("master-0201", "pull"))
        self.assertEqual(out, {"pull_transaction_id": "transfer-1",
                               "pull_status": "pending"})
        token_call, pm_call, transfer_call = calls[0], calls[1], calls[2]
        # OAuth2 client-credentials: Basic auth + form grant + scopes
        self.assertTrue(token_call["url"].endswith("/oauth2/token"))
        self.assertEqual(token_call["form"]["grant_type"], "client_credentials")
        self.assertIn("/accounts/acct-1/transfers.write",
                      token_call["form"]["scope"])
        # profile.read is required: the destination check reads the
        # account itself (GET /accounts/{id}) before any write.
        self.assertIn("/accounts/acct-1/profile.read",
                      token_call["form"]["scope"])
        self.assertTrue(token_call["headers"]["Authorization"]
                        .startswith("Basic "))
        # wallet payment method resolved read-only, Bearer on API calls
        self.assertTrue(pm_call["url"].endswith("/accounts/acct-1/payment-methods"))
        self.assertEqual(pm_call["headers"]["Authorization"], "Bearer tok-1")
        self.assertEqual(API_VERSION, "v2026.10.00")  # pinned by the client
        # the transfer: the leg key's deterministic UUID form as
        # X-Idempotency-Key (Moov requires a valid UUID there)
        self.assertTrue(transfer_call["url"]
                        .endswith("/accounts/acct-1/transfers"))
        self.assertEqual(transfer_call["headers"]["X-Idempotency-Key"],
                         idempotency_uuid(derive_key("master-0201", "pull")))
        self.assertEqual(transfer_call["body"]["source"],
                         {"paymentMethodID": "pm-debit-1"})
        self.assertEqual(transfer_call["body"]["destination"],
                         {"paymentMethodID": "pm-wallet-1"})
        self.assertEqual(transfer_call["body"]["amount"],
                         {"currency": "USD", "value": 100,
                          "valueDecimal": "1.00"})
        self.assertNotIn("options", transfer_call["body"])
        # token + wallet method are cached: a second pull refetches neither
        c.pull(amount_cents=100,
               idempotency_key=derive_key("master-0202", "pull"))
        self.assertEqual(len([x for x in calls
                              if x["url"].endswith("/oauth2/token")]), 1)
        self.assertEqual(len([x for x in calls
                              if x["url"].endswith("/payment-methods")]), 1)
        self.assertIsNone(c.available_cents())  # no bank-balance read here

    def test_idempotency_uuid_mapping_is_deterministic_uuid(self):
        leg = derive_key("master-uuid", "pull")
        # deterministic: same leg key -> same UUID, across instances
        self.assertEqual(idempotency_uuid(leg), idempotency_uuid(leg))
        self.assertEqual(idempotency_uuid(leg),
                         idempotency_uuid(str(leg)))
        # a valid UUID (version 5), and not the leg key itself
        parsed = uuid.UUID(idempotency_uuid(leg))
        self.assertEqual(parsed.version, 5)
        self.assertNotEqual(idempotency_uuid(leg), leg)
        # different leg keys -> different UUIDs (pull vs push legs,
        # and different master keys, never collide)
        self.assertNotEqual(idempotency_uuid(leg),
                            idempotency_uuid(derive_key("master-uuid", "push")))
        self.assertNotEqual(idempotency_uuid(leg),
                            idempotency_uuid(derive_key("master-other", "pull")))

    def test_push_write_sends_uuid_idempotency_header(self):
        acct = {"provider_customer_id": "acct-1"}
        calls = []
        c = self.client(self.transport(calls))
        leg = derive_key("master-uuid-push", "push")
        c.push(assigned_account=acct, amount_cents=100, idempotency_key=leg)
        header = calls[-1]["headers"]["X-Idempotency-Key"]
        self.assertEqual(header, idempotency_uuid(leg))
        uuid.UUID(header)  # parses as a valid UUID

    def test_pull_sec_code_option_only_when_configured(self):
        calls = []
        c = self.client(self.transport(calls), moov_sec_code="WEB")
        c.pull(amount_cents=100, idempotency_key="k" * 10)
        transfer_call = calls[-1]
        self.assertEqual(transfer_call["body"]["options"],
                         {"achDebit": {"secCode": "WEB"}})

    def test_status_mapping_and_settled_evidence(self):
        for raw, mapped in [("created", "pending"), ("pending", "pending"),
                            ("queued", "pending"), ("completed", "processed"),
                            ("failed", "failed"), ("reversed", "reversed"),
                            ("canceled", "cancelled")]:
            calls = []
            c = self.client(self.transport(
                calls, transfer_status=raw,
                completed_on="2026-12-23T00:00:00Z"))
            ev = c.pull_evidence("transfer-1")
            self.assertEqual(ev["pull_status"], mapped)
            self.assertEqual(ev["settled_at"],
                             "2026-12-23T00:00:00Z"
                             if mapped == "processed" else None)
            self.assertEqual(c.pull_status("transfer-1"), mapped)

    def test_wallet_balance_read(self):
        calls = []
        c = self.client(self.transport(calls, wallet_cents=250))
        self.assertEqual(c.balance(), {"available_cents": 250})
        self.assertTrue(calls[-1]["url"].endswith("/accounts/acct-1/wallets"))

    def test_push_ach_and_rtp_destination_selection(self):
        acct = {"provider_customer_id": "acct-1"}
        calls = []
        c = self.client(self.transport(calls))  # default: ach
        out = c.push(assigned_account=acct, amount_cents=100,
                     idempotency_key=derive_key("master-0203", "push"))
        self.assertEqual(out, {"provider_transaction_id": "transfer-1",
                               "provider_status": "pending"})
        body = calls[-1]["body"]
        self.assertEqual(body["source"], {"paymentMethodID": "pm-wallet-1"})
        self.assertEqual(body["destination"],
                         {"paymentMethodID": "pm-credit-1"})
        # rtp: the destination payment method IS the rail selection
        calls2 = []
        c2 = self.client(self.transport(calls2), moov_push_method="rtp")
        c2.push(assigned_account=acct, amount_cents=100,
                idempotency_key=derive_key("master-0204", "push"))
        self.assertEqual(calls2[-1]["body"]["destination"],
                         {"paymentMethodID": "pm-rtp-1"})
        self.assertEqual(calls2[-1]["body"]["source"],
                         {"paymentMethodID": "pm-wallet-1"})
        # rtp without its payment method: Refusal before any transfer POST
        calls3 = []
        c3 = self.client(self.transport(calls3), moov_push_method="rtp",
                         moov_rtp_destination_payment_method_id="")
        with self.assertRaises(Refusal) as ctx:
            c3.push(assigned_account=acct, amount_cents=100,
                    idempotency_key="k" * 10)
        self.assertEqual(ctx.exception.code, "moov_rtp_destination_missing")
        self.assertFalse(any(x["url"].endswith("/transfers")
                             for x in calls3))
        # an unknown method value is refused, never silently ACH
        c4 = self.client(self.transport([]), moov_push_method="wire")
        with self.assertRaises(Refusal) as ctx:
            c4.push(assigned_account=acct, amount_cents=100,
                    idempotency_key="k" * 10)
        self.assertEqual(ctx.exception.code, "invalid_push_method")

    def test_write_failure_semantics(self):
        def with_response(response):
            def fake(method, url, body=None, form=None, headers=None):
                if url.endswith("/oauth2/token"):
                    return 200, '{"access_token":"tok-1","expires_in":3600}'
                if url.endswith("/payment-methods"):
                    return 200, ('[{"paymentMethodID":"pm-wallet-1",'
                                 '"paymentMethodType":"moov-wallet",'
                                 '"wallet":{"walletID":"wallet-1"}}]')
                return response
            return fake
        c = self.client(with_response((400, '{"error":"bad request"}')))
        with self.assertRaises(ProviderDefinite):
            c.pull(amount_cents=100, idempotency_key="k" * 10)
        c = self.client(with_response((503, '{}')))
        with self.assertRaises(ProviderAmbiguous):
            c.pull(amount_cents=100, idempotency_key="k" * 10)
        c = self.client(with_response((200, '{"status":"pending"}')))  # no transferID
        with self.assertRaises(ProviderAmbiguous):
            c.pull(amount_cents=100, idempotency_key="k" * 10)
        c = self.client(with_response((200, '{"transferID":"transfer-1",'
                                       '"status":"pending","amount":'
                                       '{"currency":"USD","value":999}}')))
        with self.assertRaises(ProviderAmbiguous):  # wrong amount
            c.pull(amount_cents=100, idempotency_key="k" * 10)
        def boom(method, url, body=None, form=None, headers=None):
            if url.endswith("/oauth2/token"):
                return 200, '{"access_token":"tok-1","expires_in":3600}'
            if url.endswith("/payment-methods"):
                return 200, ('[{"paymentMethodID":"pm-wallet-1",'
                             '"paymentMethodType":"moov-wallet",'
                             '"wallet":{"walletID":"wallet-1"}}]')
            raise urllib.error.URLError("down")
        c = self.client(boom)
        with self.assertRaises(ProviderAmbiguous):  # network down on the WRITE
            c.pull(amount_cents=100, idempotency_key="k" * 10)
        def boom_read(method, url, body=None, form=None, headers=None):
            if url.endswith("/oauth2/token"):
                return 200, '{"access_token":"tok-1","expires_in":3600}'
            raise urllib.error.URLError("down")
        c = self.client(boom_read)
        with self.assertRaises(Refusal):  # pre-write READ fails as Refusal
            c.pull(amount_cents=100, idempotency_key="k" * 10)
        # reads fail as Refusal, before any write
        c = self.client(with_response((500, '{}')))
        with self.assertRaises(Refusal):
            c.get_transfer("transfer-1")

    @staticmethod
    def transport_with_create(create_response, read_response=None):
        """Transport whose POST /transfers returns a caller-supplied
        (status, body); GET /transfers/{id} returns read_response
        (or the create body when no read body is given)."""
        def fake(method, url, body=None, form=None, headers=None):
            if url.endswith("/oauth2/token"):
                return 200, '{"access_token":"tok-1","expires_in":3600}'
            if url.endswith("/payment-methods"):
                return 200, ('[{"paymentMethodID":"pm-wallet-1",'
                             '"paymentMethodType":"moov-wallet",'
                             '"wallet":{"walletID":"wallet-1"}}]')
            if url.endswith("/transfers") and method == "POST":
                return create_response
            if "/transfers/" in url:
                return read_response or create_response
            raise AssertionError(f"unexpected Moov call: {method} {url}")
        return fake

    # Moov's documented asynchronous create response (create a
    # transfer, response 201; the default without X-Wait-For:
    # rail-response): transferID + createdOn ONLY -- the exact shape
    # the real $1 proof -03 transfer (64e8c471, dashboard PENDING)
    # came back in while the old parser called it malformed.
    ASYNC_CREATE = (201, '{"transferID":'
                         '"64e8c471-0fdf-4292-b60d-2e4e8fa2a94d",'
                         '"createdOn":"2026-12-23T21:56:00.000Z"}')
    # The full create/retrieve object, modeled on the docs' example:
    # source/destination objects and an amount with currency +
    # valueDecimal only (v2026.10 responses carry no integer value).
    FULL_TRANSFER = ('{"transferID":"64e8c471-0fdf-4292-b60d-2e4e8fa2a94d",'
                     '"transferType":"ach-debit",'
                     '"createdOn":"2026-12-23T21:56:00.000Z",'
                     '"source":{"paymentMethodID":"pm-debit-1",'
                     '"paymentMethodType":"ach-debit-fund"},'
                     '"destination":{"paymentMethodID":"pm-wallet-1",'
                     '"paymentMethodType":"moov-wallet"},'
                     '"status":"pending",'
                     '"amount":{"currency":"USD","valueDecimal":"1.00"}}')

    def test_create_async_response_object_captures_the_transfer(self):
        c = self.client(self.transport_with_create(self.ASYNC_CREATE))
        out = c.pull(amount_cents=100, idempotency_key="k" * 10)
        # the created transfer's id is captured and the record can
        # track it; the status is in-progress, never settled
        self.assertEqual(out, {"pull_transaction_id":
                               "64e8c471-0fdf-4292-b60d-2e4e8fa2a94d",
                               "pull_status": "pending"})
        # the push leg takes the same branch at the same boundary
        c2 = self.client(self.transport_with_create(self.ASYNC_CREATE))
        out2 = c2.push(assigned_account={"provider_customer_id": "acct-1"},
                       amount_cents=100, idempotency_key="k" * 10)
        self.assertEqual(out2, {"provider_transaction_id":
                                "64e8c471-0fdf-4292-b60d-2e4e8fa2a94d",
                                "provider_status": "pending"})

    def test_create_and_read_full_docs_shape(self):
        completed = self.FULL_TRANSFER.replace(
            '"status":"pending"',
            '"status":"completed",'
            '"completedOn":"2026-12-25T00:00:00.000Z"')
        c = self.client(self.transport_with_create(
            (200, self.FULL_TRANSFER), read_response=(200, completed)))
        out = c.pull(amount_cents=100, idempotency_key="k" * 10)
        self.assertEqual(out, {"pull_transaction_id":
                               "64e8c471-0fdf-4292-b60d-2e4e8fa2a94d",
                               "pull_status": "pending"})
        ev = c.pull_evidence("64e8c471-0fdf-4292-b60d-2e4e8fa2a94d")
        self.assertEqual(ev, {"pull_transaction_id":
                              "64e8c471-0fdf-4292-b60d-2e4e8fa2a94d",
                              "pull_status": "processed",
                              "settled_at": "2026-12-25T00:00:00.000Z"})

    def test_async_object_on_a_read_still_refuses(self):
        # reads stay strict: the retrieve response is documented to
        # always carry status + amount, so the id-only object is a
        # Refusal before any write, never a tracked transfer
        c = self.client(self.transport_with_create(self.ASYNC_CREATE))
        with self.assertRaises(Refusal) as ctx:
            c.get_transfer("64e8c471-0fdf-4292-b60d-2e4e8fa2a94d")
        self.assertEqual(ctx.exception.code, "provider_read_failed")

    def test_write_mixed_shapes_still_ambiguous(self):
        # undocumented mixtures are NOT the async object: a present
        # status with no amount, a present amount with no status, and
        # an empty transfer id all stay malformed on a write
        for body in ('{"transferID":"transfer-1","status":"pending"}',
                     '{"transferID":"transfer-1","amount":'
                     '{"currency":"USD","valueDecimal":"1.00"}}',
                     '{"transferID":"","status":"pending","amount":'
                     '{"currency":"USD","valueDecimal":"1.00"}}'):
            c = self.client(self.transport_with_create((200, body)))
            with self.assertRaises(ProviderAmbiguous):
                c.pull(amount_cents=100, idempotency_key="k" * 10)

    def test_inert_when_unconfigured(self):
        calls = []
        c = self.client(self.transport(calls), moov_api_key_id="",
                        moov_api_secret="", moov_account_id="",
                        moov_source_payment_method_id="")
        self.assertFalse(c.token_configured())
        with self.assertRaises(Refusal) as ctx:
            c.pull(amount_cents=100, idempotency_key="k" * 10)
        self.assertEqual(ctx.exception.code, "moov_source_missing")
        self.assertEqual(calls, [])  # refused before ANY request
        # token failure is a pre-write Refusal, never an UNKNOWN
        def bad_token(method, url, body=None, form=None, headers=None):
            calls.append({"method": method, "url": url})
            return 401, '{"error":"invalid_client"}'
        c = self.client(bad_token)
        with self.assertRaises(Refusal) as ctx:
            c.pull(amount_cents=100, idempotency_key="k" * 10)
        self.assertEqual(ctx.exception.code, "provider_read_failed")
        self.assertFalse(any(x["url"].endswith("/transfers") for x in calls))


if __name__ == "__main__":
    unittest.main()
