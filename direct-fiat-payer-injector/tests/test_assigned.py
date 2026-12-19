import pathlib, socket, unittest
from unittest.mock import patch

from injector.config import Config
from injector.core import Injector, derive_key
from injector.dwolla import DwollaPullClient
from injector.errors import ProviderAmbiguous, ProviderDefinite, Refusal
from injector.plaid import PlaidAchPullClient
from injector.store import InMemoryStore
from tests.test_injector import FakeMercury, cycle, make

ROOT = pathlib.Path(__file__).resolve().parent.parent


class FakeAssignedPlaid:
    """Mock Plaid rail: pull leg + the assigned-account interface."""
    def __init__(self, available=50000, status="settled", binding=True,
                 push_error=None):
        self.writes = 0; self.push_writes = 0
        self.create_calls = []; self.push_calls = []
        self.available = available; self.status = status
        self.binding = binding; self.push_error = push_error
    def available_cents(self): return self.available
    def pull(self, **kw):
        self.writes += 1
        return {"pull_transaction_id": "pull-1", "pull_status": "pending"}
    def pull_evidence(self, txn):
        return {"pull_transaction_id": txn, "pull_status": self.status,
                "settled_at": None}
    def pull_status(self, txn): return self.status
    def token_configured(self): return self.binding
    def create_assigned_account(self, enrollment=None, *, idempotency_key):
        self.create_calls.append({"enrollment": enrollment,
                                  "idempotency_key": idempotency_key})
        return {"provider_customer_id": "acct-assigned",
                "funding_source_id": "acct-assigned", "status": "active"}
    def push(self, **kw):
        self.push_writes += 1; self.push_calls.append(kw)
        if self.push_error: raise self.push_error
        return {"provider_transaction_id": "push-1",
                "provider_status": "pending"}


class FakeAssignedDwolla:
    """Mock Dwolla rail: pull/balance/credit legs + assigned interface."""
    def __init__(self, binding=True):
        self.writes = 0; self.credit_writes = 0; self.push_writes = 0
        self.push_calls = []; self.create_calls = []; self.binding = binding
    def available_cents(self): return None
    def pull(self, **kw):
        self.writes += 1
        return {"pull_transaction_id": "dw-debit-1", "pull_status": "pending"}
    def pull_evidence(self, txn):
        return {"pull_transaction_id": txn, "pull_status": "processed",
                "settled_at": None}
    def balance(self): return {"available_cents": 50000}
    def credit_to_mercury(self, **kw):
        self.credit_writes += 1
        return {"credit_id": "dw-credit-1", "credit_status": "pending"}
    def credit_status(self, credit_id):
        return {"credit_id": credit_id, "credit_status": "processed"}
    def token_configured(self): return self.binding
    def create_assigned_account(self, enrollment=None, *, idempotency_key):
        self.create_calls.append(idempotency_key)
        return {"provider_customer_id": "dw-cust-1",
                "funding_source_id": "dw-fs-1", "status": "verified"}
    def push(self, **kw):
        self.push_writes += 1; self.push_calls.append(kw)
        return {"provider_transaction_id": "dw-push-1",
                "provider_status": "pending"}


def make_assigned(plaid=None, mercury=None, **over):
    base = dict(assigned_account_enabled=True)
    base.update(over)
    return make(mercury=mercury, plaid=plaid or FakeAssignedPlaid(), **base)


def seeded_record(i, key, amount_cents=100, provider="plaid"):
    """A SEEDED operation + justified seed, inserted directly so the
    executor's own guards (not the command's) are what is tested."""
    record = {"idempotency_key": key, "request_hash": "h",
              "amount_cents": amount_cents, "method": "ach", "state": "SEEDED",
              "destination_last4": "9804",
              "pull_idempotency_key": derive_key(key, "pull"),
              "push_idempotency_key": derive_key(key, "push"),
              "pull_transaction_id": "pull-1", "pull_status": "settled",
              "sweep_reference": "sweep-1", "unknown_stage": None,
              "provider_transaction_id": None, "provider_status": None,
              "error": None, "created_date": "2026-12-18",
              "settled_observed_at": None, "claim_owner": None,
              "claim_expires_at": None, "next_attempt_at": None, "attempts": 0,
              "ledger_available_cents": None, "ledger_observed_at": None,
              "ledger_sweep_id": None, "ledger_sweep_status": None,
              "ledger_sweep_idempotency_key": None, "pull_provider": provider,
              "dwolla_balance_cents": None, "dwolla_observed_at": None,
              "dwolla_credit_id": None, "dwolla_credit_status": None,
              "dwolla_credit_idempotency_key": None}
    record, _ = i.store.insert(record, 10 ** 9)
    i.store.insert_seed({"master_key": key})
    return i.store.get(key)


class AssignedGateAndHealthTests(unittest.TestCase):
    def setUp(self):
        self.guard = patch.object(socket, "socket",
                                  side_effect=AssertionError("network escaped"))
        self.guard.start()
    def tearDown(self): self.guard.stop()

    def test_gate_defaults_off_caps_unchanged(self):
        cfg = Config()
        self.assertFalse(cfg.assigned_account_enabled)
        self.assertEqual(cfg.dwolla_push_destination_funding_source_id, "")
        self.assertEqual((cfg.per_transfer_cap_cents, cfg.daily_cap_cents),
                         (100, 100))
        app = (ROOT / "app.py").read_text()
        self.assertIn('"assigned_account_configured"', app)  # /health fields
        self.assertIn('"assigned_account_enabled"', app)

    def test_store_roundtrip(self):
        s = InMemoryStore()
        self.assertIsNone(s.get_assigned_account("plaid"))
        rec = s.put_assigned_account(
            {"provider": "plaid", "provider_customer_id": "a1",
             "funding_source_id": "a1", "status": "active",
             "created_at": "t0", "updated_at": "t0"})
        self.assertEqual(s.get_assigned_account("plaid"), rec)


class AssignedCreationTests(unittest.TestCase):
    def setUp(self):
        self.guard = patch.object(socket, "socket",
                                  side_effect=AssertionError("network escaped"))
        self.guard.start()
    def tearDown(self): self.guard.stop()

    def code(self, fn):
        with self.assertRaises(Refusal) as c: fn()
        return c.exception.code

    def test_create_via_mock_provider(self):
        i, m, p = make_assigned()
        rec = i.create_assigned_account("plaid", {"note": "enrollment"},
                                        idempotency_key="enroll-key-0001")
        self.assertEqual((rec["provider"], rec["provider_customer_id"],
                          rec["funding_source_id"], rec["status"]),
                         ("plaid", "acct-assigned", "acct-assigned", "active"))
        self.assertTrue(rec["created_at"] and rec["updated_at"])
        self.assertEqual(p.create_calls[0]["idempotency_key"], "enroll-key-0001")
        self.assertEqual(i.store.get_assigned_account("plaid"), rec)
        self.assertTrue(i.assigned_account_configured())
        self.assertTrue(i.assigned.configured("plaid"))

    def test_create_refused_when_gate_off(self):
        i, m, p = make_assigned(assigned_account_enabled=False)
        self.assertEqual(self.code(lambda: i.create_assigned_account(
            "plaid", {}, idempotency_key="enroll-key-0002")),
            "assigned_account_disabled")
        self.assertEqual(p.create_calls, [])
        self.assertIsNone(i.store.get_assigned_account("plaid"))

    def test_create_refused_without_token_binding(self):
        i, m, p = make_assigned(plaid=FakeAssignedPlaid(binding=False))
        self.assertEqual(self.code(lambda: i.create_assigned_account(
            "plaid", {}, idempotency_key="enroll-key-0003")),
            "token_binding_missing")
        self.assertEqual(p.create_calls, [])


class AssignedPushTests(unittest.TestCase):
    def setUp(self):
        self.guard = patch.object(socket, "socket",
                                  side_effect=AssertionError("network escaped"))
        self.guard.start()
    def tearDown(self): self.guard.stop()

    def code(self, fn):
        with self.assertRaises(Refusal) as c: fn()
        return c.exception.code

    def test_push_succeeds_through_assigned_binding_and_replays(self):
        i, m, p = make_assigned()
        i.create_assigned_account("plaid", {}, idempotency_key="enroll-key-0001")
        key = "assigned-happy-1"
        i.one_push_and_go(amount_cents=100, idempotency_key=key)
        i.advance(key, sweep_reference="sweep-1")
        cycle(i)  # worker seeds from settled evidence, then ONE assigned push
        r = i.get(key)
        self.assertEqual((r["state"], r["provider_transaction_id"]),
                         ("SUBMITTED", "push-1"))
        self.assertEqual(p.push_writes, 1)
        self.assertEqual(p.push_calls[0]["idempotency_key"],
                         derive_key(key, "push"))
        self.assertEqual(p.push_calls[0]["assigned_account"]
                         ["provider_customer_id"], "acct-assigned")
        self.assertEqual(m.writes, 0)  # the Mercury push is NOT used
        # replay at every level: no second provider write, original result
        cycle(i); cycle(i)
        out = i.assigned.execute_push(i.store.get(key))
        self.assertEqual(out["provider_transaction_id"], "push-1")
        self.assertEqual((p.push_writes, m.writes), (1, 0))

    def test_push_refused_no_assigned_account(self):
        i, m, p = make_assigned()
        key = "assigned-none-1"
        i.one_push_and_go(amount_cents=100, idempotency_key=key)
        i.advance(key, sweep_reference="sweep-1")
        cycle(i)  # seeds, then the assigned push is refused: record holds
        r = i.get(key)
        self.assertEqual(r["state"], "SEEDED")
        self.assertEqual((p.push_writes, m.writes), (0, 0))
        self.assertEqual(self.code(lambda: i.assigned.execute_push(r)),
                         "assigned_account_missing")
        self.assertEqual((p.push_writes, m.writes), (0, 0))

    def test_push_refused_no_token_binding(self):
        i, m, p = make_assigned()
        i.create_assigned_account("plaid", {}, idempotency_key="enroll-key-0001")
        p.binding = False  # binding removed from host settings afterwards
        r = seeded_record(i, "assigned-nobind-1")
        self.assertFalse(i.assigned_account_configured())
        self.assertEqual(self.code(lambda: i.assigned.execute_push(r)),
                         "token_binding_missing")
        self.assertEqual((p.push_writes, m.writes), (0, 0))

    def test_push_refused_gates_off(self):
        i, m, p = make_assigned()
        i.create_assigned_account("plaid", {}, idempotency_key="enroll-key-0001")
        r = seeded_record(i, "assigned-gates-1")
        for over, code in [(dict(assigned_account_enabled=False),
                            "assigned_account_disabled"),
                           (dict(push_enabled=False), "push_disabled"),
                           (dict(enabled=False), "disabled")]:
            cfg = Config(**{**i.cfg.__dict__, **over})
            i2 = Injector(cfg, i.store, m, p)
            self.assertEqual(self.code(lambda: i2.assigned.execute_push(r)), code)
        self.assertEqual((p.push_writes, m.writes), (0, 0))

    def test_push_refused_over_cap(self):
        i, m, p = make_assigned()
        i.create_assigned_account("plaid", {}, idempotency_key="enroll-key-0001")
        r = seeded_record(i, "assigned-cap-1", amount_cents=101)
        self.assertEqual(self.code(lambda: i.assigned.execute_push(r)),
                         "per_transfer_cap_exceeded")
        self.assertEqual((p.push_writes, m.writes), (0, 0))

    def test_push_ambiguous_blocks_unknown_and_never_resends(self):
        i, m, p = make_assigned(
            plaid=FakeAssignedPlaid(push_error=ProviderAmbiguous("timeout")))
        i.create_assigned_account("plaid", {}, idempotency_key="enroll-key-0001")
        r = seeded_record(i, "assigned-unk-1")
        out = i.assigned.execute_push(r)
        self.assertEqual((out["state"], out["unknown_stage"]),
                         ("UNKNOWN", "push"))
        cycle(i)
        self.assertEqual(p.push_writes, 1)  # never blindly resent
        self.assertEqual(m.writes, 0)

    def test_push_definite_is_rejected(self):
        i, m, p = make_assigned(plaid=FakeAssignedPlaid(
            push_error=ProviderDefinite("Plaid rejected with 400", 400)))
        i.create_assigned_account("plaid", {}, idempotency_key="enroll-key-0001")
        out = i.assigned.execute_push(seeded_record(i, "assigned-rej-1"))
        self.assertEqual(out["state"], "REJECTED")
        self.assertEqual((p.push_writes, m.writes), (1, 0))

    def test_gate_off_keeps_mercury_push_path(self):
        # ASSIGNED_ACCOUNT_ENABLED off (the shipped default): the
        # existing worker flow is unchanged and pushes through Mercury.
        i, m, p = make()  # test_injector.make: assigned gate off by default
        key = "assigned-off-1"
        i.one_push_and_go(amount_cents=100, idempotency_key=key)
        p.status = "settled"
        i.advance(key, sweep_reference="sweep-1")
        cycle(i)
        self.assertEqual(i.get(key)["state"], "SUBMITTED")
        self.assertEqual(m.writes, 1)

    def test_dwolla_assigned_push_end_to_end(self):
        cfg = Config(enabled=True, ach_pull_enabled=True, push_enabled=True,
                     worker_enabled=True, seeder_enabled=True,
                     per_transfer_cap_cents=100, daily_cap_cents=100,
                     mercury_api_token="x", mercury_source_account_id="src",
                     mercury_own_recipient_id="own",
                     plaid_client_id="c", plaid_secret="s",
                     plaid_access_token="a", plaid_account_id="acct",
                     plaid_legal_name="Meg", plaid_debit_ach_class="ppd",
                     ach_authorization_ref="consent-1",
                     pull_provider="dwolla", dwolla_enabled=True,
                     dwolla_pull_enabled=True, dwolla_key="k",
                     dwolla_secret="s", dwolla_customer_id="dw-cust-1",
                     dwolla_funding_source_id="dw-fs-1",
                     dwolla_mercury_funding_source_id="dw-fs-merc",
                     assigned_account_enabled=True)
        m = FakeMercury(); d = FakeAssignedDwolla()
        i = Injector(cfg, InMemoryStore(), m, FakeAssignedPlaid(), dwolla=d)
        rec = i.create_assigned_account("dwolla", {},
                                        idempotency_key="enroll-dw-0001")
        self.assertEqual((rec["provider_customer_id"], rec["status"]),
                         ("dw-cust-1", "verified"))
        self.assertTrue(i.assigned_account_configured())
        key = "assigned-dwolla-1"
        i.one_push_and_go(amount_cents=100, idempotency_key=key)
        cycle(i)  # settled -> ONE Dwolla credit to Mercury (still pending)
        self.assertEqual(i.get(key)["state"], "PULL_SETTLED")
        cycle(i)  # credit processed -> justified seed -> assigned push
        r = i.get(key)
        self.assertEqual((r["state"], r["provider_transaction_id"]),
                         ("SUBMITTED", "dw-push-1"))
        self.assertEqual(d.push_calls[0]["idempotency_key"],
                         derive_key(key, "push"))
        self.assertEqual((d.push_writes, m.writes), (1, 0))


class DwollaAssignedClientTests(unittest.TestCase):
    def setUp(self):
        self.guard = patch.object(socket, "socket",
                                  side_effect=AssertionError("network escaped"))
        self.guard.start()
    def tearDown(self): self.guard.stop()

    def client(self, handler, **over):
        base = dict(dwolla_key="k", dwolla_secret="s", dwolla_env="sandbox",
                    dwolla_customer_id="cust-1",
                    dwolla_balance_funding_source_id="fs-balance",
                    dwolla_push_destination_funding_source_id="fs-chase")
        base.update(over)
        c = DwollaPullClient(Config(**base))
        c._request = handler
        return c

    @staticmethod
    def transport(calls, expires_in=3600):
        def fake(method, url, body=None, form=None, headers=None):
            calls.append({"method": method, "url": url, "body": body,
                          "form": form, "headers": headers or {}})
            if url.endswith("/token"):
                return 200, ('{"access_token":"tok-1","expires_in":%d}'
                             % expires_in), {}
            if url.endswith("/customers") and method == "POST":
                return 201, "", {"Location": "https://api-sandbox.dwolla.com/customers/cust-new"}
            if url.endswith("/customers/cust-new") and method == "GET":
                return 200, '{"status":"verified"}', {}
            if url.endswith("/customers/cust-new/funding-sources"):
                return 201, "", {"Location": "https://api-sandbox.dwolla.com/funding-sources/fs-new"}
            if url.endswith("/transfers"):
                return 201, "", {"Location": "https://api-sandbox.dwolla.com/transfers/push-1"}
            raise AssertionError(f"unexpected Dwolla call: {method} {url}")
        return fake

    def test_token_fetch_cache_and_refresh(self):
        calls = []
        c = self.client(self.transport(calls))
        self.assertTrue(c.token_configured())
        self.assertEqual(c._token_value(), "tok-1")
        self.assertEqual(c._token_value(), "tok-1")  # cached: no refetch
        self.assertEqual(len([x for x in calls if x["url"].endswith("/token")]), 1)
        calls2 = []
        c2 = self.client(self.transport(calls2, expires_in=10))
        c2._token_value(); c2._token_value()  # inside the safety margin: refetched
        self.assertEqual(len([x for x in calls2 if x["url"].endswith("/token")]), 2)
        c3 = self.client(self.transport([]), dwolla_secret="")
        self.assertFalse(c3.token_configured())

    def test_create_assigned_account(self):
        calls = []
        c = self.client(self.transport(calls))
        out = c.create_assigned_account(
            {"customer": {"type": "business", "businessName": "TubeForge Digital"},
             "plaid_processor_token": "ptok-1"},
            idempotency_key="enroll-dw-0001")
        self.assertEqual(out, {"provider_customer_id": "cust-new",
                               "funding_source_id": "fs-new",
                               "status": "verified"})
        create = calls[1]
        self.assertEqual(create["body"], {"type": "business",
                                          "businessName": "TubeForge Digital"})
        self.assertEqual(create["headers"]["Idempotency-Key"], "enroll-dw-0001")
        fs = calls[2]
        self.assertTrue(fs["url"].endswith("/customers/cust-new/funding-sources"))
        self.assertEqual(fs["body"]["plaidToken"], "ptok-1")
        self.assertEqual(fs["headers"]["Idempotency-Key"], "enroll-dw-0001:fs")

    def test_push_through_assigned_account(self):
        calls = []
        c = self.client(self.transport(calls))
        out = c.push(assigned_account={"provider_customer_id": "cust-1"},
                     amount_cents=100,
                     idempotency_key=derive_key("master-0007", "push"))
        self.assertEqual(out, {"provider_transaction_id": "push-1",
                               "provider_status": "pending"})
        transfer = calls[-1]
        self.assertEqual(transfer["headers"]["Idempotency-Key"],
                         derive_key("master-0007", "push"))
        self.assertEqual(transfer["headers"]["Authorization"], "Bearer tok-1")
        self.assertTrue(transfer["body"]["_links"]["source"]["href"]
                        .endswith("/funding-sources/fs-balance"))
        self.assertTrue(transfer["body"]["_links"]["destination"]["href"]
                        .endswith("/funding-sources/fs-chase"))
        self.assertEqual(transfer["body"]["amount"],
                         {"currency": "USD", "value": "1.00"})

    def test_push_refused_before_write_without_destination(self):
        calls = []
        c = self.client(self.transport(calls),
                        dwolla_push_destination_funding_source_id="")
        with self.assertRaises(Refusal) as ctx:
            c.push(assigned_account={"provider_customer_id": "cust-1"},
                   amount_cents=100, idempotency_key="k" * 10)
        self.assertEqual(ctx.exception.code, "dwolla_push_destination_missing")
        self.assertEqual(calls, [])  # refused before ANY provider call


class PlaidAssignedClientTests(unittest.TestCase):
    def setUp(self):
        self.guard = patch.object(socket, "socket",
                                  side_effect=AssertionError("network escaped"))
        self.guard.start()
    def tearDown(self): self.guard.stop()

    def client(self, handler, **over):
        base = dict(plaid_client_id="c", plaid_secret="s",
                    plaid_access_token="a", plaid_account_id="acct",
                    plaid_legal_name="Meg", plaid_debit_ach_class="ppd")
        base.update(over)
        c = PlaidAchPullClient(Config(**base))
        c._request = handler
        return c

    def test_create_assigned_account_binds_linked_account(self):
        calls = []
        def fake(path, body):
            calls.append((path, body))
            return 200, '{"accounts":[{"account_id":"acct"}]}'
        c = self.client(fake)
        self.assertTrue(c.token_configured())
        out = c.create_assigned_account(idempotency_key="enroll-pl-0001")
        self.assertEqual(out, {"provider_customer_id": "acct",
                               "funding_source_id": "acct", "status": "active"})
        self.assertEqual(calls[0][0], "/accounts/get")  # read-only bind
        c2 = self.client(fake, plaid_access_token="")
        self.assertFalse(c2.token_configured())
        def missing(path, body):
            return 200, '{"accounts":[]}'
        with self.assertRaises(Refusal):
            self.client(missing).create_assigned_account(
                idempotency_key="enroll-pl-0002")

    def test_push_is_a_credit_through_the_assigned_token(self):
        calls = []
        def fake(path, body):
            calls.append((path, body))
            if path.endswith("authorization/create"):
                return 200, '{"authorization":{"id":"auth-1","decision":"approved"}}'
            return 200, ('{"transfer":{"id":"push-9","status":"pending",'
                         '"type":"credit","network":"ach","amount":"1.00"}}')
        c = self.client(fake)
        out = c.push(assigned_account={"provider_customer_id": "acct",
                                       "funding_source_id": "acct"},
                     amount_cents=100,
                     idempotency_key=derive_key("master-0008", "push"))
        self.assertEqual(out, {"provider_transaction_id": "push-9",
                               "provider_status": "pending"})
        self.assertEqual((calls[0][1]["type"], calls[0][1]["account_id"],
                          calls[0][1]["idempotency_key"]),
                         ("credit", "acct", derive_key("master-0008", "push")))
        self.assertEqual(calls[0][1]["access_token"], "a")  # the binding token
        self.assertEqual(calls[1][1]["authorization_id"], "auth-1")


if __name__ == "__main__":
    unittest.main()
