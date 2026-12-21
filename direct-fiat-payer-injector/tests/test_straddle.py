import pathlib, socket, unittest, urllib.error
from unittest.mock import patch

from injector.config import Config
from injector.core import Injector, derive_key
from injector.errors import ProviderAmbiguous, ProviderDefinite, Refusal
from injector.store import InMemoryStore
from injector.straddle import StraddleClient
from injector.worker import SeederWorker, justification_hash
from tests.test_injector import FakeMercury, FakePlaid, cycle, make

ROOT = pathlib.Path(__file__).resolve().parent.parent


class FakeStraddle:
    """Mock Straddle rail: charge pull, funding-event evidence,
    assigned-account interface (customer/paykey create + payout push)."""
    def __init__(self, status="pending", funding_statuses=(None,),
                 pull_error=None, binding=True, push_error=None):
        self.writes = 0; self.push_writes = 0; self.funding_reads = 0
        self.calls = []; self.push_calls = []; self.create_calls = []
        self.status = status
        self.funding_statuses = list(funding_statuses)
        self.pull_error = pull_error; self.binding = binding
        self.push_error = push_error
    def available_cents(self): return None  # Straddle cannot read the bank balance
    def pull(self, **kw):
        self.writes += 1; self.calls.append(kw)
        if self.pull_error: raise self.pull_error
        return {"pull_transaction_id": "straddle-charge-1",
                "pull_status": "created"}
    def pull_evidence(self, txn):
        return {"pull_transaction_id": txn, "pull_status": self.status,
                "settled_at": None}
    def pull_status(self, txn): return self.status
    def funding_evidence(self, charge_id):
        self.funding_reads += 1
        status = (self.funding_statuses.pop(0) if len(self.funding_statuses) > 1
                  else self.funding_statuses[0])
        if status is None:
            return {"funding_event_id": None, "funding_status": None,
                    "funding_amount_cents": None, "charge_status": self.status}
        return {"funding_event_id": "fe-1", "funding_status": status,
                "funding_amount_cents": 100, "charge_status": self.status}
    def token_configured(self): return self.binding
    def create_assigned_account(self, enrollment=None, *, idempotency_key):
        self.create_calls.append({"enrollment": enrollment,
                                  "idempotency_key": idempotency_key})
        return {"provider_customer_id": "straddle-cust-1",
                "funding_source_id": "paykey-1", "status": "verified"}
    def push(self, **kw):
        self.push_writes += 1; self.push_calls.append(kw)
        if self.push_error: raise self.push_error
        return {"provider_transaction_id": "straddle-payout-1",
                "provider_status": "created"}


def make_straddle(straddle=None, mercury=None, **over):
    base = dict(enabled=True, ach_pull_enabled=True, push_enabled=True,
                worker_enabled=True, seeder_enabled=True,
                per_transfer_cap_cents=100, daily_cap_cents=100,
                mercury_api_token="x", mercury_source_account_id="src",
                mercury_own_recipient_id="own",
                plaid_client_id="c", plaid_secret="s", plaid_access_token="a",
                plaid_account_id="acct", plaid_legal_name="Meg",
                plaid_debit_ach_class="ppd", ach_authorization_ref="consent-1",
                pull_provider="straddle", straddle_enabled=True,
                straddle_pull_enabled=True, straddle_api_key="k",
                straddle_customer_id="cust-1",
                straddle_paykey="paykey-token-1")
    base.update(over)
    mercury = mercury or FakeMercury()
    fake = straddle if straddle is not None else FakeStraddle()
    inj = Injector(Config(**base), InMemoryStore(), mercury, FakePlaid(),
                   straddle=fake)
    return inj, mercury, fake


class StraddleWorkerTests(unittest.TestCase):
    def setUp(self):
        self.guard = patch.object(socket, "socket",
                                  side_effect=AssertionError("network escaped"))
        self.guard.start()

    def tearDown(self):
        self.guard.stop()

    def test_new_gates_default_off(self):
        cfg = Config()
        self.assertFalse(cfg.straddle_enabled or cfg.straddle_pull_enabled)
        self.assertEqual(cfg.pull_provider, "plaid")
        self.assertEqual((cfg.straddle_env, cfg.straddle_api_key,
                          cfg.straddle_customer_id, cfg.straddle_paykey,
                          cfg.straddle_consent_type, cfg.straddle_device_ip),
                         ("sandbox", "", "", "", "internet", ""))
        self.assertEqual((cfg.per_transfer_cap_cents, cfg.daily_cap_cents), (100, 100))
        app = (ROOT / "app.py").read_text()
        self.assertIn('"straddle_enabled"', app)  # /health exposes the gates
        self.assertIn('"straddle_pull_enabled"', app)
        self.assertIn('"straddle_configured"', app)

    def test_straddle_gates_block_the_command(self):
        for over, code in [(dict(straddle_enabled=False), "disabled"),
                           (dict(straddle_pull_enabled=False), "pull_disabled")]:
            i, m, s = make_straddle(**over)
            with self.assertRaises(Refusal) as c:
                i.one_push_and_go(amount_cents=100, idempotency_key="straddle-gate-1")
            self.assertEqual(c.exception.code, code)
            self.assertEqual((s.writes, m.writes), (0, 0))

    def test_cap_refusal_before_any_write(self):
        i, m, s = make_straddle()
        with self.assertRaises(Refusal) as c:
            i.one_push_and_go(amount_cents=101, idempotency_key="straddle-cap-1")
        self.assertEqual(c.exception.code, "per_transfer_cap_exceeded")
        self.assertEqual((s.writes, m.writes), (0, 0))

    def test_end_to_end_worker_cycle_with_straddle_pull(self):
        i, m, s = make_straddle(straddle=FakeStraddle(
            funding_statuses=("pending", "paid")))
        key = "straddle-happy-1"
        r = i.one_push_and_go(amount_cents=100, idempotency_key=key)
        self.assertEqual((r["state"], r["pull_provider"]), ("PULL_PENDING", "straddle"))
        self.assertEqual((s.writes, m.writes), (1, 0))
        self.assertEqual(s.calls[0]["idempotency_key"], derive_key(key, "pull"))
        # replay while pending: original record, no second charge
        self.assertEqual(i.one_push_and_go(amount_cents=100, idempotency_key=key), r)
        self.assertEqual(s.writes, 1)
        s.status = "paid"  # the ACH debit funded
        cycle(i)  # settled -> funding event still pending -> NO seed yet
        r = i.get(key)
        self.assertEqual((r["state"], r["straddle_funding_event_id"],
                          r["straddle_funding_status"], r["seed"]),
                         ("PULL_SETTLED", "fe-1", "pending", None))
        self.assertEqual(m.writes, 0)
        cycle(i)  # funding event paid -> justified seed -> exactly one push
        r = i.get(key)
        self.assertEqual(r["state"], "SUBMITTED")
        seed = r["seed"]
        self.assertEqual((seed["sweep_reference"], seed["straddle_funding_event_id"],
                          seed["straddle_funding_status"],
                          seed["pull_transaction_id"], seed["settled_status"]),
                         ("fe-1", "fe-1", "paid", "straddle-charge-1", "paid"))
        self.assertTrue(seed["straddle_funding_observed_at"])
        self.assertEqual(seed["justification_hash"], justification_hash(seed))
        self.assertEqual(m.calls[0]["idempotency_key"], derive_key(key, "push"))
        for _ in range(3):  # replay + restarts: nothing duplicates
            cycle(i)
            i.one_push_and_go(amount_cents=100, idempotency_key=key)
        self.assertEqual((s.writes, m.writes, len(i.store.seeds)), (1, 1, 1))
        self.assertEqual(i.get(key)["seed"], seed)

    def test_failed_or_reversed_charge_never_seeds_or_pushes(self):
        for status in ("failed", "reversed", "cancelled"):
            i, m, s = make_straddle(straddle=FakeStraddle(status=status))
            key = f"straddle-{status}-1"
            i.one_push_and_go(amount_cents=100, idempotency_key=key)
            cycle(i); cycle(i)
            r = i.get(key)
            self.assertEqual(r["state"], "PULL_RETURNED")
            self.assertEqual((r["seed"], m.writes), (None, 0))

    def test_no_funding_event_yet_no_seed(self):
        i, m, s = make_straddle(straddle=FakeStraddle(status="paid"))
        i.one_push_and_go(amount_cents=100, idempotency_key="straddle-wait-1")
        cycle(i); cycle(i)
        r = i.get("straddle-wait-1")
        self.assertEqual(r["state"], "PULL_SETTLED")
        self.assertEqual((r["straddle_funding_event_id"], r["seed"], m.writes),
                         (None, None, 0))

    def test_failed_funding_event_never_seeds_or_pushes(self):
        i, m, s = make_straddle(straddle=FakeStraddle(
            status="paid", funding_statuses=("failed",)))
        i.one_push_and_go(amount_cents=100, idempotency_key="straddle-ffail-1")
        cycle(i); cycle(i); cycle(i)
        r = i.get("straddle-ffail-1")
        self.assertEqual(r["straddle_funding_status"], "failed")
        self.assertEqual((r["seed"], m.writes), (None, 0))
        self.assertNotEqual(r["state"], "SUBMITTED")

    def test_pull_unknown_blocks_and_never_resends(self):
        i, m, s = make_straddle(
            straddle=FakeStraddle(pull_error=ProviderAmbiguous("timeout")),
            daily_cap_cents=1000)
        r = i.one_push_and_go(amount_cents=100, idempotency_key="straddle-unk-1")
        self.assertEqual((r["state"], r["unknown_stage"]), ("UNKNOWN", "pull"))
        self.assertEqual(cycle(i)["claimed"], 0)  # UNKNOWN blocks the worker
        cycle(i)
        self.assertEqual(s.writes, 1)  # never blindly resent
        with self.assertRaises(Refusal) as c:
            i.one_push_and_go(amount_cents=50, idempotency_key="straddle-unk-2")
        self.assertEqual(c.exception.code, "unknown_blocking")
        self.assertEqual(m.writes, 0)

    def test_pull_definite_is_rejected(self):
        i, m, s = make_straddle(straddle=FakeStraddle(
            pull_error=ProviderDefinite("Straddle rejected with 400", 400)))
        r = i.one_push_and_go(amount_cents=100, idempotency_key="straddle-rej-1")
        self.assertEqual(r["state"], "REJECTED")
        self.assertEqual((r["seed"], m.writes, s.writes), (None, 0, 1))

    def test_assigned_push_runs_through_straddle_paykey(self):
        i, m, s = make_straddle(straddle=FakeStraddle(
            status="paid", funding_statuses=("paid",)),
            assigned_account_enabled=True)
        acct = i.create_assigned_account(
            "straddle", {"customer": {"name": "Meg"}},
            idempotency_key="straddle-enroll-1")
        self.assertEqual((acct["provider_customer_id"], acct["status"]),
                         ("straddle-cust-1", "verified"))
        self.assertTrue(i.assigned_account_configured())
        key = "straddle-assigned-1"
        i.one_push_and_go(amount_cents=100, idempotency_key=key)
        cycle(i)  # settled + funded -> seed -> assigned payout, no Mercury push
        r = i.get(key)
        self.assertEqual(r["state"], "SUBMITTED")
        self.assertEqual((s.push_writes, m.writes), (1, 0))
        self.assertEqual(s.push_calls[0]["idempotency_key"], derive_key(key, "push"))
        self.assertEqual(r["provider_transaction_id"], "straddle-payout-1")
        cycle(i)  # replay: no second payout
        self.assertEqual(s.push_writes, 1)

    def test_assigned_creation_gate_off_refuses(self):
        i, m, s = make_straddle()  # assigned_account_enabled defaults False
        with self.assertRaises(Refusal) as c:
            i.create_assigned_account("straddle", {"customer": {"name": "Meg"}},
                                      idempotency_key="straddle-enroll-2")
        self.assertEqual(c.exception.code, "assigned_account_disabled")
        self.assertEqual(s.create_calls, [])


class StraddleClientTests(unittest.TestCase):
    def setUp(self):
        self.guard = patch.object(socket, "socket",
                                  side_effect=AssertionError("network escaped"))
        self.guard.start()

    def tearDown(self):
        self.guard.stop()

    def client(self, handler, **over):
        base = dict(straddle_api_key="key-1", straddle_env="sandbox",
                    straddle_customer_id="cust-1",
                    straddle_paykey="paykey-token-1")
        base.update(over)
        c = StraddleClient(Config(**base))
        c._request = lambda *a, **k: handler(*a, **k)[:2]  # (status, text)
        return c

    @staticmethod
    def transport(calls, charge_status="created", funding_ids=("fe-1",),
                  funding_status="paid", payments_include_charge=True):
        def fake(method, url, body=None, headers=None):
            calls.append({"method": method, "url": url, "body": body,
                          "headers": headers or {}})
            def env(data): return '{"data": %s}' % data
            if url.endswith("/v1/customers") and method == "POST":
                return 201, env('{"id":"cust-1","status":"review"}'), {}
            if "/v1/customers/" in url:
                return 200, env('{"id":"cust-1","status":"verified"}'), {}
            if url.endswith("/v1/bridge/sessions"):
                return 200, env('{"bridge_token":"bt-1"}'), {}
            if url.endswith("/v1/bridge/quiltt"):
                return 201, env('{"id":"paykey-1","status":"active",'
                                '"source":"quiltt","paykey":"paykey-token-1"}'), {}
            if url.endswith("/v1/charges") and method == "POST":
                return 201, env('{"id":"charge-1","status":"%s","amount":100,'
                                '"currency":"USD","funding_ids":[]}'
                                % charge_status), {}
            if "/v1/charges/" in url:
                return 200, env('{"id":"charge-1","status":"paid","amount":100,'
                                '"currency":"USD","funding_ids":%s}'
                                % ('["fe-1"]' if funding_ids else '[]')), {}
            if url.endswith("/v1/payouts"):
                return 201, env('{"id":"payout-1","status":"created","amount":100,'
                                '"currency":"USD"}'), {}
            if "/v1/funding_events/" in url:
                return 200, env('{"id":"fe-1","status":"%s","amount":100,'
                                '"event_type":"charge_deposit",'
                                '"direction":"deposit"}' % funding_status), {}
            if "/v1/funding_event_payments/" in url:
                payments = ('[{"id":"charge-1","type":"charge","status":"paid",'
                            '"amount":100}]' if payments_include_charge else '[]')
                return 200, env(payments), {}
            if url.endswith("/v1/funding_events"):
                return 200, env('[{"id":"fe-1","status":"paid","amount":100}]'), {}
            raise AssertionError(f"unexpected Straddle call: {method} {url}")
        return fake

    def test_charge_create_headers_body_and_evidence(self):
        calls = []
        c = self.client(self.transport(calls))
        out = c.pull(amount_cents=100,
                     idempotency_key=derive_key("master-0101", "pull"))
        self.assertEqual(out, {"pull_transaction_id": "charge-1",
                               "pull_status": "created"})
        self.assertTrue(calls[0]["url"].startswith("https://sandbox.straddle.com"))
        charge = calls[0]
        self.assertEqual(charge["headers"]["Authorization"], "Bearer key-1")
        self.assertEqual(charge["headers"]["Idempotency-Key"],
                         derive_key("master-0101", "pull")[:40])
        self.assertEqual(charge["body"]["paykey"], "paykey-token-1")
        self.assertEqual(charge["body"]["amount"], 100)  # integer cents
        self.assertEqual(charge["body"]["currency"], "USD")
        self.assertEqual(charge["body"]["consent_type"], "internet")
        self.assertEqual(charge["body"]["config"],
                         {"balance_check": "disabled"})
        self.assertEqual(charge["body"]["external_id"],
                         derive_key("master-0101", "pull"))
        ev = c.pull_evidence("charge-1")
        self.assertEqual((ev["pull_status"], ev["settled_at"]), ("paid", None))
        self.assertIsNone(c.available_cents())  # no bank-balance read on this rail

    def test_funding_evidence_links_charge_to_deposit_event(self):
        calls = []
        c = self.client(self.transport(calls))
        ev = c.funding_evidence("charge-1")
        self.assertEqual((ev["funding_event_id"], ev["funding_status"],
                          ev["funding_amount_cents"], ev["charge_status"]),
                         ("fe-1", "paid", 100, "paid"))
        # a deposit event that does NOT contain this charge is not evidence
        calls2 = []
        c2 = self.client(self.transport(calls2, payments_include_charge=False))
        ev2 = c2.funding_evidence("charge-1")
        self.assertEqual((ev2["funding_event_id"], ev2["funding_status"]),
                         (None, None))
        # no funding ids yet: still waiting, not an error
        calls3 = []
        c3 = self.client(self.transport(calls3, funding_ids=()))
        self.assertIsNone(c3.funding_evidence("charge-1")["funding_event_id"])
        self.assertEqual(len(c3.list_funding_events()), 1)

    def test_customer_bridge_session_and_paykey_from_quiltt_token(self):
        calls = []
        c = self.client(self.transport(calls))
        cust = c.create_customer({"name": "Meg", "type": "individual"},
                                 idempotency_key="enroll-1")
        self.assertEqual(cust["id"], "cust-1")
        session = c.create_bridge_session("cust-1", idempotency_key="enroll-2")
        self.assertEqual(session["bridge_token"], "bt-1")
        self.assertEqual(calls[1]["body"], {"customer_id": "cust-1"})
        paykey = c.create_paykey_from_token("cust-1", "quiltt-token-1",
                                            idempotency_key="enroll-3")
        self.assertEqual((paykey["id"], paykey["status"], paykey["source"]),
                         ("paykey-1", "active", "quiltt"))
        bridge = calls[2]
        self.assertTrue(bridge["url"].endswith("/v1/bridge/quiltt"))
        self.assertEqual(bridge["body"], {"customer_id": "cust-1",
                                          "quiltt_token": "quiltt-token-1"})
        self.assertEqual(bridge["headers"]["Idempotency-Key"], "enroll-3")

    def test_payout_and_assigned_account_interfaces(self):
        calls = []
        c = self.client(self.transport(calls))
        out = c.create_payout(paykey="paykey-token-1", amount_cents=100,
                              idempotency_key=derive_key("master-0102", "push"))
        self.assertEqual((out["id"], out["status"]), ("payout-1", "created"))
        acct = c.create_assigned_account(
            {"customer": {"name": "Meg"}, "quiltt_token": "quiltt-token-1"},
            idempotency_key="enroll-9")
        # identifiers + status only: the paykey token value never surfaces
        self.assertEqual(acct, {"provider_customer_id": "cust-1",
                                "funding_source_id": "paykey-1",
                                "status": "verified"})
        pushed = c.push(assigned_account=acct, amount_cents=100,
                        idempotency_key=derive_key("master-0103", "push"))
        self.assertEqual(pushed, {"provider_transaction_id": "payout-1",
                                  "provider_status": "created"})
        self.assertTrue(c.token_configured())

    def test_write_failure_semantics(self):
        def with_response(response):
            def fake(method, url, body=None, headers=None):
                out = response(method, url) if callable(response) else response
                return out[0], out[1]  # Straddle transport: (status, text)
            return fake
        c = self.client(with_response((400, '{"error":{"detail":"bad"}}', {})))
        with self.assertRaises(ProviderDefinite):
            c.pull(amount_cents=100, idempotency_key="k" * 10)
        c = self.client(with_response((503, '{}', {})))
        with self.assertRaises(ProviderAmbiguous):
            c.pull(amount_cents=100, idempotency_key="k" * 10)
        c = self.client(with_response((201, '{"meta":{}}', {})))  # no data envelope
        with self.assertRaises(ProviderAmbiguous):
            c.pull(amount_cents=100, idempotency_key="k" * 10)
        c = self.client(with_response((201, '{"data":{"id":"charge-1",'
                                       '"status":"created","amount":999,'
                                       '"currency":"USD"}}', {})))  # wrong amount
        with self.assertRaises(ProviderAmbiguous):
            c.pull(amount_cents=100, idempotency_key="k" * 10)
        def boom(method, url, body=None, headers=None):
            raise urllib.error.URLError("down")
        c = self.client(boom)
        with self.assertRaises(ProviderAmbiguous):
            c.pull(amount_cents=100, idempotency_key="k" * 10)
        # reads fail as Refusal, before any write
        c = self.client(with_response((500, '{}', {})))
        with self.assertRaises(Refusal):
            c.get_charge("charge-1")
        # no paykey configured: Refusal before ANY request is made
        calls = []
        c = self.client(self.transport(calls), straddle_paykey="")
        with self.assertRaises(Refusal) as ctx:
            c.pull(amount_cents=100, idempotency_key="k" * 10)
        self.assertEqual(ctx.exception.code, "straddle_paykey_missing")
        self.assertEqual(calls, [])


if __name__ == "__main__":
    unittest.main()
