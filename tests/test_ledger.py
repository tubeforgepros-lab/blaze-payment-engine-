import pathlib, socket, unittest, urllib.error
from unittest.mock import patch

from injector.config import Config
from injector.core import derive_key
from injector.errors import ProviderAmbiguous, ProviderDefinite, Refusal
from injector.ledger import PlaidLedgerClient
from injector.worker import justification_hash
from tests.test_injector import FakeMercury, FakePlaid, cycle, make

ROOT = pathlib.Path(__file__).resolve().parent.parent


class FakeLedger:
    """Mock Plaid Ledger: balance read, one withdraw write, sweep reads."""
    def __init__(self, available=50000, statuses=("settled",),
                 withdraw_status="pending", withdraw_error=None):
        self.available = available; self.writes = 0; self.reads = 0
        self.status_reads = 0; self.calls = []
        self.statuses = list(statuses); self.withdraw_status = withdraw_status
        self.withdraw_error = withdraw_error
    def balance(self):
        self.reads += 1
        return {"ledger_id": "ledger-1", "available_cents": self.available,
                "pending_cents": 0}
    def withdraw(self, *, amount_cents, idempotency_key):
        self.writes += 1; self.calls.append(
            {"amount_cents": amount_cents, "idempotency_key": idempotency_key})
        if self.withdraw_error: raise self.withdraw_error
        return {"sweep_id": "sweep-1", "sweep_status": self.withdraw_status,
                "sweep_amount_cents": amount_cents}
    def sweep_status(self, sweep_id):
        self.status_reads += 1
        status = self.statuses.pop(0) if len(self.statuses) > 1 else self.statuses[0]
        return {"sweep_id": sweep_id, "sweep_status": status,
                "sweep_amount_cents": 100}


def make_ledger(ledger=None, **over):
    over.setdefault("ledger_orchestration_enabled", True)
    i, m, p = make(plaid=FakePlaid(status="settled"), **over)
    i.ledger = ledger if ledger is not None else FakeLedger()
    return i, m, p, i.ledger


class LedgerWorkerTests(unittest.TestCase):
    def setUp(self):
        self.guard = patch.object(socket, "socket",
                                  side_effect=AssertionError("network escaped"))
        self.guard.start()

    def tearDown(self):
        self.guard.stop()

    def test_new_gates_default_off(self):
        cfg = Config()
        self.assertFalse(cfg.ledger_orchestration_enabled or cfg.ledger_sweep_enabled)
        self.assertEqual((cfg.plaid_ledger_id, cfg.plaid_sweep_funding_account_id,
                          cfg.plaid_ledger_withdraw_network), ("", "", "ach"))
        app = (ROOT / "app.py").read_text()
        self.assertIn('"ledger_orchestration_enabled"', app)  # /health exposes gates
        self.assertIn('"ledger_sweep_enabled"', app)

    def test_orchestration_off_old_behavior_unchanged(self):
        i, m, p = make(plaid=FakePlaid(status="settled"))  # orchestration off
        led = FakeLedger(); i.ledger = led
        i.one_push_and_go(amount_cents=100, idempotency_key="ledger-off-1")
        i.advance("ledger-off-1", sweep_reference="manual-sweep-1")
        cycle(i)
        r = i.get("ledger-off-1")
        self.assertEqual(r["state"], "SUBMITTED")
        self.assertEqual(r["seed"]["sweep_reference"], "manual-sweep-1")
        self.assertIsNone(r["seed"]["ledger_sweep_id"])  # no Ledger evidence
        self.assertEqual((led.reads, led.writes), (0, 0))  # Ledger never touched

    def test_orchestration_on_sweep_off_is_read_only(self):
        i, m, p, led = make_ledger(ledger_sweep_enabled=False)
        i.one_push_and_go(amount_cents=100, idempotency_key="ledger-ro-1")
        cycle(i); cycle(i)
        r = i.get("ledger-ro-1")
        self.assertEqual(r["state"], "PULL_SETTLED")
        self.assertEqual(r["ledger_available_cents"], 50000)  # tracked
        self.assertEqual((led.writes, led.status_reads), (0, 0))  # never writes
        self.assertGreaterEqual(led.reads, 1)
        self.assertEqual((r["seed"], m.writes), (None, 0))

    def test_ledger_balance_short_no_sweep_no_seed(self):
        i, m, p, led = make_ledger(FakeLedger(available=50),
                                   ledger_sweep_enabled=True)
        i.one_push_and_go(amount_cents=100, idempotency_key="ledger-short-1")
        cycle(i); cycle(i)
        r = i.get("ledger-short-1")
        self.assertEqual(r["ledger_available_cents"], 50)
        self.assertEqual((led.writes, r["seed"], m.writes), (0, None, 0))
        led.available = 50000  # money reaches the Ledger: stage proceeds
        cycle(i); cycle(i)
        self.assertEqual(i.get("ledger-short-1")["state"], "SUBMITTED")
        self.assertEqual(led.writes, 1)

    def test_sweep_once_across_replay_and_seed_carries_ledger_evidence(self):
        i, m, p, led = make_ledger(FakeLedger(statuses=("pending", "settled")),
                                   ledger_sweep_enabled=True)
        key = "ledger-happy-1"
        i.one_push_and_go(amount_cents=100, idempotency_key=key)
        cycle(i)  # settled -> Ledger balance -> ONE withdraw (pending)
        r = i.get(key)
        self.assertEqual((r["state"], r["ledger_sweep_id"], r["ledger_sweep_status"]),
                         ("PULL_SETTLED", "sweep-1", "pending"))
        self.assertEqual(led.calls[0]["idempotency_key"], derive_key(key, "sweep"))
        cycle(i)  # sweep still pending: no seed, no second withdraw
        self.assertEqual((led.writes, i.get(key)["seed"]), (1, None))
        cycle(i)  # sweep settled -> justified seed -> one push
        r = i.get(key)
        self.assertEqual(r["state"], "SUBMITTED")
        seed = r["seed"]
        self.assertEqual((seed["sweep_reference"], seed["ledger_sweep_id"],
                          seed["ledger_sweep_status"], seed["ledger_available_cents"]),
                         ("sweep-1", "sweep-1", "settled", 50000))
        self.assertTrue(seed["ledger_observed_at"])
        self.assertEqual(seed["justification_hash"], justification_hash(seed))
        for _ in range(3):  # replay + restarts: nothing duplicates
            cycle(i)
            i.one_push_and_go(amount_cents=100, idempotency_key=key)
        self.assertEqual((led.writes, p.writes, m.writes, len(i.store.seeds)),
                         (1, 1, 1, 1))
        self.assertEqual(i.get(key)["seed"], seed)

    def test_sweep_failed_or_returned_never_seeds_or_pushes(self):
        for status in ("failed", "returned"):
            i, m, p, led = make_ledger(FakeLedger(statuses=(status,)),
                                       ledger_sweep_enabled=True)
            key = f"ledger-{status}-1"
            i.one_push_and_go(amount_cents=100, idempotency_key=key)
            cycle(i); cycle(i); cycle(i)
            r = i.get(key)
            self.assertEqual(r["ledger_sweep_status"], status)
            self.assertEqual((r["seed"], m.writes), (None, 0))
            self.assertNotEqual(r["state"], "SUBMITTED")

    def test_ledger_write_unknown_blocks_worker_and_never_resends(self):
        i, m, p, led = make_ledger(
            FakeLedger(withdraw_error=ProviderAmbiguous("timeout")),
            ledger_sweep_enabled=True, daily_cap_cents=1000)
        i.one_push_and_go(amount_cents=100, idempotency_key="ledger-unk-1")
        cycle(i)
        r = i.get("ledger-unk-1")
        self.assertEqual((r["state"], r["unknown_stage"]), ("UNKNOWN", "ledger_sweep"))
        self.assertEqual(cycle(i)["claimed"], 0)  # UNKNOWN blocks the worker
        cycle(i)
        self.assertEqual(led.writes, 1)  # never blindly resent
        with self.assertRaises(Refusal) as c:
            i.one_push_and_go(amount_cents=50, idempotency_key="ledger-unk-2")
        self.assertEqual(c.exception.code, "unknown_blocking")
        self.assertEqual(m.writes, 0)

    def test_ledger_write_definite_is_rejected(self):
        i, m, p, led = make_ledger(
            FakeLedger(withdraw_error=ProviderDefinite("Plaid Ledger rejected with 400", 400)),
            ledger_sweep_enabled=True)
        i.one_push_and_go(amount_cents=100, idempotency_key="ledger-rej-1")
        cycle(i)
        r = i.get("ledger-rej-1")
        self.assertEqual(r["state"], "REJECTED")
        self.assertEqual((r["seed"], m.writes, led.writes), (None, 0, 1))


class LedgerClientTests(unittest.TestCase):
    def setUp(self):
        self.guard = patch.object(socket, "socket",
                                  side_effect=AssertionError("network escaped"))
        self.guard.start()

    def tearDown(self):
        self.guard.stop()

    def client(self, handler, **over):
        base = dict(plaid_client_id="c", plaid_secret="s")
        base.update(over)
        c = PlaidLedgerClient(Config(**base))
        c._request = handler
        return c

    def test_documented_endpoints_and_sweep_key(self):
        calls = []
        def fake(path, body):
            calls.append((path, body))
            if path == "/transfer/ledger/get":
                return 200, '{"ledger_id":"ledger-1","balance":{"available":"500.00","pending":"1.00"}}'
            if path == "/transfer/ledger/withdraw":
                return 200, '{"sweep":{"id":"sweep-1","status":"pending","amount":"1.00","iso_currency_code":"USD"}}'
            return 200, '{"sweep":{"id":"sweep-1","status":"settled","amount":"1.00","iso_currency_code":"USD"}}'
        c = self.client(fake)
        bal = c.balance()
        self.assertEqual((bal["available_cents"], bal["pending_cents"]), (50000, 100))
        out = c.withdraw(amount_cents=100, idempotency_key=derive_key("master-0002", "sweep"))
        self.assertEqual((out["sweep_id"], out["sweep_status"]), ("sweep-1", "pending"))
        body = calls[1][1]
        self.assertEqual((body["amount"], body["network"], body["description"]),
                         ("1.00", "ach", "1PushAndGo"))
        self.assertEqual(body["idempotency_key"], derive_key("master-0002", "sweep"))
        self.assertNotIn("funding_account_id", body)  # blank = Ledger's own account
        self.assertEqual(c.sweep_status("sweep-1")["sweep_status"], "settled")
        self.assertEqual([p for p, _ in calls],
                         ["/transfer/ledger/get", "/transfer/ledger/withdraw",
                          "/transfer/sweep/get"])

    def test_write_failure_semantics(self):
        c = self.client(lambda path, body: (400, '{"error_code":"X"}'))
        with self.assertRaises(ProviderDefinite):
            c.withdraw(amount_cents=100, idempotency_key="k" * 10)
        c = self.client(lambda path, body: (503, '{}'))
        with self.assertRaises(ProviderAmbiguous):
            c.withdraw(amount_cents=100, idempotency_key="k" * 10)
        def boom(path, body): raise urllib.error.URLError("down")
        c = self.client(boom)
        with self.assertRaises(ProviderAmbiguous):
            c.withdraw(amount_cents=100, idempotency_key="k" * 10)
        with self.assertRaises(Refusal):  # reads fail as Refusal, before any write
            c.balance()


if __name__ == "__main__":
    unittest.main()
