import pathlib, socket, unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

from injector.errors import ProviderAmbiguous, Refusal
from injector.worker import SeederWorker, justification_hash
from tests.test_injector import FakeMercury, FakePlaid, cycle, make

ROOT = pathlib.Path(__file__).resolve().parent.parent


def settled(key="worker-0001", **kw):
    i, m, p = make(plaid=FakePlaid(status="settled"), **kw)
    i.one_push_and_go(amount_cents=100, idempotency_key=key)
    i.advance(key, sweep_reference="sweep-1")
    return i, m, p


class WorkerTests(unittest.TestCase):
    def setUp(self):
        self.guard = patch.object(socket, "socket",
                                  side_effect=AssertionError("network escaped"))
        self.guard.start()

    def tearDown(self):
        self.guard.stop()

    def test_worker_and_seeder_gates(self):
        i, m, p = settled(worker_enabled=False)
        self.assertEqual(SeederWorker(i).run_cycle()["result"], "worker_disabled")
        self.assertEqual((i.get("worker-0001")["seed"], m.writes), (None, 0))
        i, m, p = make(plaid=FakePlaid(status="settled"), seeder_enabled=False)
        i.one_push_and_go(amount_cents=100, idempotency_key="worker-0002")
        cycle(i)  # polls read-only, never seeds
        r = i.get("worker-0002")
        self.assertEqual((r["state"], r["seed"], m.writes), ("PULL_SETTLED", None, 0))

    def test_justified_seed_exactly_once_across_restart(self):
        i, m, p = settled()
        cycle(i)
        seed = i.get("worker-0001")["seed"]
        self.assertEqual(seed["master_key"], "worker-0001")
        self.assertEqual((seed["pull_transaction_id"], seed["amount_cents"],
                          seed["settled_status"], seed["sweep_reference"],
                          seed["mercury_available_cents"]),
                         ("pull-1", 100, "settled", "sweep-1", 50000))
        self.assertTrue(seed["settled_observed_at"] and seed["balance_observed_at"])
        self.assertEqual(seed["justification_hash"], justification_hash(seed))
        for _ in range(3):  # replay + fresh workers (restart): nothing duplicates
            cycle(i)
            i.one_push_and_go(amount_cents=100, idempotency_key="worker-0001")
        self.assertEqual((p.writes, m.writes, len(i.store.seeds)), (1, 1, 1))
        self.assertEqual(i.get("worker-0001")["seed"], seed)

    def test_no_evidence_no_seed_and_manual_seed_refused(self):
        i, m, p = make(plaid=FakePlaid(status="returned"))
        i.one_push_and_go(amount_cents=100, idempotency_key="worker-0003")
        cycle(i)
        self.assertEqual((i.get("worker-0003")["state"],
                          i.get("worker-0003")["seed"], m.writes),
                         ("PULL_RETURNED", None, 0))
        i, m, p = make(plaid=FakePlaid(status="settled"))  # no sweep reference
        i.one_push_and_go(amount_cents=100, idempotency_key="worker-0004")
        cycle(i)
        self.assertIsNone(i.get("worker-0004")["seed"])
        with self.assertRaises(Refusal) as c:
            i.seed("worker-0004", amount_cents=100)
        self.assertEqual(c.exception.code, "authoritative_seeder_only")
        app = (ROOT / "app.py").read_text()
        self.assertNotIn("/seed", app)  # no seed endpoint at all
        callers = [f.name for f in (ROOT / "injector").glob("*.py")
                   if ".insert_seed(" in f.read_text()]
        self.assertEqual(callers, ["worker.py"])  # only the worker seeds

    def test_unknown_blocks_worker_and_cycle_lock(self):
        i, m, p = make(plaid=FakePlaid(status="settled",
                                       pull_error=ProviderAmbiguous("timeout")),
                       daily_cap_cents=1000)
        i.one_push_and_go(amount_cents=100, idempotency_key="worker-0005")
        self.assertEqual(i.get("worker-0005")["state"], "UNKNOWN")
        self.assertEqual(cycle(i)["claimed"], 0)
        self.assertEqual(m.writes, 0)
        i, m, p = settled("worker-0006")
        with i.store.worker_cycle_lock() as got:
            self.assertTrue(got)
            self.assertEqual(SeederWorker(i).run_cycle()["result"],
                             "cycle_lock_held_elsewhere")

    def test_lease_and_backoff(self):
        i, m, p = make()  # pull stays pending
        i.one_push_and_go(amount_cents=100, idempotency_key="worker-0007")
        t0 = datetime.now(timezone.utc)
        w = SeederWorker(i, clock=lambda: t0)
        self.assertEqual(w.run_cycle()["claimed"], 1)
        r = i.store.get("worker-0007")
        self.assertEqual(r["attempts"], 1)
        self.assertGreater(r["next_attempt_at"], t0.isoformat())  # backed off
        self.assertEqual(w.run_cycle()["claimed"], 0)  # not due yet
        later = t0 + timedelta(hours=2)
        self.assertEqual(SeederWorker(i, clock=lambda: later).run_cycle()["claimed"], 1)
        # a live lease is respected; an expired lease is reclaimed
        i.store.update("worker-0007", next_attempt_at=None, claim_owner="other",
                       claim_expires_at=(later + timedelta(hours=1)).isoformat())
        self.assertEqual(SeederWorker(i, clock=lambda: later).run_cycle()["claimed"], 0)
        after = later + timedelta(hours=2)
        self.assertEqual(SeederWorker(i, clock=lambda: after).run_cycle()["claimed"], 1)

    def test_status_and_graceful_stop(self):
        i, m, p = settled("worker-0008")
        w = SeederWorker(i)
        w.run_cycle()
        s = w.status()
        self.assertEqual((s["worker_enabled"], s["seeder_enabled"], s["cycles"]),
                         (True, True, 1))
        w.stop()
        w.run_forever()  # returns at once
        self.assertTrue(w.status()["stopped"])


if __name__ == "__main__":
    unittest.main()
