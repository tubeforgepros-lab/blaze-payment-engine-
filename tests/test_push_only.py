"""Push-only mode (PUSH_ONLY_MODE, default OFF): the injector is
taga-tulak, hindi taga-hatak -- it pushes only and never pulls.

Mode ON, covered here:
  - pull initiation is refused at every entry point (core command,
    ledger orchestrator authorize/begin_pull) before any provider
    call, record, or journal posting;
  - the worker executes ONLY the push leg (never polls, never
    seeds);
  - the ledger orchestrator's push runs only against the settled
    pool balance derived from the journal: over-balance refuses,
    within-balance succeeds via the injected rail, replay returns
    the original record, UNKNOWN is never resent;
  - Nacha composition is credit-only, and composing a debit (225)
    batch in this mode is refused.
Mode OFF: the whole pre-existing suite is the regression proof;
this file adds the config default and the push-only entry point's
own refusal.
"""
import json, os, socket, tempfile, unittest
from dataclasses import replace
from unittest.mock import patch

from injector.config import Config
from injector.core import derive_key
from injector.double_entry import Ledger, LedgerOrchestrator
from injector.errors import ProviderAmbiguous, ProviderDefinite, Refusal
from injector.nacha import build_file_payload
from injector.store import InMemoryStore
from injector.worker import SeederWorker
from tests.test_double_entry import FakeRail
from tests.test_injector import FakeMercury, FakePlaid, cycle, make
from tests.test_nacha import FakeAchTransport, fixture_inputs, live_cfg, originator

PUSH_KEY = "push-only-key-001"
REPLENISH_KEY = "replenish-key-001"
EVIDENCE = "settled funding event fe-1234567890"


def mode_on_cfg(**over):
    base = dict(ledger_enabled=True, ledger_orchestrator_enabled=True,
                push_only_mode=True)
    base.update(over)
    return replace(Config(), **base)


def settled_ledger(amount=100_000, rail="straddle", **over):
    """A ledger whose pool holds ONLY settled funds, recorded via
    the existing evidence-gated replenishment path."""
    led = Ledger(mode_on_cfg(**over))
    led.record_replenishment(amount_cents=amount, master_key=REPLENISH_KEY,
                             rail=rail, evidence=EVIDENCE)
    return led


class PushOnlyConfigTests(unittest.TestCase):
    def test_default_off(self):
        self.assertFalse(Config().push_only_mode)

    def test_from_env(self):
        with patch.dict(os.environ, {"PUSH_ONLY_MODE": "true"}, clear=False):
            self.assertTrue(Config.from_env().push_only_mode)
        with patch.dict(os.environ, {"PUSH_ONLY_MODE": "false"}, clear=False):
            self.assertFalse(Config.from_env().push_only_mode)


class PushOnlyOrchestratorRefusalTests(unittest.TestCase):
    def setUp(self):
        self.guard = patch.object(socket, "socket",
                                  side_effect=AssertionError("network escaped"))
        self.guard.start()

    def tearDown(self):
        self.guard.stop()

    def test_authorize_and_begin_pull_refused_no_calls_no_postings(self):
        rail = FakeRail()
        led = Ledger(mode_on_cfg())
        led.open_pool(amount_cents=100_000, master_key="opening-key-001")
        orch = LedgerOrchestrator(led.cfg, led, rail=rail)
        entries_before = len(led.entries())
        with self.assertRaises(Refusal) as c:
            orch.authorize(master_key=PUSH_KEY, amount_cents=100, rail="straddle")
        self.assertEqual(c.exception.code, "push_only_mode")
        with self.assertRaises(Refusal) as c:
            orch.begin_pull(PUSH_KEY)
        self.assertEqual(c.exception.code, "push_only_mode")
        self.assertEqual(rail.pulls, [])          # zero provider calls
        self.assertEqual(rail.pushes, [])
        self.assertEqual(len(led.entries()), entries_before)  # zero postings
        self.assertEqual(orch.records, {})        # zero records

    def test_execute_settled_push_requires_the_mode(self):
        led = Ledger(replace(Config(), ledger_enabled=True,
                             ledger_orchestrator_enabled=True))
        orch = LedgerOrchestrator(led.cfg, led, rail=FakeRail())
        with self.assertRaises(Refusal) as c:
            orch.execute_settled_push(master_key=PUSH_KEY, amount_cents=100,
                                      rail="straddle")
        self.assertEqual(c.exception.code, "push_only_disabled")


class PushOnlyPushTests(unittest.TestCase):
    def setUp(self):
        self.guard = patch.object(socket, "socket",
                                  side_effect=AssertionError("network escaped"))
        self.guard.start()

    def tearDown(self):
        self.guard.stop()

    def test_over_balance_push_refused_before_anything(self):
        rail = FakeRail()
        led = settled_ledger(500)
        orch = LedgerOrchestrator(led.cfg, led, rail=rail)
        with self.assertRaises(Refusal) as c:
            orch.execute_settled_push(master_key=PUSH_KEY, amount_cents=501,
                                      rail="straddle")
        self.assertEqual(c.exception.code, "insufficient_settled_balance")
        self.assertEqual(rail.pushes, [])                 # zero provider calls
        self.assertEqual(len(led.entries()), 1)           # replenishment only
        self.assertNotIn(PUSH_KEY, orch.records)          # zero records
        self.assertEqual(led.balance("blaze_pool"), 500)  # pool untouched

    def test_push_within_settled_balance_succeeds_and_replays(self):
        rail = FakeRail()
        store = InMemoryStore()
        led = settled_ledger(100_000)
        orch = LedgerOrchestrator(led.cfg, led, rail=rail, audit_store=store)
        r = orch.execute_settled_push(master_key=PUSH_KEY, amount_cents=40_000,
                                      rail="straddle")
        self.assertEqual(r["state"], "PUSHED")
        self.assertEqual(len(rail.pushes), 1)
        self.assertEqual(rail.pushes[0]["amount_cents"], 40_000)
        self.assertEqual(rail.pushes[0]["idempotency_key"],
                         derive_key(PUSH_KEY, "ledger-push"))
        self.assertEqual(r["provider_transaction_id"], "fake-push-1")
        # Books: pool paid out 40_000 of the settled 100_000; the
        # settlement source is closed out by the same amount.
        self.assertEqual(led.balance("blaze_pool"), 60_000)
        self.assertEqual(led.balance("rail_settlement", "straddle"), -60_000)
        self.assertEqual([e["posting_type"] for e in led.entries(PUSH_KEY)],
                         ["pushed"])
        self.assertTrue(led.verify_chain())
        self.assertIn("ledger_pushed", [a["event"] for a in store.audits])
        # Replay: the original record, no second push, no new posting.
        entries_before = len(led.entries())
        again = orch.execute_settled_push(master_key=PUSH_KEY,
                                          amount_cents=40_000, rail="straddle")
        self.assertEqual(again["pushed_entry_id"], r["pushed_entry_id"])
        self.assertEqual(len(rail.pushes), 1)
        self.assertEqual(len(led.entries()), entries_before)
        # Same key, different amount: 409, still nothing new.
        with self.assertRaises(Refusal) as c:
            orch.execute_settled_push(master_key=PUSH_KEY, amount_cents=40_001,
                                      rail="straddle")
        self.assertEqual(c.exception.status, 409)
        self.assertEqual(orch.complete(PUSH_KEY)["state"], "COMPLETED")

    def test_push_definite_failure_posts_nothing(self):
        rail = FakeRail(push_error=ProviderDefinite("rejected", 400))
        led = settled_ledger(100_000)
        orch = LedgerOrchestrator(led.cfg, led, rail=rail)
        r = orch.execute_settled_push(master_key=PUSH_KEY, amount_cents=10_000,
                                      rail="straddle")
        self.assertEqual(r["state"], "FAILED")
        self.assertEqual(led.balance("blaze_pool"), 100_000)  # untouched
        self.assertEqual(led.entries(PUSH_KEY), [])           # nothing posted

    def test_push_ambiguous_lands_unknown_and_is_never_resent(self):
        rail = FakeRail(push_error=ProviderAmbiguous("timeout"))
        led = settled_ledger(100_000)
        orch = LedgerOrchestrator(led.cfg, led, rail=rail)
        r = orch.execute_settled_push(master_key=PUSH_KEY, amount_cents=10_000,
                                      rail="straddle")
        self.assertEqual((r["state"], r["unknown_stage"]), ("UNKNOWN", "push"))
        self.assertEqual(led.entries(PUSH_KEY), [])  # nothing posted/unwound
        again = orch.execute_settled_push(master_key=PUSH_KEY,
                                          amount_cents=10_000, rail="straddle")
        self.assertEqual(again["state"], "UNKNOWN")
        self.assertEqual(len(rail.pushes), 1)  # never resent


class PushOnlyCoreAndWorkerTests(unittest.TestCase):
    def setUp(self):
        self.guard = patch.object(socket, "socket",
                                  side_effect=AssertionError("network escaped"))
        self.guard.start()

    def tearDown(self):
        self.guard.stop()

    def test_core_command_refused_before_record_or_provider(self):
        i, m, p = make(push_only_mode=True)
        with self.assertRaises(Refusal) as c:
            i.one_push_and_go(amount_cents=100, idempotency_key="key-push-only-1")
        self.assertEqual(c.exception.code, "push_only_mode")
        self.assertIsNone(i.store.get("key-push-only-1"))  # no record created
        self.assertEqual((p.writes, m.writes), (0, 0))     # no provider call

    def test_worker_status_reports_the_mode(self):
        i, m, p = make(push_only_mode=True)
        self.assertTrue(SeederWorker(i).status()["push_only_mode"])
        i2, m2, p2 = make()
        self.assertFalse(SeederWorker(i2).status()["push_only_mode"])

    def test_worker_never_polls_or_seeds_in_push_only_mode(self):
        i, m, p = make(plaid=FakePlaid(status="settled"))
        i.one_push_and_go(amount_cents=100, idempotency_key="worker-push-only-1")
        i.cfg = replace(i.cfg, push_only_mode=True)
        cycle(i)
        r = i.get("worker-push-only-1")
        # Held exactly where it was: no settlement poll, no seed, no push.
        self.assertEqual(r["state"], "PULL_PENDING")
        self.assertIsNone(r["seed"])
        self.assertEqual((p.writes, m.writes), (1, 0))  # only the original pull

    def test_worker_executes_only_the_push_leg_in_push_only_mode(self):
        # A record seeded BEFORE the mode was enabled (push gate off
        # held it at SEEDED) is pushed once the mode is on; nothing
        # else in the worker runs.
        i, m, p = make(plaid=FakePlaid(status="settled"), push_enabled=False)
        i.one_push_and_go(amount_cents=100, idempotency_key="worker-push-only-2")
        i.advance("worker-push-only-2", sweep_reference="sweep-1")
        cycle(i)
        self.assertEqual(i.get("worker-push-only-2")["state"], "SEEDED")
        self.assertEqual(m.writes, 0)
        i.cfg = replace(i.cfg, push_only_mode=True, push_enabled=True)
        cycle(i)
        r = i.get("worker-push-only-2")
        self.assertEqual(r["state"], "SUBMITTED")
        self.assertEqual(m.writes, 1)   # exactly the one push
        self.assertEqual(p.writes, 1)   # and never a second pull


class PushOnlyNachaTests(unittest.TestCase):
    def setUp(self):
        self.guard = patch.object(socket, "socket",
                                  side_effect=AssertionError("network escaped"))
        self.guard.start()
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def tearDown(self):
        self.guard.stop()

    def test_debit_batch_composition_refused_in_push_only_mode(self):
        with self.assertRaises(Refusal) as c:
            build_file_payload(master_key="m", amount_cents=100,
                               push_only=True, **fixture_inputs())
        self.assertEqual(c.exception.code, "push_only_mode")

    def test_credit_only_payload_has_only_the_220_batch(self):
        payload = build_file_payload(master_key="m", amount_cents=100,
                                     credit_only=True, push_only=True,
                                     **fixture_inputs())
        self.assertEqual(len(payload["batches"]), 1)
        batch = payload["batches"][0]
        self.assertEqual(batch["batchHeader"]["serviceClassCode"], 220)
        self.assertEqual(batch["batchHeader"]["batchNumber"], 1)
        entry = batch["entryDetails"][0]
        self.assertEqual(entry["transactionCode"], 22)  # checking credit
        self.assertEqual(entry["DFIAccountNumber"], "00000000000000002")

    def test_credit_only_needs_no_pull_leg(self):
        inputs = fixture_inputs()
        payload = build_file_payload(master_key="m", amount_cents=100,
                                     credit_only=True, push_only=True,
                                     **{**inputs, "pull": None})
        self.assertEqual(len(payload["batches"]), 1)

    def test_service_generates_credit_only_without_pull_config(self):
        transport = FakeAchTransport()
        cfg = live_cfg(self.tmp.name, push_only_mode=True,
                       nacha_pull_routing="", nacha_pull_account="")
        org = originator(cfg, transport)
        record = org.generate({"idempotency_key": "live-push-only-1",
                               "amount_cents": 250},
                              effective_entry_date="270105")
        self.assertEqual(record["state"], "STAGED")
        create_body = json.loads(transport.calls[0][2])
        self.assertEqual(len(create_body["batches"]), 1)
        self.assertEqual(
            create_body["batches"][0]["batchHeader"]["serviceClassCode"], 220)
        self.assertEqual(
            create_body["batches"][0]["entryDetails"][0]["amount"], 250)

    def test_health_reports_the_mode(self):
        import pathlib
        app = (pathlib.Path(__file__).resolve().parent.parent
               / "app.py").read_text()
        self.assertIn('"push_only_mode"', app)


if __name__ == "__main__":
    unittest.main()
