import socket, unittest
from dataclasses import replace
from unittest.mock import patch

from injector.config import Config
from injector.double_entry import Ledger, LedgerOrchestrator
from injector.double_entry.accounts import ACCOUNTS
from injector.double_entry.journal import FUNDING_POSTING_TYPES, InMemoryJournal
from injector.errors import ProviderAmbiguous, ProviderDefinite, Refusal
from injector.store import InMemoryStore

MASTER = "master-key-0001"
MASTER2 = "master-key-0002"
OPENING_KEY = "opening-key-001"


def ledger_cfg(**over):
    base = Config()
    return replace(base, ledger_enabled=True, **over)


def make_ledger(**over):
    return Ledger(ledger_cfg(**over))


def funded_ledger(amount=100_000, **over):
    led = make_ledger(**over)
    led.open_pool(amount_cents=amount, master_key=OPENING_KEY)
    return led


class FakeRail:
    """Injected rail stub: no real rail is ever called."""
    def __init__(self, pull_error=None, push_error=None):
        self.pull_error = pull_error; self.push_error = push_error
        self.pulls = []; self.pushes = []
    def pull(self, *, amount_cents, idempotency_key):
        self.pulls.append({"amount_cents": amount_cents,
                           "idempotency_key": idempotency_key})
        if self.pull_error: raise self.pull_error
        return {"pull_transaction_id": "fake-pull-1", "pull_status": "pending"}
    def push(self, *, amount_cents, idempotency_key):
        self.pushes.append({"amount_cents": amount_cents,
                            "idempotency_key": idempotency_key})
        if self.push_error: raise self.push_error
        return {"provider_transaction_id": "fake-push-1",
                "provider_status": "submitted"}


def make_orchestrator(rail=None, pool=100_000, **over):
    over.setdefault("ledger_orchestrator_enabled", True)
    led = funded_ledger(pool, **over)
    return LedgerOrchestrator(led.cfg, led, rail=rail or FakeRail()), led


class ChartTests(unittest.TestCase):
    def test_chart_has_required_accounts_and_no_deposit_account(self):
        for required in ("blaze_pool", "injection_clearing", "destination_payable",
                         "rail_settlement", "fees", "equity_opening"):
            self.assertIn(required, ACCOUNTS)
        # Meg's rule: no deposit / prefunding account exists anywhere.
        for acct_id in ACCOUNTS:
            self.assertNotIn("deposit", acct_id)
            self.assertNotIn("prefund", acct_id)
        self.assertEqual(set(FUNDING_POSTING_TYPES), {"opening", "replenishment"})


class JournalTests(unittest.TestCase):
    def setUp(self):
        self.guard = patch.object(socket, "socket",
                                  side_effect=AssertionError("network escaped"))
        self.guard.start()
    def tearDown(self):
        self.guard.stop()

    def test_opening_balances_derived_from_postings(self):
        led = funded_ledger(50_000)
        self.assertEqual(led.balance("blaze_pool"), 50_000)
        self.assertEqual(led.balance("equity_opening"), 50_000)
        self.assertTrue(led.verify_chain())

    def test_unbalanced_entry_refused_and_nothing_stored(self):
        led = make_ledger()
        with self.assertRaises(Refusal) as ctx:
            led.post(master_key=MASTER, posting_type="reserve", postings=[
                {"account": "injection_clearing", "subaccount": MASTER,
                 "debit_cents": 100, "credit_cents": 0},
                {"account": "blaze_pool", "debit_cents": 0, "credit_cents": 99}])
        self.assertEqual(ctx.exception.code, "unbalanced_entry")
        self.assertEqual(led.entries(), [])

    def test_unknown_account_and_bad_postings_refused(self):
        led = funded_ledger()
        for postings in (
            [{"account": "nowhere", "debit_cents": 1, "credit_cents": 0},
             {"account": "blaze_pool", "debit_cents": 0, "credit_cents": 1}],
            [{"account": "injection_clearing", "debit_cents": 1, "credit_cents": 1},
             {"account": "blaze_pool", "debit_cents": 0, "credit_cents": 1}],
            [{"account": "injection_clearing", "debit_cents": 0, "credit_cents": 0},
             {"account": "blaze_pool", "debit_cents": 0, "credit_cents": 1}],
            [{"account": "injection_clearing", "debit_cents": -5, "credit_cents": 0},
             {"account": "blaze_pool", "debit_cents": 0, "credit_cents": 1}],
        ):
            with self.assertRaises(Refusal):
                led.post(master_key=MASTER, posting_type="reserve", postings=postings)
        self.assertEqual(len(led.entries()), 1)  # only the opening entry

    def test_idempotent_posting_returns_original(self):
        led = funded_ledger()
        postings = [
            {"account": "injection_clearing", "subaccount": MASTER,
             "debit_cents": 700, "credit_cents": 0},
            {"account": "blaze_pool", "debit_cents": 0, "credit_cents": 700}]
        first = led.post(master_key=MASTER, posting_type="reserve", postings=postings)
        again = led.post(master_key=MASTER, posting_type="reserve", postings=postings)
        self.assertEqual(first["entry_id"], again["entry_id"])
        self.assertEqual(len(led.entries(MASTER)), 1)
        different = [dict(postings[0], debit_cents=701),
                     dict(postings[1], credit_cents=701)]
        with self.assertRaises(Refusal) as ctx:
            led.post(master_key=MASTER, posting_type="reserve", postings=different)
        self.assertEqual(ctx.exception.code, "idempotency_hash_mismatch")
        self.assertEqual(ctx.exception.status, 409)

    def test_hash_chain_detects_tampering(self):
        journal = InMemoryJournal()
        led = Ledger(ledger_cfg(), journal_store=journal)
        led.open_pool(amount_cents=1_000, master_key=OPENING_KEY)
        led.open_pool(amount_cents=2_000, master_key="opening-key-002")
        self.assertTrue(led.verify_chain())
        journal.entries[0]["memo"] = "edited after the fact"
        self.assertFalse(led.verify_chain())

    def test_pool_overdraft_refused_unless_explicitly_allowed(self):
        led = funded_ledger(1_000)
        with self.assertRaises(Refusal) as ctx:
            led.post(master_key=MASTER, posting_type="reserve", postings=[
                {"account": "injection_clearing", "subaccount": MASTER,
                 "debit_cents": 1_001, "credit_cents": 0},
                {"account": "blaze_pool", "debit_cents": 0, "credit_cents": 1_001}])
        self.assertEqual(ctx.exception.code, "insufficient_pool_balance")
        led2 = funded_ledger(1_000, ledger_allow_overdraft=True)
        led2.post(master_key=MASTER, posting_type="reserve", postings=[
            {"account": "injection_clearing", "subaccount": MASTER,
             "debit_cents": 1_001, "credit_cents": 0},
            {"account": "blaze_pool", "debit_cents": 0, "credit_cents": 1_001}])
        self.assertEqual(led2.balance("blaze_pool"), -1)

    def test_replenishment_requires_settled_evidence(self):
        led = funded_ledger()
        with self.assertRaises(Refusal) as ctx:
            led.record_replenishment(amount_cents=500, master_key=MASTER2,
                                     rail="straddle", evidence="short")
        self.assertEqual(ctx.exception.code, "evidence_required")
        led.record_replenishment(amount_cents=500, master_key=MASTER2,
                                 rail="straddle",
                                 evidence="settled sweep ref abc123")
        self.assertEqual(led.balance("blaze_pool"), 100_500)

    def test_gate_off_refuses_and_stores_nothing(self):
        led = Ledger(Config())  # every gate defaults off
        with self.assertRaises(Refusal) as ctx:
            led.open_pool(amount_cents=100, master_key=OPENING_KEY)
        self.assertEqual(ctx.exception.code, "ledger_disabled")
        self.assertEqual(led.entries(), [])

    def test_store_backed_journal_and_audit_mirror(self):
        store = InMemoryStore()
        led = Ledger(ledger_cfg(), journal_store=store, audit_store=store)
        led.open_pool(amount_cents=3_000, master_key=OPENING_KEY)
        self.assertEqual(len(store.list_journal_entries()), 1)
        self.assertEqual(led.balance("blaze_pool"), 3_000)
        self.assertTrue(led.verify_chain())
        self.assertEqual([a["event"] for a in store.audits], ["ledger_entry_posted"])


class OrchestratorTests(unittest.TestCase):
    def setUp(self):
        self.guard = patch.object(socket, "socket",
                                  side_effect=AssertionError("network escaped"))
        self.guard.start()
    def tearDown(self):
        self.guard.stop()

    def test_gate_off_is_a_noop(self):
        led = Ledger(Config())
        orch = LedgerOrchestrator(Config(), led, rail=FakeRail())
        with self.assertRaises(Refusal) as ctx:
            orch.authorize(master_key=MASTER, amount_cents=100, rail="straddle")
        self.assertEqual(ctx.exception.code, "ledger_disabled")
        self.assertEqual(orch.records, {})
        self.assertEqual(led.entries(), [])
        # Ledger on, orchestrator off: still refused, nothing reserved.
        orch2, led2 = make_orchestrator()
        orch2.cfg = replace(orch2.cfg, ledger_orchestrator_enabled=False)
        with self.assertRaises(Refusal) as ctx:
            orch2.authorize(master_key=MASTER, amount_cents=100, rail="straddle")
        self.assertEqual(ctx.exception.code, "ledger_orchestrator_disabled")
        self.assertEqual(len(led2.entries()), 1)  # opening only

    def test_full_lifecycle_postings_and_balances(self):
        rail = FakeRail()
        orch, led = make_orchestrator(rail=rail, pool=100_000)
        r = orch.authorize(master_key=MASTER, amount_cents=40_000, rail="straddle")
        self.assertEqual(r["state"], "RESERVED")
        self.assertEqual(led.balance("blaze_pool"), 60_000)
        self.assertEqual(led.balance("injection_clearing", MASTER), 40_000)
        r = orch.begin_pull(MASTER)
        self.assertEqual(r["state"], "PULL_PENDING")
        self.assertEqual(len(rail.pulls), 1)
        self.assertEqual(rail.pulls[0]["idempotency_key"], r["pull_idempotency_key"])
        r = orch.mark_settled(MASTER, evidence="pull settled, sweep ref xyz987")
        self.assertEqual(r["state"], "SETTLED")
        self.assertEqual(led.balance("injection_clearing", MASTER), 0)
        self.assertEqual(led.balance("rail_settlement", "straddle"), 40_000)
        self.assertEqual(led.balance("destination_payable"), 40_000)
        self.assertEqual(led.balance("blaze_pool"), 100_000)  # replenished
        r = orch.begin_push(MASTER)
        self.assertEqual(r["state"], "PUSHED")
        self.assertEqual(led.balance("destination_payable"), 0)  # cleared
        self.assertEqual(led.balance("rail_settlement", "straddle"), 0)
        self.assertEqual(led.balance("blaze_pool"), 100_000)  # net zero cycle
        r = orch.complete(MASTER)
        self.assertEqual(r["state"], "COMPLETED")
        self.assertTrue(led.verify_chain())
        types = [e["posting_type"] for e in led.entries(MASTER)]
        self.assertEqual(types, ["reserve", "settled", "pushed"])

    def test_push_with_fee_posts_fee_payable(self):
        orch, led = make_orchestrator(pool=100_000)
        orch.authorize(master_key=MASTER, amount_cents=10_000, rail="straddle")
        orch.begin_pull(MASTER)
        orch.mark_settled(MASTER, evidence="settled evidence ref 1234")
        orch.begin_push(MASTER, fee_cents=250)
        self.assertEqual(led.balance("fees"), 250)
        self.assertEqual(led.balance("destination_payable"), 0)
        # The rail withheld its fee from the payout: the withheld 250
        # still sits in rail_settlement, offset by the fees payable.
        self.assertEqual(led.balance("rail_settlement", "straddle"), 250)

    def test_authorize_replay_and_amount_mismatch(self):
        orch, led = make_orchestrator()
        first = orch.authorize(master_key=MASTER, amount_cents=5_000, rail="straddle")
        again = orch.authorize(master_key=MASTER, amount_cents=5_000, rail="straddle")
        self.assertEqual(first["reserve_entry_id"], again["reserve_entry_id"])
        self.assertEqual(len(led.entries(MASTER)), 1)
        with self.assertRaises(Refusal) as ctx:
            orch.authorize(master_key=MASTER, amount_cents=5_001, rail="straddle")
        self.assertEqual(ctx.exception.status, 409)

    def test_settled_requires_evidence_and_state(self):
        orch, led = make_orchestrator()
        orch.authorize(master_key=MASTER, amount_cents=5_000, rail="straddle")
        with self.assertRaises(Refusal):
            orch.mark_settled(MASTER, evidence="settled evidence ref 1234")
        orch.begin_pull(MASTER)
        with self.assertRaises(Refusal) as ctx:
            orch.mark_settled(MASTER, evidence="short")
        self.assertEqual(ctx.exception.code, "evidence_required")

    def test_pull_definite_failure_reverses_reserve(self):
        rail = FakeRail(pull_error=ProviderDefinite("rejected", 422))
        orch, led = make_orchestrator(rail=rail, pool=100_000)
        orch.authorize(master_key=MASTER, amount_cents=30_000, rail="straddle")
        r = orch.begin_pull(MASTER)
        self.assertEqual(r["state"], "FAILED")
        self.assertEqual(led.balance("blaze_pool"), 100_000)
        self.assertEqual(led.balance("injection_clearing", MASTER), 0)
        types = [e["posting_type"] for e in led.entries(MASTER)]
        self.assertEqual(types, ["reserve", "reserve_reversal"])
        self.assertTrue(led.verify_chain())

    def test_push_definite_failure_reverses_everything(self):
        rail = FakeRail(push_error=ProviderDefinite("rejected", 400))
        orch, led = make_orchestrator(rail=rail, pool=100_000)
        orch.authorize(master_key=MASTER, amount_cents=30_000, rail="straddle")
        orch.begin_pull(MASTER)
        orch.mark_settled(MASTER, evidence="settled evidence ref 1234")
        r = orch.begin_push(MASTER)
        self.assertEqual(r["state"], "FAILED")
        self.assertEqual(led.balance("blaze_pool"), 100_000)
        self.assertEqual(led.balance("injection_clearing", MASTER), 0)
        self.assertEqual(led.balance("rail_settlement", "straddle"), 0)
        self.assertEqual(led.balance("destination_payable"), 0)
        types = [e["posting_type"] for e in led.entries(MASTER)]
        self.assertEqual(types, ["reserve", "settled", "settlement_reversal",
                                 "reserve_reversal"])

    def test_ambiguous_pull_lands_unknown_with_no_reversal(self):
        rail = FakeRail(pull_error=ProviderAmbiguous("timeout"))
        orch, led = make_orchestrator(rail=rail, pool=100_000)
        orch.authorize(master_key=MASTER, amount_cents=30_000, rail="straddle")
        r = orch.begin_pull(MASTER)
        self.assertEqual(r["state"], "UNKNOWN")
        self.assertEqual(r["unknown_stage"], "pull")
        self.assertEqual(led.balance("injection_clearing", MASTER), 30_000)
        types = [e["posting_type"] for e in led.entries(MASTER)]
        self.assertEqual(types, ["reserve"])  # nothing unwound, nothing resent
        with self.assertRaises(Refusal) as ctx:
            orch.fail(MASTER, reason="try to unwind unknown")
        self.assertEqual(ctx.exception.code, "unknown_blocking")

    def test_reserve_beyond_pool_refused(self):
        orch, led = make_orchestrator(pool=1_000)
        with self.assertRaises(Refusal) as ctx:
            orch.authorize(master_key=MASTER, amount_cents=1_001, rail="straddle")
        self.assertEqual(ctx.exception.code, "insufficient_pool_balance")
        self.assertEqual(orch.records, {})


if __name__ == "__main__":
    unittest.main()
