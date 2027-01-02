"""The Master Ledger (injector/double_entry/master.py).

Meg's definition (2026-12-31): "Master ledger is the
representative of external account that has the same
functionality." The facade is bound to the money_account chart
account -- the one representative account that stands in for the
external account Chase ••9804 inside the system -- and exposes an
external account's function set, all backed by the journal's
existing balanced, idempotent postings:

  details / balances / history / statement  reads, no key needed
  credit_settled                            a settled arrival
  debit_for_push                            the settled-push debit
  transfer                                  push execution through
                                            the orchestrator + rail

Meg's idempotency rule, proven here on every transfer-executing
function: a missing or empty key is refused
("invalid_idempotency_key") BEFORE any posting or HTTP, and
nothing is recorded; a keyed call replays the same record and
never double-posts or double-executes.
"""
import unittest
from dataclasses import replace
from datetime import datetime, timezone

from injector.config import Config
from injector.double_entry import (GeneralLedger, InMemoryJournal,
                                   Ledger, LedgerOrchestrator,
                                   MasterLedger)
from injector.errors import Refusal
from tests.test_double_entry import FakeRail

EVIDENCE = "settled arrival ev-1234567890"
CREDIT_KEY = "master-credit-key-001"
DEBIT_KEY = "master-debit-key-001"
TRANSFER_KEY = "master-transfer-key-001"


def on_cfg(**over):
    base = dict(ledger_enabled=True, ledger_orchestrator_enabled=True,
                push_only_mode=True)
    base.update(over)
    return replace(Config(), **base)


def make_master(**over):
    led = Ledger(on_cfg(**over))
    return MasterLedger(led.cfg, led), led


class DetailsTests(unittest.TestCase):
    def test_details_identity_view(self):
        ml, _ = make_master()
        d = ml.details()
        self.assertEqual(d["account"], "money_account")
        self.assertEqual(d["name"], "Money Account")
        self.assertEqual(d["label"], "Chase ••9804")
        self.assertEqual(d["currency"], "USD")
        self.assertEqual(d["status"], "active")

    def test_details_status_derived_from_gate(self):
        cfg = replace(Config(), ledger_enabled=False)
        ml = MasterLedger(cfg, Ledger(cfg))
        self.assertEqual(ml.details()["status"], "disabled")


class BalanceTests(unittest.TestCase):
    def test_representative_balance_from_postings(self):
        ml, led = make_master()
        self.assertEqual(ml.balance_cents(), 0)
        ml.credit_settled(amount_cents=100_000, master_key=CREDIT_KEY,
                          evidence=EVIDENCE)
        # The settled balance the representative stands for, and
        # its own booked total, both derived from postings.
        self.assertEqual(ml.balance_cents(), 100_000)
        self.assertEqual(ml.balances(), {"settled_cents": 100_000,
                                         "total_cents": 100_000})
        self.assertEqual(led.balance("money_account"), 100_000)
        self.assertEqual(led.balance("blaze_pool"), 100_000)

    def test_debit_lowers_settled_not_total(self):
        ml, led = make_master()
        ml.credit_settled(amount_cents=100_000, master_key=CREDIT_KEY,
                          evidence=EVIDENCE)
        ml.debit_for_push(amount_cents=30_000, master_key=DEBIT_KEY,
                          rail="straddle")
        self.assertEqual(ml.balances(), {"settled_cents": 70_000,
                                         "total_cents": 100_000})
        self.assertEqual(led.balance("blaze_pool"), 70_000)

    def test_settled_includes_other_rails_settled_replenishment(self):
        # The settled balance is the pool's settled balance: a
        # generic rail replenishment raises it without booking
        # anything to the representative account itself.
        ml, led = make_master()
        led.record_replenishment(amount_cents=20_000,
                                 master_key="replenish-key-001",
                                 rail="straddle", evidence=EVIDENCE)
        self.assertEqual(ml.balance_cents(), 20_000)
        self.assertEqual(ml.balances()["total_cents"], 0)


class CreditTests(unittest.TestCase):
    def test_credit_is_idempotent_per_master_key(self):
        ml, led = make_master()
        first = ml.credit_settled(amount_cents=25_000,
                                  master_key=CREDIT_KEY,
                                  evidence=EVIDENCE)
        entries_before = len(led.entries())
        again = ml.credit_settled(amount_cents=25_000,
                                  master_key=CREDIT_KEY,
                                  evidence=EVIDENCE)
        self.assertEqual(again["entry_id"], first["entry_id"])
        self.assertEqual(len(led.entries()), entries_before)
        self.assertEqual(ml.balance_cents(), 25_000)  # credited once

    def test_credit_same_key_different_amount_is_409(self):
        ml, led = make_master()
        ml.credit_settled(amount_cents=25_000, master_key=CREDIT_KEY,
                          evidence=EVIDENCE)
        with self.assertRaises(Refusal) as c:
            ml.credit_settled(amount_cents=26_000,
                              master_key=CREDIT_KEY, evidence=EVIDENCE)
        self.assertEqual(c.exception.code, "idempotency_hash_mismatch")
        self.assertEqual(c.exception.status, 409)
        self.assertEqual(ml.balance_cents(), 25_000)


class DebitTests(unittest.TestCase):
    def test_debit_is_idempotent_per_master_key(self):
        ml, led = make_master()
        ml.credit_settled(amount_cents=100_000, master_key=CREDIT_KEY,
                          evidence=EVIDENCE)
        first = ml.debit_for_push(amount_cents=10_000,
                                  master_key=DEBIT_KEY, rail="straddle")
        entries_before = len(led.entries())
        again = ml.debit_for_push(amount_cents=10_000,
                                  master_key=DEBIT_KEY, rail="straddle")
        self.assertEqual(again["entry_id"], first["entry_id"])
        self.assertEqual(len(led.entries()), entries_before)
        self.assertEqual(ml.balance_cents(), 90_000)  # debited once
        self.assertTrue(led.verify_chain())

    def test_debit_beyond_settled_balance_refused_nothing_posted(self):
        ml, led = make_master()
        ml.credit_settled(amount_cents=500, master_key=CREDIT_KEY,
                          evidence=EVIDENCE)
        entries_before = len(led.entries())
        with self.assertRaises(Refusal) as c:
            ml.debit_for_push(amount_cents=501, master_key=DEBIT_KEY,
                              rail="straddle")
        self.assertEqual(c.exception.code, "insufficient_settled_balance")
        self.assertEqual(len(led.entries()), entries_before)
        self.assertEqual(led.entries(DEBIT_KEY), [])
        self.assertEqual(ml.balance_cents(), 500)  # untouched


class KeyRuleTests(unittest.TestCase):
    """Meg's rule: EVERY transfer call must carry an idempotency
    key to execute. Missing/empty key -> refused before any
    posting or HTTP, nothing recorded, on EACH transfer
    operation."""

    BAD_KEYS = (None, "", "   ")

    def test_credit_settled_keyless_refused(self):
        ml, led = make_master()
        for bad in self.BAD_KEYS:
            with self.assertRaises(Refusal) as c:
                ml.credit_settled(amount_cents=100, master_key=bad,
                                  evidence=EVIDENCE)
            self.assertEqual(c.exception.code, "invalid_idempotency_key")
        self.assertEqual(led.entries(), [])  # nothing recorded

    def test_debit_for_push_keyless_refused(self):
        ml, led = make_master()
        ml.credit_settled(amount_cents=100_000, master_key=CREDIT_KEY,
                          evidence=EVIDENCE)
        entries_before = len(led.entries())
        for bad in self.BAD_KEYS:
            with self.assertRaises(Refusal) as c:
                ml.debit_for_push(amount_cents=100, master_key=bad,
                                  rail="straddle")
            self.assertEqual(c.exception.code, "invalid_idempotency_key")
        self.assertEqual(len(led.entries()), entries_before)
        self.assertEqual(ml.balance_cents(), 100_000)

    def test_transfer_keyless_refused_before_http(self):
        rail = FakeRail()
        led = Ledger(on_cfg())
        orch = LedgerOrchestrator(led.cfg, led, rail=rail)
        ml = MasterLedger(led.cfg, led, orchestrator=orch)
        ml.credit_settled(amount_cents=100_000, master_key=CREDIT_KEY,
                          evidence=EVIDENCE)
        entries_before = len(led.entries())
        for bad in self.BAD_KEYS:
            with self.assertRaises(Refusal) as c:
                ml.transfer(amount_cents=100, master_key=bad,
                            rail="straddle")
            self.assertEqual(c.exception.code, "invalid_idempotency_key")
        self.assertEqual(rail.pushes, [])               # zero HTTP
        self.assertEqual(len(led.entries()), entries_before)
        self.assertEqual(orch.records, {})              # zero records

    def test_key_check_precedes_configuration_check(self):
        # No orchestrator wired AND no key: the key refusal is the
        # one raised -- the rule fires before anything else.
        ml, _ = make_master()
        with self.assertRaises(Refusal) as c:
            ml.transfer(amount_cents=100, master_key="", rail="straddle")
        self.assertEqual(c.exception.code, "invalid_idempotency_key")
        with self.assertRaises(Refusal) as c:
            ml.transfer(amount_cents=100, master_key=TRANSFER_KEY,
                        rail="straddle")
        self.assertEqual(c.exception.code, "rail_not_configured")


class TransferTests(unittest.TestCase):
    def setUp(self):
        self.rail = FakeRail()
        self.led = Ledger(on_cfg())
        self.orch = LedgerOrchestrator(self.led.cfg, self.led,
                                       rail=self.rail)
        self.ml = MasterLedger(self.led.cfg, self.led,
                               orchestrator=self.orch)
        self.ml.credit_settled(amount_cents=100_000,
                               master_key=CREDIT_KEY, evidence=EVIDENCE)

    def test_transfer_executes_once_within_balance(self):
        r = self.ml.transfer(amount_cents=40_000,
                             master_key=TRANSFER_KEY, rail="straddle")
        self.assertEqual(r["state"], "PUSHED")
        self.assertEqual(len(self.rail.pushes), 1)
        self.assertEqual(self.rail.pushes[0]["amount_cents"], 40_000)
        self.assertEqual(self.ml.balance_cents(), 60_000)

    def test_transfer_replay_does_not_double_execute(self):
        r = self.ml.transfer(amount_cents=40_000,
                             master_key=TRANSFER_KEY, rail="straddle")
        entries_before = len(self.led.entries())
        again = self.ml.transfer(amount_cents=40_000,
                                 master_key=TRANSFER_KEY,
                                 rail="straddle")
        self.assertEqual(again["pushed_entry_id"], r["pushed_entry_id"])
        self.assertEqual(len(self.rail.pushes), 1)      # executed once
        self.assertEqual(len(self.led.entries()), entries_before)

    def test_transfer_beyond_balance_refuses(self):
        entries_before = len(self.led.entries())
        with self.assertRaises(Refusal) as c:
            self.ml.transfer(amount_cents=100_001,
                             master_key=TRANSFER_KEY, rail="straddle")
        self.assertEqual(c.exception.code, "insufficient_settled_balance")
        self.assertEqual(self.rail.pushes, [])          # zero HTTP
        self.assertEqual(len(self.led.entries()), entries_before)
        self.assertNotIn(TRANSFER_KEY, self.orch.records)


class StatementTests(unittest.TestCase):
    def test_statement_matches_gl_account_ledger(self):
        ml, led = make_master()
        ml.credit_settled(amount_cents=100_000, master_key=CREDIT_KEY,
                          evidence=EVIDENCE)
        ml.credit_settled(amount_cents=50_000,
                          master_key="master-credit-key-002",
                          evidence=EVIDENCE)
        view = ml.statement()
        self.assertEqual(view, GeneralLedger(led).account_ledger(
            "money_account"))
        self.assertEqual(view["account"], "money_account")
        self.assertEqual(view["closing_balance_cents"], 150_000)
        period = datetime.now(timezone.utc).strftime("%Y-%m")
        self.assertEqual(ml.statement(period),
                         GeneralLedger(led).account_ledger(
                             "money_account", period))

    def test_history_is_the_statement_rows_with_running_balance(self):
        ml, led = make_master()
        ml.credit_settled(amount_cents=100_000, master_key=CREDIT_KEY,
                          evidence=EVIDENCE)
        ml.credit_settled(amount_cents=50_000,
                          master_key="master-credit-key-002",
                          evidence=EVIDENCE)
        rows = ml.history()
        self.assertEqual(rows, ml.statement()["rows"])
        self.assertEqual([r["balance_cents"] for r in rows],
                         [100_000, 150_000])
        self.assertEqual(rows[-1]["balance_cents"],
                         led.balance("money_account"))

    def test_reads_need_no_key_and_work_on_an_empty_ledger(self):
        ml, _ = make_master()
        self.assertEqual(ml.history(), [])
        self.assertEqual(ml.statement()["closing_balance_cents"], 0)
        self.assertEqual(ml.balances(), {"settled_cents": 0,
                                         "total_cents": 0})
        self.assertEqual(ml.details()["account"], "money_account")


class GateTests(unittest.TestCase):
    def test_writes_refused_when_ledger_gate_off(self):
        store = InMemoryJournal()
        led_on = Ledger(on_cfg(), journal_store=store)
        MasterLedger(led_on.cfg, led_on).credit_settled(
            amount_cents=1_000, master_key=CREDIT_KEY, evidence=EVIDENCE)
        off = replace(Config(), ledger_enabled=False)
        led_off = Ledger(off, journal_store=store)
        ml_off = MasterLedger(off, led_off)
        entries_before = len(led_off.entries())
        with self.assertRaises(Refusal) as c:
            ml_off.credit_settled(amount_cents=100,
                                  master_key="master-credit-key-009",
                                  evidence=EVIDENCE)
        self.assertEqual(c.exception.code, "ledger_disabled")
        with self.assertRaises(Refusal) as c:
            ml_off.debit_for_push(amount_cents=100,
                                  master_key=DEBIT_KEY, rail="straddle")
        self.assertEqual(c.exception.code, "ledger_disabled")
        self.assertEqual(len(led_off.entries()), entries_before)


class OrchestratorWiringTests(unittest.TestCase):
    """The orchestrator's settled-push balance read goes through
    the facade; outcomes are exactly as before."""

    def test_push_reads_settled_balance_through_the_facade(self):
        rail = FakeRail()
        led = Ledger(on_cfg())
        # Funded the generic rail way: money_account itself stays
        # at zero, yet the settled push must still work -- the
        # facade's settled balance is the pool's, as before.
        led.record_replenishment(amount_cents=80_000,
                                 master_key="replenish-key-001",
                                 rail="straddle", evidence=EVIDENCE)
        orch = LedgerOrchestrator(led.cfg, led, rail=rail)
        self.assertEqual(led.balance("money_account"), 0)
        self.assertEqual(orch.master_ledger.balance_cents(), 80_000)
        r = orch.execute_settled_push(master_key="push-key-0001",
                                      amount_cents=50_000,
                                      rail="straddle")
        self.assertEqual(r["state"], "PUSHED")
        with self.assertRaises(Refusal) as c:
            orch.execute_settled_push(master_key="push-key-0002",
                                      amount_cents=30_001,
                                      rail="straddle")
        self.assertEqual(c.exception.code, "insufficient_settled_balance")
        self.assertEqual(len(rail.pushes), 1)  # refused before the rail


if __name__ == "__main__":
    unittest.main()
