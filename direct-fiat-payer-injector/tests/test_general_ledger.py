"""General ledger upgrade (Meg, 2026-12-31: "Gawin mo siyang
general ledger"): the double-entry chart becomes a full GL chart
(ASSET / LIABILITY / EQUITY / INCOME / EXPENSE categories with
normal balance sides), and gl.GeneralLedger derives the GL
reports from the journal -- accounting periods with opening /
closing balances, a trial balance that must balance, per-account
ledgers with running balances, balance-sheet and income
summaries, and read-only CSV exports.

Also covered: the GL booking of the Sequence flow end-to-end --
the mirror's pod leg (a settled pod position booked into the
pod's own GL asset account) alongside the unchanged mirror
replenishment, and an orchestrated push read back through the GL
reports. No posting shape that existed before the upgrade changes:
every pre-existing suite is the regression proof, and the mirror
tests here pin that an external account still books exactly one
entry.
"""
import csv, io, socket, unittest
from dataclasses import replace
from unittest.mock import patch

from injector.config import Config
from injector.double_entry import GeneralLedger, Ledger, LedgerOrchestrator
from injector.double_entry.accounts import (
    ACCOUNTS, CATEGORIES, CATEGORY_NORMAL_SIDE)
from injector.double_entry.journal import FUNDING_POSTING_TYPES
from injector.errors import Refusal
from injector.sequence.mirror import MirrorSync
from tests.test_double_entry import FakeRail

EVIDENCE = "settled funding event fe-1234567890"


def ledger_cfg(**over):
    return replace(Config(), ledger_enabled=True, **over)


def post(led, key, ptype, postings, now):
    return led.post(master_key=key, posting_type=ptype,
                    postings=postings, now=now)


def scenario_ledger():
    """A two-month book, all postings at explicit stamps:
    Nov 2026 -- opening 200_000, mirror-style replenishment 50_000.
    Dec 2026 -- income-pod settlement 50_000, fee income 1_500,
    rail fee expense 500."""
    led = Ledger(ledger_cfg())
    post(led, "gl-open-0001", "opening", [
        {"account": "blaze_pool", "debit_cents": 200_000, "credit_cents": 0},
        {"account": "equity_opening", "debit_cents": 0,
         "credit_cents": 200_000}], "2026-11-03T09:00:00+00:00")
    post(led, "gl-repl-0001", "replenishment", [
        {"account": "blaze_pool", "debit_cents": 50_000, "credit_cents": 0},
        {"account": "money_account", "debit_cents": 0,
         "credit_cents": 50_000}], "2026-11-20T09:00:00+00:00")
    post(led, "gl-pod-00001", "sequence_pod_settlement", [
        {"account": "sequence_income_pod", "debit_cents": 50_000,
         "credit_cents": 0},
        {"account": "external_chase_3894", "debit_cents": 0,
         "credit_cents": 50_000}], "2026-12-02T09:00:00+00:00")
    post(led, "gl-fee-00001", "fee_accrual", [
        {"account": "blaze_pool", "debit_cents": 1_500, "credit_cents": 0},
        {"account": "fee_income", "debit_cents": 0,
         "credit_cents": 1_500}], "2026-12-10T09:00:00+00:00")
    post(led, "gl-exp-00001", "fee_expense", [
        {"account": "rail_fee_expense", "debit_cents": 500,
         "credit_cents": 0},
        {"account": "blaze_pool", "debit_cents": 0,
         "credit_cents": 500}], "2026-12-11T09:00:00+00:00")
    return led


class SocketGuard(unittest.TestCase):
    def setUp(self):
        self.guard = patch.object(
            socket, "socket",
            side_effect=AssertionError("network escaped"))
        self.guard.start()

    def tearDown(self):
        self.guard.stop()


class GLChartTests(SocketGuard):
    def test_categories_cover_the_chart_with_gl_normal_sides(self):
        self.assertEqual(set(CATEGORIES),
                         {"ASSET", "LIABILITY", "EQUITY", "INCOME",
                          "EXPENSE"})
        for acct in ACCOUNTS.values():
            self.assertIn(acct.category, CATEGORIES)
            self.assertEqual(acct.normal_side,
                             CATEGORY_NORMAL_SIDE[acct.category],
                             acct.id)

    def test_existing_accounts_unchanged(self):
        expected = {
            "blaze_pool": ("asset", "debit"),
            "injection_clearing": ("asset", "debit"),
            "rail_settlement": ("asset", "debit"),
            "money_account": ("liability", "credit"),
            "destination_payable": ("liability", "credit"),
            "fees": ("liability", "credit"),
            "equity_opening": ("equity", "credit"),
        }
        for aid, (typ, side) in expected.items():
            self.assertEqual(ACCOUNTS[aid].type, typ, aid)
            self.assertEqual(ACCOUNTS[aid].normal_side, side, aid)
        self.assertEqual(ACCOUNTS["money_account"].name, "Money Account")
        self.assertEqual(ACCOUNTS["money_account"].category, "LIABILITY")

    def test_new_gl_accounts_for_the_sequence_flow(self):
        self.assertEqual(ACCOUNTS["sequence_income_pod"].category, "ASSET")
        self.assertEqual(ACCOUNTS["sequence_income_pod"].normal_side, "debit")
        self.assertEqual(ACCOUNTS["sequence_chase_pod"].category, "ASSET")
        self.assertEqual(ACCOUNTS["sequence_chase_pod"].normal_side, "debit")
        self.assertEqual(ACCOUNTS["external_chase_3894"].category, "ASSET")
        self.assertEqual(ACCOUNTS["external_chase_3894"].normal_side, "debit")
        self.assertEqual(ACCOUNTS["fee_income"].category, "INCOME")
        self.assertEqual(ACCOUNTS["fee_income"].normal_side, "credit")
        self.assertEqual(ACCOUNTS["rail_fee_expense"].category, "EXPENSE")
        self.assertEqual(ACCOUNTS["rail_fee_expense"].normal_side, "debit")

    def test_no_deposit_or_prefund_account_anywhere(self):
        for acct_id in ACCOUNTS:
            self.assertNotIn("deposit", acct_id)
            self.assertNotIn("prefund", acct_id)
        self.assertEqual(set(FUNDING_POSTING_TYPES),
                         {"opening", "replenishment"})


class GLPeriodTests(SocketGuard):
    def setUp(self):
        super().setUp()
        self.gl = GeneralLedger(scenario_ledger())

    def test_periods_listed_sorted(self):
        self.assertEqual(self.gl.periods(), ["2026-11", "2026-12"])

    def test_entries_for_period(self):
        self.assertEqual(len(self.gl.entries_for_period("2026-11")), 2)
        self.assertEqual(len(self.gl.entries_for_period("2026-12")), 3)
        self.assertEqual(self.gl.entries_for_period("2027-01"), [])

    def test_trial_balance_opening_and_closing(self):
        tb = self.gl.trial_balance("2026-12")
        rows = {r["account"]: r for r in tb["rows"]}
        pool = rows["blaze_pool"]
        self.assertEqual(pool["opening_debit_cents"], 250_000)
        self.assertEqual(pool["opening_credit_cents"], 0)
        self.assertEqual(pool["debit_cents"], 1_500)
        self.assertEqual(pool["credit_cents"], 500)
        self.assertEqual(pool["closing_balance_cents"], 251_000)
        self.assertEqual(rows["money_account"]["closing_balance_cents"],
                         50_000)
        self.assertEqual(rows["money_account"]["category"], "LIABILITY")
        self.assertEqual(rows["sequence_income_pod"]
                         ["closing_balance_cents"], 50_000)
        # December's closing IS January's opening.
        jan = {r["account"]: r
               for r in self.gl.trial_balance("2027-01")["rows"]}
        self.assertEqual(jan["blaze_pool"]["opening_debit_cents"], 251_500)
        self.assertEqual(jan["blaze_pool"]["opening_credit_cents"], 500)

    def test_trial_balance_totals_balance(self):
        for period in (None, "2026-11", "2026-12"):
            tb = self.gl.trial_balance(period)
            self.assertEqual(tb["total_debit_cents"],
                             tb["total_credit_cents"], period)
            self.assertEqual(tb["total_opening_debit_cents"],
                             tb["total_opening_credit_cents"], period)
            self.assertTrue(tb["balanced"], period)
        all_time = self.gl.trial_balance()
        self.assertEqual(all_time["total_debit_cents"], 302_000)


class GLAccountLedgerTests(SocketGuard):
    def setUp(self):
        super().setUp()
        self.gl = GeneralLedger(scenario_ledger())

    def test_running_balance_chronological(self):
        view = self.gl.account_ledger("blaze_pool")
        self.assertEqual([r["balance_cents"] for r in view["rows"]],
                         [200_000, 250_000, 251_500, 251_000])
        self.assertEqual(view["opening_balance_cents"], 0)
        self.assertEqual(view["closing_balance_cents"], 251_000)
        self.assertEqual(view["rows"][0]["posting_type"], "opening")

    def test_period_view_starts_from_opening_balance(self):
        view = self.gl.account_ledger("blaze_pool", "2026-12")
        self.assertEqual(view["opening_balance_cents"], 250_000)
        self.assertEqual(len(view["rows"]), 2)
        self.assertEqual(view["rows"][-1]["balance_cents"], 251_000)
        self.assertEqual(view["closing_balance_cents"], 251_000)

    def test_credit_normal_account_running_balance(self):
        view = self.gl.account_ledger("money_account")
        self.assertEqual([r["balance_cents"] for r in view["rows"]],
                         [50_000])

    def test_unknown_account_refused(self):
        with self.assertRaises(Refusal) as ctx:
            self.gl.account_ledger("nowhere")
        self.assertEqual(ctx.exception.code, "unknown_account")


class GLStatementTests(SocketGuard):
    def setUp(self):
        super().setUp()
        self.gl = GeneralLedger(scenario_ledger())

    def test_balance_sheet_identity_holds(self):
        sheet = self.gl.balance_sheet()
        self.assertEqual(sheet["assets_cents"], 251_000)
        self.assertEqual(sheet["liabilities_cents"], 50_000)
        self.assertEqual(sheet["equity_cents"], 200_000)
        self.assertEqual(sheet["income_cents"], 1_500)
        self.assertEqual(sheet["expenses_cents"], 500)
        self.assertEqual(sheet["net_income_cents"], 1_000)
        self.assertEqual(sheet["assets_cents"],
                         sheet["liabilities_cents"] + sheet["equity_cents"]
                         + sheet["net_income_cents"])
        self.assertTrue(sheet["balanced"])
        self.assertEqual(sheet["accounts"]["external_chase_3894"], -50_000)

    def test_balance_sheet_through_a_period(self):
        sheet = self.gl.balance_sheet("2026-11")
        self.assertEqual(sheet["assets_cents"], 250_000)
        self.assertEqual(sheet["liabilities_cents"], 50_000)
        self.assertEqual(sheet["equity_cents"], 200_000)
        self.assertEqual(sheet["net_income_cents"], 0)
        self.assertTrue(sheet["balanced"])

    def test_income_summary_by_period(self):
        dec = self.gl.income_summary("2026-12")
        self.assertEqual(dec["income_cents"], 1_500)
        self.assertEqual(dec["expenses_cents"], 500)
        self.assertEqual(dec["net_income_cents"], 1_000)
        self.assertEqual(dec["accounts"]["fee_income"], 1_500)
        nov = self.gl.income_summary("2026-11")
        self.assertEqual(nov["net_income_cents"], 0)


class GLCsvTests(SocketGuard):
    def setUp(self):
        super().setUp()
        self.led = scenario_ledger()
        self.gl = GeneralLedger(self.led)

    def test_trial_balance_csv_content(self):
        text = self.gl.trial_balance_csv("2026-12")
        rows = list(csv.DictReader(io.StringIO(text)))
        pool = next(r for r in rows if r["account"] == "blaze_pool")
        self.assertEqual(pool["category"], "ASSET")
        self.assertEqual(pool["closing_balance_cents"], "251000")
        total = rows[-1]
        self.assertEqual(total["account"], "TOTAL")
        self.assertEqual(total["debit_cents"], "52000")
        self.assertEqual(total["credit_cents"], "52000")

    def test_account_ledger_csv_content(self):
        text = self.gl.account_ledger_csv("blaze_pool")
        rows = list(csv.DictReader(io.StringIO(text)))
        self.assertEqual(len(rows), 4)
        self.assertEqual(rows[-1]["balance_cents"], "251000")
        self.assertEqual(rows[0]["posting_type"], "opening")

    def test_exports_are_read_only_copies(self):
        before = len(self.led.entries())
        self.gl.trial_balance_csv()
        self.gl.account_ledger_csv("blaze_pool")
        self.gl.trial_balance()
        self.gl.balance_sheet()
        self.assertEqual(len(self.led.entries()), before)
        self.assertTrue(self.led.verify_chain())
        self.assertEqual(self.led.balance("blaze_pool"), 251_000)


class PodSettlementBookingTests(SocketGuard):
    def test_income_pod_booking(self):
        led = Ledger(ledger_cfg())
        entry = led.record_sequence_pod_settlement(
            amount_cents=75_000, master_key="pod-key-0001",
            pod="income", evidence=EVIDENCE)
        self.assertEqual(entry["posting_type"], "sequence_pod_settlement")
        by_account = {p["account"]: p for p in entry["postings"]}
        self.assertEqual(by_account["sequence_income_pod"]
                         ["debit_cents"], 75_000)
        self.assertEqual(by_account["external_chase_3894"]
                         ["credit_cents"], 75_000)
        self.assertEqual(led.balance("sequence_income_pod"), 75_000)
        self.assertEqual(led.balance("external_chase_3894"), -75_000)
        self.assertTrue(led.verify_chain())

    def test_chase_pod_booking_draws_on_income_pod(self):
        led = Ledger(ledger_cfg())
        led.record_sequence_pod_settlement(
            amount_cents=75_000, master_key="pod-key-0001",
            pod="income", evidence=EVIDENCE)
        led.record_sequence_pod_settlement(
            amount_cents=30_000, master_key="pod-key-0002",
            pod="chase", evidence=EVIDENCE)
        self.assertEqual(led.balance("sequence_chase_pod"), 30_000)
        self.assertEqual(led.balance("sequence_income_pod"), 45_000)

    def test_idempotent_replay_and_refusals(self):
        led = Ledger(ledger_cfg())
        first = led.record_sequence_pod_settlement(
            amount_cents=10_000, master_key="pod-key-0001",
            pod="income", evidence=EVIDENCE)
        again = led.record_sequence_pod_settlement(
            amount_cents=10_000, master_key="pod-key-0001",
            pod="income", evidence=EVIDENCE)
        self.assertEqual(first["entry_id"], again["entry_id"])
        self.assertEqual(len(led.entries()), 1)
        with self.assertRaises(Refusal) as ctx:
            led.record_sequence_pod_settlement(
                amount_cents=10_000, master_key="pod-key-0002",
                pod="income", evidence="short")
        self.assertEqual(ctx.exception.code, "evidence_required")
        with self.assertRaises(Refusal) as ctx:
            led.record_sequence_pod_settlement(
                amount_cents=10_000, master_key="pod-key-0003",
                pod="savings", evidence=EVIDENCE)
        self.assertEqual(ctx.exception.code, "unknown_sequence_pod")
        self.assertEqual(len(led.entries()), 1)


class StubReader:
    """Mirror reader stub: serves fixed snapshots, no HTTP."""

    def __init__(self, snapshots):
        self.snapshots = snapshots

    def list_accounts(self):
        return self.snapshots


def snap(account_id, account_type, settled, seq):
    return {"account_id": account_id, "label": account_id,
            "account_type": account_type, "institution_name": "Sequence",
            "settled_cents": settled, "available_cents": settled,
            "snapshot_seq": seq}


def mirror_cfg(**over):
    base = dict(ledger_enabled=True, sequence_mirror_enabled=True,
                sequence_base_url="https://api.getsequence.io/platform/v1",
                sequence_api_key="sk_test_key")
    base.update(over)
    return replace(Config(), **base)


class MirrorGLWiringTests(SocketGuard):
    def make_sync(self, snapshots):
        cfg = mirror_cfg()
        led = Ledger(cfg)
        return MirrorSync(cfg, led, reader=StubReader(snapshots)), led

    def test_income_pod_sync_books_replenishment_and_gl_pod_leg(self):
        sync, led = self.make_sync(
            [snap("pod-income-1", "INCOME_SOURCE", 100_000, "s1")])
        out = sync.sync_once()
        self.assertEqual(out[0]["outcome"], "posted")
        self.assertIsNotNone(out[0]["pod_entry_id"])
        self.assertEqual(len(led.entries()), 2)
        # The replenishment is unchanged: Dr pool / Cr Money Account.
        self.assertEqual(led.balance("blaze_pool"), 100_000)
        self.assertEqual(led.balance("money_account"), 100_000)
        # The GL pod leg: the settled position stands in the pod's
        # own GL asset account, sourced from the external account.
        self.assertEqual(led.balance("sequence_income_pod"), 100_000)
        self.assertEqual(led.balance("external_chase_3894"), -100_000)
        gl = GeneralLedger(led)
        self.assertTrue(gl.trial_balance()["balanced"])
        self.assertTrue(gl.balance_sheet()["balanced"])
        self.assertTrue(led.verify_chain())
        # Re-sync of the same snapshot posts nothing new at all.
        out = sync.sync_once()
        self.assertEqual(out[0]["outcome"], "unchanged")
        self.assertEqual(len(led.entries()), 2)

    def test_chase_pod_sync_draws_on_income_pod_account(self):
        sync, led = self.make_sync([
            snap("pod-income-1", "INCOME_SOURCE", 100_000, "s1"),
            snap("pod-chase-1", "POD", 40_000, "s1")])
        sync.sync_once()
        self.assertEqual(led.balance("sequence_chase_pod"), 40_000)
        self.assertEqual(led.balance("sequence_income_pod"), 60_000)
        self.assertEqual(led.balance("external_chase_3894"), -100_000)
        self.assertTrue(GeneralLedger(led).balance_sheet()["balanced"])

    def test_external_account_sync_books_exactly_one_entry(self):
        sync, led = self.make_sync(
            [snap("ext-1", "EXTERNAL_ACCOUNT", 100_000, "s1")])
        out = sync.sync_once()
        self.assertEqual(out[0]["outcome"], "posted")
        self.assertIsNone(out[0]["pod_entry_id"])
        self.assertEqual(len(led.entries()), 1)
        self.assertEqual(led.entries()[0]["posting_type"], "replenishment")
        self.assertEqual(led.balance("sequence_income_pod"), 0)


class OrchestratedPushGLTests(SocketGuard):
    def test_settled_push_books_through_the_gl(self):
        cfg = replace(Config(), ledger_enabled=True,
                      ledger_orchestrator_enabled=True,
                      push_only_mode=True)
        led = Ledger(cfg)
        led.record_mirror_replenishment(
            amount_cents=100_000, master_key="mirror-key-001",
            evidence=EVIDENCE)
        orch = LedgerOrchestrator(cfg, led, rail=FakeRail())
        rec = orch.execute_settled_push(master_key="push-key-0001",
                                        amount_cents=60_000,
                                        rail="sequence")
        self.assertEqual(rec["state"], "PUSHED")
        gl = GeneralLedger(led)
        tb = gl.trial_balance()
        self.assertTrue(tb["balanced"])
        pool = gl.account_ledger("blaze_pool")
        self.assertEqual(pool["closing_balance_cents"], 40_000)
        self.assertEqual(led.balance("rail_settlement", "sequence"),
                         60_000)
        sheet = gl.balance_sheet()
        self.assertTrue(sheet["balanced"])
        self.assertEqual(sheet["accounts"]["money_account"], 100_000)


if __name__ == "__main__":
    unittest.main()
