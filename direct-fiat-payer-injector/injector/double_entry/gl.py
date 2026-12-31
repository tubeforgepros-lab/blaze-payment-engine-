"""General ledger reporting: periods, trial balance, account
ledgers, statements, CSV export -- all DERIVED from the journal.

Meg's direction (2026-12-31): "Gawin mo siyang general ledger."
The journal (journal.py) stays exactly what it was -- balanced,
hash-chained, append-only, idempotent. This module is the GL read
layer on top of it: every number below is computed by summing
stored postings, in journal order, exactly like Ledger.balance().
Nothing here writes, edits, or deletes a journal entry; the CSV
exports are read-only copies (an export never mutates the journal,
and editing an export changes nothing in the books).

Accounting periods are calendar months ("YYYY-MM") taken from each
entry's created_at stamp. For a period:
  - OPENING balances are the net of every posting in earlier
    periods;
  - the period's DEBIT/CREDIT columns are that month's postings;
  - CLOSING = opening + period movement, per account, reported in
    the account's normal direction (accounts.py).
Because every journal entry balances, the trial balance's debit
and credit columns always total equally -- the trial balance here
PROVES that from the postings rather than assuming it.

The balance sheet applies the accounting identity to the derived
balances: ASSETS = LIABILITIES + EQUITY + NET INCOME, where net
income is INCOME - EXPENSE for the same span (income and expense
accounts are not closed into equity by any posting, so they stand
in the identity explicitly). All amounts are integer cents.
"""
import csv, io

from ..errors import Refusal
from .accounts import ACCOUNTS, CATEGORIES

CSV_TRIAL_BALANCE_FIELDS = (
    "account", "name", "category", "normal_side",
    "opening_debit_cents", "opening_credit_cents",
    "debit_cents", "credit_cents", "closing_balance_cents")
CSV_ACCOUNT_LEDGER_FIELDS = (
    "entry_id", "created_at", "period", "posting_type", "memo",
    "subaccount", "debit_cents", "credit_cents", "balance_cents")


def period_of(entry):
    """The accounting period ("YYYY-MM") of a journal entry, from
    its created_at stamp; None when the stamp carries no date."""
    stamp = str(entry.get("created_at") or "")
    date = stamp[:10]
    if len(date) == 10 and date[4] == "-" and date[7] == "-" \
            and date[:4].isdigit() and date[5:7].isdigit():
        return date[:7]
    return None


def _signed(acct, debit_cents, credit_cents):
    """A raw debit-minus-credit total expressed in the account's
    normal direction."""
    raw = debit_cents - credit_cents
    return raw if acct.normal_side == "debit" else -raw


class GeneralLedger:
    """Read-only GL reporting over a Ledger's journal."""

    def __init__(self, ledger):
        self.ledger = ledger

    # -- periods ----------------------------------------------------
    def periods(self):
        """Every accounting period present in the journal, sorted."""
        seen = {period_of(e) for e in self.ledger.entries()}
        return sorted(p for p in seen if p is not None)

    def entries_for_period(self, period):
        """The period's journal entries, in journal order."""
        return [e for e in self.ledger.entries()
                if period_of(e) == period]

    # -- aggregation core ---------------------------------------------
    def _aggregate(self, period=None, through_period=False):
        """Per-account debit/credit totals split at a period
        boundary: {account_id: {"opening": (dr, cr), "current":
        (dr, cr)}}. With period=None, everything is "current" and
        openings are zero. With through_period=True the "current"
        span runs from the beginning THROUGH the period's end (a
        cumulative closing position); otherwise it is the period's
        own activity only."""
        totals = {aid: {"opening": [0, 0], "current": [0, 0]}
                  for aid in ACCOUNTS}
        for e in self.ledger.entries():
            p = period_of(e)
            if period is None or p is None:
                bucket = "current"
            elif through_period:
                bucket = "current" if p <= period else None
            elif p < period:
                bucket = "opening"
            elif p == period:
                bucket = "current"
            else:
                bucket = None
            if bucket is None:
                continue
            for posting in e["postings"]:
                t = totals[posting["account"]][bucket]
                t[0] += posting["debit_cents"]
                t[1] += posting["credit_cents"]
        return totals

    # -- trial balance --------------------------------------------------
    def trial_balance(self, period=None):
        """Per-account opening / period / closing figures for one
        accounting period (or all time when period is None).

        Each row: account, name, category, normal_side, the opening
        debit/credit totals (postings before the period), the
        period's debit/credit totals, and the closing balance in
        the account's normal direction. The totals prove the books
        balance: total period debits == total period credits, and
        likewise for the opening columns."""
        totals = self._aggregate(period)
        rows = []
        total_opening = [0, 0]; total_current = [0, 0]
        for aid, acct in ACCOUNTS.items():
            t = totals[aid]
            opening, current = t["opening"], t["current"]
            total_opening[0] += opening[0]; total_opening[1] += opening[1]
            total_current[0] += current[0]; total_current[1] += current[1]
            closing = _signed(acct, opening[0] + current[0],
                              opening[1] + current[1])
            rows.append({
                "account": aid, "name": acct.name,
                "category": acct.category, "normal_side": acct.normal_side,
                "opening_debit_cents": opening[0],
                "opening_credit_cents": opening[1],
                "debit_cents": current[0], "credit_cents": current[1],
                "closing_balance_cents": closing})
        return {
            "period": period,
            "rows": rows,
            "total_opening_debit_cents": total_opening[0],
            "total_opening_credit_cents": total_opening[1],
            "total_debit_cents": total_current[0],
            "total_credit_cents": total_current[1],
            "balanced": total_current[0] == total_current[1]
                        and total_opening[0] == total_opening[1]}

    # -- one account's ledger --------------------------------------------
    def account_ledger(self, account_id, period=None):
        """Chronological postings for one account with a running
        balance (normal direction). With a period, the running
        balance starts from the period's opening balance, which is
        reported alongside the rows."""
        acct = ACCOUNTS.get(account_id)
        if acct is None:
            raise Refusal("unknown_account",
                          f"Account not in chart: {account_id!r}")
        opening = 0
        rows = []
        running = 0
        for e in self.ledger.entries():
            p = period_of(e)
            in_span = period is None or p == period or p is None
            before = period is not None and p is not None and p < period
            for posting in e["postings"]:
                if posting["account"] != account_id:
                    continue
                delta = _signed(acct, posting["debit_cents"],
                                posting["credit_cents"])
                if before:
                    opening += delta; running += delta
                    continue
                if not in_span:
                    continue
                running += delta
                rows.append({
                    "entry_id": e["entry_id"],
                    "created_at": e["created_at"],
                    "period": p,
                    "posting_type": e["posting_type"],
                    "memo": e["memo"],
                    "subaccount": posting.get("subaccount"),
                    "debit_cents": posting["debit_cents"],
                    "credit_cents": posting["credit_cents"],
                    "balance_cents": running})
        return {"account": account_id, "name": acct.name,
                "category": acct.category, "normal_side": acct.normal_side,
                "period": period, "opening_balance_cents": opening,
                "closing_balance_cents": running, "rows": rows}

    # -- statements ---------------------------------------------------------
    def balance_sheet(self, period=None):
        """Category totals derived purely from postings, cumulative
        through the period's end (all time when period is None),
        and the accounting identity check:
        ASSETS = LIABILITIES + EQUITY + (INCOME - EXPENSE)."""
        totals = self._aggregate(period, through_period=True)
        by_category = {c: 0 for c in CATEGORIES}
        accounts = {}
        for aid, acct in ACCOUNTS.items():
            t = totals[aid]
            bal = _signed(acct, t["opening"][0] + t["current"][0],
                          t["opening"][1] + t["current"][1])
            accounts[aid] = bal
            by_category[acct.category] += bal
        net_income = by_category["INCOME"] - by_category["EXPENSE"]
        return {
            "period": period,
            "assets_cents": by_category["ASSET"],
            "liabilities_cents": by_category["LIABILITY"],
            "equity_cents": by_category["EQUITY"],
            "income_cents": by_category["INCOME"],
            "expenses_cents": by_category["EXPENSE"],
            "net_income_cents": net_income,
            "accounts": accounts,
            "balanced": by_category["ASSET"]
                        == by_category["LIABILITY"] + by_category["EQUITY"]
                        + net_income}

    def income_summary(self, period=None):
        """Income and expense activity for one period (all time
        when period is None): totals per category and the net."""
        totals = self._aggregate(period)
        income = 0; expenses = 0; detail = {}
        for aid, acct in ACCOUNTS.items():
            if acct.category not in ("INCOME", "EXPENSE"):
                continue
            t = totals[aid]
            movement = _signed(acct, t["current"][0], t["current"][1])
            detail[aid] = movement
            if acct.category == "INCOME":
                income += movement
            else:
                expenses += movement
        return {"period": period, "income_cents": income,
                "expenses_cents": expenses,
                "net_income_cents": income - expenses,
                "accounts": detail}

    # -- CSV export (read-only copies) --------------------------------------
    def trial_balance_csv(self, period=None):
        """The trial balance as CSV text. A copy: producing it
        reads the journal and changes nothing in it."""
        tb = self.trial_balance(period)
        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=CSV_TRIAL_BALANCE_FIELDS)
        writer.writeheader()
        for row in tb["rows"]:
            writer.writerow({k: row[k] for k in CSV_TRIAL_BALANCE_FIELDS})
        writer.writerow({
            "account": "TOTAL", "name": "", "category": "",
            "normal_side": "",
            "opening_debit_cents": tb["total_opening_debit_cents"],
            "opening_credit_cents": tb["total_opening_credit_cents"],
            "debit_cents": tb["total_debit_cents"],
            "credit_cents": tb["total_credit_cents"],
            "closing_balance_cents": ""})
        return buf.getvalue()

    def account_ledger_csv(self, account_id, period=None):
        """One account's ledger as CSV text (same read-only copy
        semantics as trial_balance_csv)."""
        view = self.account_ledger(account_id, period)
        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=CSV_ACCOUNT_LEDGER_FIELDS)
        writer.writeheader()
        for row in view["rows"]:
            writer.writerow({k: row[k] for k in CSV_ACCOUNT_LEDGER_FIELDS})
        return buf.getvalue()
