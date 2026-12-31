"""Chart of accounts for the Blaze general ledger (GL).

Meg's direction (2026-12-31): "Gawin mo siyang general ledger" --
the double-entry ledger is a full general ledger. This module is
its chart of accounts: every account carries a GL category --
ASSET, LIABILITY, EQUITY, INCOME, or EXPENSE -- and a normal
balance side fixed by that category (assets and expenses are
debit-normal; liabilities, equity, and income are credit-normal).
Ledger.balance() always reports in the account's normal direction,
and the GL reporting layer (gl.py) derives trial balances, account
ledgers, and statements from these categories.

Typed accounts only; real-world account identity (numbers, tokens)
never appears here -- the destination is carried by its established
label (Chase ••9804, the same label injector/core.py exposes) and
every real identifier stays host-config only, as everywhere else in
this codebase. The one masked label below (external_chase_3894) is
a memo/source account naming Meg's linked external Chase account
by the same masked-label convention; it is a source record, never
a destination, and no code path substitutes it for the ••9804
destination (which the host configures by account id).

There is deliberately NO deposit account and no prefunding account:
Meg's rule is that she deposits nothing. The pool is funded only by
the opening/equity posting and by settled-evidence replenishment
postings (see journal.Ledger.open_pool / record_replenishment,
record_mirror_replenishment -- the Sequence mirror's variant,
carried on the money_account below -- and the settled posting in
orchestrator.py). The Sequence pod accounts below are RECORDS of
settled positions observed at Sequence; they are not deposit paths
either -- settled funds reach them only over Sequence's own rails,
observed by the read-only mirror.
"""
from dataclasses import dataclass

# GL categories and the normal balance side each one carries.
CATEGORIES = ("ASSET", "LIABILITY", "EQUITY", "INCOME", "EXPENSE")
CATEGORY_NORMAL_SIDE = {
    "ASSET": "debit",
    "LIABILITY": "credit",
    "EQUITY": "credit",
    "INCOME": "credit",
    "EXPENSE": "debit",
}
_TYPE_TO_CATEGORY = {
    "asset": "ASSET",
    "liability": "LIABILITY",
    "equity": "EQUITY",
    "income": "INCOME",
    "expense": "EXPENSE",
}


@dataclass(frozen=True)
class Account:
    id: str
    name: str
    type: str        # asset | liability | equity | income | expense
    normal_side: str  # debit | credit

    @property
    def category(self):
        """The GL category (ASSET / LIABILITY / EQUITY / INCOME /
        EXPENSE) this account belongs to."""
        return _TYPE_TO_CATEGORY[self.type]


ACCOUNTS = {a.id: a for a in (
    # -- ASSET ---------------------------------------------------
    Account("blaze_pool", "Blaze pool (source of funds)", "asset", "debit"),
    Account("injection_clearing", "Injection clearing (per-injection sub-ledger)",
            "asset", "debit"),
    Account("rail_settlement", "Rail settlement (per-rail sub-ledger)",
            "asset", "debit"),
    # The Sequence pods, as GL asset accounts: settled funds
    # observed sitting in Meg's Sequence pods (Thread Bank, via
    # Sequence). Booked by the mirror's pod-settlement posting
    # (journal.Ledger.record_sequence_pod_settlement) -- records of
    # settled positions, never deposit paths.
    Account("sequence_income_pod",
            "Sequence Income pod (settled funds held at Sequence)",
            "asset", "debit"),
    Account("sequence_chase_pod",
            "Sequence Chase pod (settled funds held at Sequence)",
            "asset", "debit"),
    # Memo/source account: Meg's linked external Chase account, the
    # observed source the Sequence pods are funded from (Sequence's
    # own rules sweep it into the Income pod). A record of where
    # settled funds came from -- never a destination.
    Account("external_chase_3894",
            "External Chase ••3894 (linked source, memo)",
            "asset", "debit"),
    # -- LIABILITY -------------------------------------------------
    # Meg's name for it (2026-12-30): the "Money Account" -- the
    # dedicated money-ledger account for the Sequence mirror. The
    # mirror's settled-evidence postings credit this account (see
    # journal.Ledger.record_mirror_replenishment), so its derived
    # balance IS the mirrored Sequence settled position, readable
    # as its own account balance, distinct from the generic
    # rail_settlement subaccounts the other rails settle through.
    # Credit-normal, like equity_opening: it is a source account --
    # it grows with the credits that fund the pool.
    Account("money_account", "Money Account",
            "liability", "credit"),
    Account("destination_payable", "Destination payable (Chase ••9804)",
            "liability", "credit"),
    Account("fees", "Fees payable", "liability", "credit"),
    # -- EQUITY ----------------------------------------------------
    Account("equity_opening", "Opening equity (Blaze-side origin of funds)",
            "equity", "credit"),
    # -- INCOME ------------------------------------------------------
    Account("fee_income", "Fee income (Blaze-earned fees)",
            "income", "credit"),
    # -- EXPENSE -----------------------------------------------------
    Account("rail_fee_expense", "Rail fee expense (fees borne by Blaze)",
            "expense", "debit"),
)}


def account(account_id):
    return ACCOUNTS.get(account_id)
