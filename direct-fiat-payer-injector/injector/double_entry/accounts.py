"""Chart of accounts for the Blaze double-entry ledger.

Typed accounts only; real-world account identity (numbers, tokens)
never appears here -- the destination is carried by its established
label (Chase ••9804, the same label injector/core.py exposes) and
every real identifier stays host-config only, as everywhere else in
this codebase.

Normal side: "debit" accounts grow with debits (assets, expenses);
"credit" accounts grow with credits (liabilities, equity).
Ledger.balance() always reports in the account's normal direction.

There is deliberately NO deposit account and no prefunding account:
Meg's rule is that she deposits nothing. The pool is funded only by
the opening/equity posting and by settled-evidence replenishment
postings (see journal.Ledger.open_pool / record_replenishment,
record_mirror_replenishment -- the Sequence mirror's variant,
carried on the money_account below -- and the settled posting in
orchestrator.py).
"""
from dataclasses import dataclass


@dataclass(frozen=True)
class Account:
    id: str
    name: str
    type: str        # asset | liability | equity | expense
    normal_side: str  # debit | credit


ACCOUNTS = {a.id: a for a in (
    Account("blaze_pool", "Blaze pool (source of funds)", "asset", "debit"),
    Account("injection_clearing", "Injection clearing (per-injection sub-ledger)",
            "asset", "debit"),
    Account("rail_settlement", "Rail settlement (per-rail sub-ledger)",
            "asset", "debit"),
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
    Account("equity_opening", "Opening equity (Blaze-side origin of funds)",
            "equity", "credit"),
)}


def account(account_id):
    return ACCOUNTS.get(account_id)
