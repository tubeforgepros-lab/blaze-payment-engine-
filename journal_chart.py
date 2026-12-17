"""Low-level double-entry chart for Gelgem's dual-layer ledger.

Layer 1 (native / balance) is ``ledger_accounts`` + ``ledger_entries``
plus the persisted ``journal_lines`` written in the same transaction.
Layer 2 (track / tracking) is the job, movement and injection records
(see dual_ledger.py). The integration loop / existing worker is the
orchestration; it is not a third money store.

This module imports nothing from Blaze, so db.py (the single ledger
writer) and ryan_structure.py (the journal reader) share one chart
without a circular import. A kind with no mapping here is refused at
write time and reported, never guessed, at backfill time.
"""

CHART_OF_ACCOUNTS = {
    "1010": "Mercury cash available (Injector pool)",
    "1020": "Reserved for queued/approved Blaze movements",
    "1030": "Internal transfer clearing",
    "1090": "Own-leg correction clearing",
    "4000": "Settled Mercury deposits clearing",
    "5000": "External Mercury outflows",
    # Sandbox dummy money is kept in its own codes so it can never be
    # read as Mercury cash.
    "9010": "Sandbox dummy pool (not real money)",
    "9020": "Sandbox dummy reservations (not real money)",
    "9040": "Sandbox dummy funding (not real money)",
}

# kind -> (account debited when the ledger amount is positive, account
# credited). Negative entries swap the sides, which is exactly how
# reversals and reservations read in double entry. This is every kind
# any writer in this repo writes (audited in db.py): the Injector's
# seven, the production hold writers, and the sandbox writers.
KIND_ACCOUNTS = {
    "MERCURY_INJECTION": ("1010", "4000"),
    "MERCURY_INJECTION_REVERSAL": ("1010", "4000"),
    "MERCURY_EXTERNAL_OUTFLOW": ("1010", "5000"),
    "MERCURY_EXTERNAL_OUTFLOW_REVERSAL": ("1010", "5000"),
    "MERCURY_INTERNAL_CREDIT": ("1010", "1030"),
    "MERCURY_INTERNAL_CREDIT_REVERSAL": ("1010", "1030"),
    "MERCURY_OWN_LEG_CORRECTION": ("1010", "1090"),
    "MERCURY_PRODUCTION_QUEUED": ("1010", "1020"),
    "MERCURY_MOVEMENT_APPROVED": ("1010", "1020"),
    "MERCURY_PAYER_ACH_QUEUED": ("1010", "1020"),
    # Wise hold: an accounting reservation against Mercury cash, not
    # Wise-balance funding (undesigned live blocker, WISE_PAYOUT.md).
    "MERCURY_PAYER_WISE_QUEUED": ("1010", "1020"),
    "MERCURY_SANDBOX_QUEUED": ("9010", "9020"),
    "PAYOUT_RESERVATION": ("9010", "9020"),
    "PAYOUT_RELEASE": ("9010", "9020"),
    "SANDBOX_FUNDING": ("9010", "9040"),
}

# Codes that carry a per-Mercury-account sub-account when the writer
# knows the account: cash and reservations are per account in Blaze.
SUB_ACCOUNT_CODES = ("1010", "1020")


def lines_for(kind: str, amount_cents: int):
    """[(line_no, account_code, debit_cents, credit_cents)] or None
    for an unknown kind. One equal debit/credit pair, always."""
    pair = KIND_ACCOUNTS.get(kind)
    if pair is None or not amount_cents:
        return None
    debit, credit = pair if amount_cents > 0 else (pair[1], pair[0])
    cents = abs(int(amount_cents))
    return [(1, debit, cents, 0), (2, credit, 0, cents)]
