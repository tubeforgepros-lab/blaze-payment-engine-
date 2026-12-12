"""The Injector is THE source of all Blaze money.

One named funding source exists in production: ``mercury_injector_pool``
(injector.SOURCE). Stripe, a direct Mercury deposit and a Mercury AR
invoice are only ways money can ARRIVE in the confirmed Mercury source
account; none of them is a balance Blaze can spend, none credits the
ledger, and there is no fake/seed/manual source. Money becomes Blaze
money at exactly one moment: the Injector sees a real settled
(``sent``) Mercury deposit and credits it once.

Every spend draws on that pool and nothing else, enforced where the
write happens, not just labelled here:

- internal transfers: mercury_worker runs an Injector cycle, then
  requires injector.available_for_job() to cover the job on top of the
  real Mercury balance. A Mercury balance the Injector never credited
  (drift, money older than the lookback, a pending deposit) is not
  spendable.
- movement rails: movements.execute_order runs an Injector cycle,
  then requires injector.available_for_movement() to cover amount+fee
  after every other shared-pool hold.

Both are tested with a real (mock) Mercury balance and no injection:
the write is refused and no provider write call is made.

Attribution is honest about its limits. Stripe settled cents are only
payouts uniquely matched to an Injector CREDITED deposit. Everything
else credited is one unattributed Mercury-deposit total: direct
ACH/wire/check pushes, paid AR invoices and unmatched/batched Stripe
payouts are indistinguishable from the Mercury fields Blaze stores, so
the invoice source reports settled_cents=None rather than inventing a
split. Stripe matched + unattributed == credited deposits, always.
This module is read-only: no provider call, no ledger write.
"""

from __future__ import annotations

import os

import db
import injector
import mercury
import stripe_depositor


def _on(name: str) -> bool:
    return (os.getenv(name) or "").strip().lower() == "true"


def _totals() -> tuple[int, int]:
    """(credited deposits, Stripe-matched credited) in cents."""
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q(
            "SELECT COALESCE(SUM(amount_cents),0) FROM mercury_injections "
            "WHERE environment = ? AND status = 'CREDITED'"),
            (mercury.mercury_env(),))
        credited = int(cur.fetchone()[0])
        cur.execute(db.q(
            "SELECT COALESCE(SUM(i.amount_cents),0) FROM stripe_payouts p "
            "JOIN mercury_injections i "
            "ON i.transaction_id = p.mercury_transaction_id "
            "WHERE p.stripe_env = 'live' AND i.environment = ? "
            "AND i.status = 'CREDITED'"), (mercury.mercury_env(),))
        return credited, int(cur.fetchone()[0])
    finally:
        conn.close()


def registry() -> dict:
    """Source status for capabilities/health. No provider call."""
    production = mercury.mercury_env() == "production"
    credited, stripe_settled = _totals() if production else (0, 0)
    configured = bool(production and mercury.configured_accounts())
    stripe = stripe_depositor.status()
    pool = injector.pool_balance() if production else None
    return {
        "source": injector.SOURCE,
        "source_name": "Mercury Injector pool",
        "sole_funding_source": True,
        "credit_rule": "Only a real settled Mercury deposit, credited "
                       "once by the Injector, becomes Blaze money. "
                       "No seed, manual, pending, invoice, Checkout, "
                       "webhook or payout credit exists.",
        "spend_rule": "Internal transfers and every movement rail draw "
                      "only on this pool (available_for_job / "
                      "available_for_movement), on top of the real "
                      "Mercury balance; un-injected balance is not "
                      "spendable.",
        "environment": mercury.mercury_env(),
        "injector_enabled": injector.injector_enabled(),
        "configured": configured,
        "credited_deposits_cents": credited,
        "pool": pool,
        "sources": [
            {"id": "stripe", "name": "Stripe Checkout -> payout to Mercury",
             "enabled": stripe["stripe_depositor_enabled"],
             "configured": bool(stripe["key_configured"]
                                and stripe["webhook_secret_configured"]
                                and stripe["checkout_urls_configured"]),
             "stripe_env": stripe["stripe_env"],
             "settled_cents": stripe_settled,
             "settled_basis": "live payouts uniquely matched to an "
                              "Injector-credited Mercury deposit",
             "credits_ledger": False},
            {"id": "mercury_deposit",
             "name": "Direct Mercury deposit (ACH/wire/check push)",
             "enabled": injector.injector_enabled(),
             "configured": configured,
             "settled_cents": credited - stripe_settled,
             "settled_basis": "Injector-credited deposits not "
                              "attributed to Stripe; includes paid "
                              "invoices and unmatched/batched payouts",
             "credits_ledger": False},
            {"id": "mercury_invoice", "name": "Mercury AR invoice",
             "enabled": _on("INVOICES_ENABLED"),
             "configured": bool(production and mercury.token_configured()),
             "settled_cents": None,
             "settled_basis": "not separately attributable from stored "
                              "Mercury fields; a paid invoice lands in "
                              "the unattributed Mercury-deposit total",
             "credits_ledger": False},
        ],
    }
