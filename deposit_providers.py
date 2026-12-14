"""Deposit provider adapters for the Injector.

``MercuryDetectionProvider`` is real and read-only. It lists settled
transactions on the confirmed Mercury source account so the Injector
can credit money that already arrived. It cannot start a deposit:
the Mercury API has no external-bank pull (no ACH debit from another
bank), so money must be PUSHED in from outside -- ACH push, wire,
instant payment, check, or revenue such as the gated Stripe
depositor. Pulling from someone else's bank would need a separate,
contracted third-party ACH provider, the account holder's
authorization to debit their account, credentials, and the
compliance that comes with it: a separate project, not a stub here.
(The former external-pull stub was removed 2026-12-11; it always
refused before any row was written, so no stored intent can name it,
and provider is a plain text column -- old rows of any provider
still read back unchanged.)
"""

from __future__ import annotations

from typing import Protocol, runtime_checkable

import mercury


class DepositProviderError(Exception):
    pass


@runtime_checkable
class DepositProvider(Protocol):
    name: str

    def initiate_deposit(self, *, idempotency_key: str,
                         amount_cents: int) -> dict:
        """Start money moving, or refuse honestly. Never fake success."""
        ...

    def list_settlement_page(self, *, account_id: str, start: str, end: str,
                             limit: int, offset: int) -> list[dict]:
        """One page of provider transactions, Mercury-shaped."""
        ...

    def available_balance_cents(self, account_id: str) -> int | None:
        ...


class MercuryDetectionProvider:
    """Settlement source only. Read-only: no Mercury write call exists."""

    name = "mercury_detection"

    def initiate_deposit(self, *, idempotency_key: str,
                         amount_cents: int) -> dict:
        raise DepositProviderError(
            "Mercury detection cannot initiate a deposit: the Mercury "
            "API has no external pull. Money must be pushed into the "
            "account from outside; the Injector then credits it.")

    def list_settlement_page(self, *, account_id, start, end, limit,
                             offset) -> list[dict]:
        return mercury.list_transactions(account_id, start=start, end=end,
                                         limit=limit, offset=offset)

    def available_balance_cents(self, account_id: str) -> int | None:
        for account in mercury.get_accounts():
            if account.get("id") == account_id:
                # Missing/malformed balance: None (unknown), never $0.
                return mercury._cents_or_none(
                    account.get("availableBalance"))
        return None


PROVIDERS = {p.name: p for p in (MercuryDetectionProvider(),)}
