"""Deposit provider adapters for the Injector.

Two very different things share one small interface:

- ``MercuryDetectionProvider`` is real and read-only. It lists settled
  transactions on the confirmed Mercury source account so the Injector
  can credit money that already arrived. It cannot start a deposit:
  the Mercury API has no external pull (no ACH debit from another
  bank), which is why the first dollars must be pushed in from outside.
- ``ExternalPullProvider`` is a deliberately empty stub for a future
  ACH-debit provider. It contains no network code and never fakes
  success: disabled by default, and even explicitly enabled with
  credentials present it refuses as not implemented. Making it real
  needs a contracted provider, the account holder's authorization to
  debit their account, credentials, and the compliance that comes
  with pulling money -- none of which a stub may pretend to have.
"""

from __future__ import annotations

import os
from typing import Protocol, runtime_checkable

import mercury


class DepositProviderError(Exception):
    pass


class DepositProviderDisabled(DepositProviderError):
    pass


class DepositProviderNotImplemented(DepositProviderError):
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
                return mercury.dollars_to_cents(
                    account.get("availableBalance", 0))
        return None


class ExternalPullProvider:
    """Stub. No network code, no fake success, ever (see module note)."""

    name = "external_pull"

    @staticmethod
    def enabled() -> bool:
        return (os.getenv("INJECTOR_EXTERNAL_PULL_ENABLED") or ""
                ).strip().lower() == "true"

    @staticmethod
    def credentials_configured() -> bool:
        # Presence only; the value is never read, returned or logged.
        return bool(os.getenv("INJECTOR_EXTERNAL_PULL_API_KEY"))

    def _refuse(self):
        if not self.enabled():
            raise DepositProviderDisabled(
                "External pull is disabled (INJECTOR_EXTERNAL_PULL_ENABLED "
                "is not true). No deposit was started and nothing credited.")
        if not self.credentials_configured():
            raise DepositProviderDisabled(
                "External pull has no provider credentials configured. "
                "No deposit was started and nothing credited.")
        raise DepositProviderNotImplemented(
            "External pull is not implemented: it needs a real ACH-debit "
            "provider, account-holder authorization and compliance "
            "review. No deposit was started and nothing credited.")

    def initiate_deposit(self, *, idempotency_key: str,
                         amount_cents: int) -> dict:
        self._refuse()

    def list_settlement_page(self, *, account_id, start, end, limit,
                             offset) -> list[dict]:
        self._refuse()

    def available_balance_cents(self, account_id: str) -> int | None:
        self._refuse()


PROVIDERS = {p.name: p for p in
             (MercuryDetectionProvider(), ExternalPullProvider())}
