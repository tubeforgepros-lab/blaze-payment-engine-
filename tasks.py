"""Plaid Transfer execution for the single configured destination account.

Sandbox only in this tranche: ``PLAID_ENV`` defaults to sandbox and any
other value is refused, so no configuration of this code can move real
money. Enabling production requires a later, separately reviewed change
plus the reconciliation work described in the fix plan.

The Plaid SDK is imported lazily so the API boots and tests run without
provider credentials. No access token is ever returned to a caller or
logged here.
"""

from __future__ import annotations

import os

import db

REQUIRED_ENV = (
    "PLAID_CLIENT_ID",
    "PLAID_SECRET",
    "PLAID_ACCESS_TOKEN",
    "PLAID_ACCOUNT_ID",
    "PLAID_LEGAL_NAME",
)


class PayoutConfigError(Exception):
    """Configuration is missing/unsafe. Raised before any funds are reserved."""


class PayoutRejected(Exception):
    """Plaid definitely did not create a transfer (e.g. declined authorization).

    Only this outcome may release a reservation automatically. Every other
    provider/network error is treated by the caller as UNKNOWN, because a
    transfer may exist even if its response was lost.
    """


def plaid_env() -> str:
    return (os.getenv("PLAID_ENV") or "sandbox").strip().lower()


def ensure_payout_config() -> None:
    if plaid_env() != "sandbox":
        raise PayoutConfigError(
            "Only PLAID_ENV=sandbox is supported in this tranche; "
            "production enablement needs a separate reviewed change."
        )
    missing = [name for name in REQUIRED_ENV if not os.getenv(name)]
    if missing:
        raise PayoutConfigError(
            "Missing required Plaid configuration: " + ", ".join(missing)
        )


def cents_to_amount(amount_cents: int) -> str:
    sign = "-" if amount_cents < 0 else ""
    cents = abs(amount_cents)
    return f"{sign}{cents // 100}.{cents % 100:02d}"


def _plaid_client():
    import plaid
    from plaid.api import plaid_api

    config = plaid.Configuration(
        host=plaid.Environment.Sandbox,
        api_key={
            "clientId": os.environ["PLAID_CLIENT_ID"],
            "secret": os.environ["PLAID_SECRET"],
        },
    )
    return plaid_api.PlaidApi(plaid.ApiClient(config))


def execute_plaid_payout(job: dict) -> dict:
    """Create one sandbox ACH credit to the configured destination.

    Returns provider IDs on success. Raises PayoutRejected only when the
    authorization decision proves no transfer was created.
    """
    ensure_payout_config()
    from plaid.model.ach_class import ACHClass
    from plaid.model.transfer_authorization_create_request import (
        TransferAuthorizationCreateRequest,
    )
    from plaid.model.transfer_authorization_user_in_request import (
        TransferAuthorizationUserInRequest,
    )
    from plaid.model.transfer_create_request import TransferCreateRequest
    from plaid.model.transfer_network import TransferNetwork
    from plaid.model.transfer_type import TransferType

    client = _plaid_client()
    access_token = os.environ["PLAID_ACCESS_TOKEN"]
    account_id = os.environ["PLAID_ACCOUNT_ID"]

    auth = client.transfer_authorization_create(
        TransferAuthorizationCreateRequest(
            access_token=access_token,
            account_id=account_id,
            type=TransferType("credit"),
            network=TransferNetwork("ach"),
            amount=cents_to_amount(job["amount_cents"]),
            ach_class=ACHClass("ppd"),
            user=TransferAuthorizationUserInRequest(
                legal_name=os.environ["PLAID_LEGAL_NAME"]
            ),
        )
    ).to_dict()["authorization"]

    if auth.get("decision") != "approved":
        raise PayoutRejected(
            f"Plaid authorization {auth.get('decision', 'not approved')}"
        )

    # Persist before creating the transfer: if the create response is lost,
    # reconciliation can still find the transfer by authorization ID.
    db.record_provider_ids(job["idempotency_key"], authorization_id=auth["id"])

    transfer = client.transfer_create(
        TransferCreateRequest(
            access_token=access_token,
            account_id=account_id,
            authorization_id=auth["id"],
            description="BlazePay",
        )
    ).to_dict()["transfer"]

    return {
        "provider_authorization_id": auth["id"],
        "provider_transfer_id": transfer["id"],
    }


def ensure_status_config() -> None:
    """Status reads need only client credentials, and still sandbox only."""
    if plaid_env() != "sandbox":
        raise PayoutConfigError("Only PLAID_ENV=sandbox is supported in this tranche.")
    missing = [n for n in ("PLAID_CLIENT_ID", "PLAID_SECRET") if not os.getenv(n)]
    if missing:
        raise PayoutConfigError("Missing required Plaid configuration: " + ", ".join(missing))


def fetch_plaid_transfer(job: dict) -> dict | None:
    """Read one transfer by transfer ID, else by authorization ID.

    Returns None when the job has no provider ID to look up. Provider errors
    propagate: the caller must leave the job untouched, never guess.
    """
    ensure_status_config()
    transfer_id = job.get("provider_transfer_id")
    authorization_id = job.get("provider_authorization_id")
    if not transfer_id and not authorization_id:
        return None
    from plaid.model.transfer_get_request import TransferGetRequest

    request = (TransferGetRequest(transfer_id=transfer_id) if transfer_id
               else TransferGetRequest(authorization_id=authorization_id))
    return _plaid_client().transfer_get(request).to_dict()["transfer"]
