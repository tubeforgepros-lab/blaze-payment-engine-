"""Plaid Transfer execution for the single configured destination account.

Sandbox only in this tranche: ``PLAID_ENV`` defaults to sandbox and any
other value is refused, so no configuration of this code can move real
money. Enabling production requires a later, separately reviewed change.

The destination is, in order: both ``PLAID_ACCESS_TOKEN`` and
``PLAID_ACCOUNT_ID`` from the environment, else the sandbox test item
stored by the one-time ``POST /v1/sandbox/setup``. The stored sandbox
token is plaintext in the database -- acceptable only because it is a
fake test item; production requires encrypted token storage first.

Written against the pinned plaid-python SDK in requirements.txt (the
Fern-style ``plaid.Plaid`` client). The SDK is imported lazily so the API
boots and tests run without provider credentials. No access token is
ever returned to a caller or logged here.
"""

from __future__ import annotations

import os

import db

# First Platypus Bank: Plaid's non-OAuth sandbox test institution.
SANDBOX_INSTITUTION_ID = "ins_109508"


class PayoutConfigError(Exception):
    """Configuration is missing/unsafe. Raised before any funds are reserved."""


class PayoutRejected(Exception):
    """Plaid definitely did not create a transfer (e.g. declined authorization).

    Only this outcome may release a reservation automatically. Every other
    provider/network error is treated by the caller as UNKNOWN, because a
    transfer may exist even if its response was lost.
    """


class SandboxSetupError(Exception):
    """Sandbox setup could not complete; nothing was stored."""


class SandboxSimulationError(Exception):
    """Sandbox event simulation failed; local state was not guessed."""


def plaid_env() -> str:
    return (os.getenv("PLAID_ENV") or "sandbox").strip().lower()


def _require_sandbox() -> None:
    if plaid_env() != "sandbox":
        raise PayoutConfigError(
            "Only PLAID_ENV=sandbox is supported in this tranche; "
            "production enablement needs a separate reviewed change."
        )


def _require_env(names) -> None:
    missing = [n for n in names if not os.getenv(n)]
    if missing:
        raise PayoutConfigError(
            "Missing required Plaid configuration: " + ", ".join(missing)
        )


# Canonical name first. The last name is a known operator typo
# (missing "D") accepted as an alias so a sandbox service is not
# blocked on renaming a secret in the host store. A production
# secret variable is deliberately never read here.
_PLAID_SECRET_ENV_NAMES = (
    "PLAID_SECRET",
    "PLAID_SANDBOX_SECRET",
    "PLAID_SANBOX_SECRET",
)


def _plaid_secret() -> str | None:
    """Resolve the sandbox secret; refused outside PLAID_ENV=sandbox."""
    _require_sandbox()
    for name in _PLAID_SECRET_ENV_NAMES:
        value = os.getenv(name)
        if value:
            return value
    return None


def _require_plaid_secret() -> str:
    secret = _plaid_secret()
    if not secret:
        raise PayoutConfigError(
            "Missing required Plaid configuration: PLAID_SECRET"
        )
    return secret


def configured_destination() -> dict | None:
    """Env destination (both vars) wins; else the stored sandbox item.

    Internal only -- the result contains an access token. Setting exactly
    one of the two env vars is a configuration error, never a guess.
    """
    token, account = os.getenv("PLAID_ACCESS_TOKEN"), os.getenv("PLAID_ACCOUNT_ID")
    if bool(token) != bool(account):
        raise PayoutConfigError(
            "PLAID_ACCESS_TOKEN and PLAID_ACCOUNT_ID must be set together "
            "or both left unset (to use sandbox setup)."
        )
    if token:
        return {"access_token": token, "account_id": account, "source": "environment"}
    stored = db.get_sandbox_destination()
    return {**stored, "source": "database"} if stored else None


def ensure_payout_config() -> None:
    _require_sandbox()
    _require_env(("PLAID_CLIENT_ID", "PLAID_LEGAL_NAME"))
    _require_plaid_secret()
    if configured_destination() is None:
        raise PayoutConfigError(
            "No destination configured: run POST /v1/sandbox/setup, or set "
            "PLAID_ACCESS_TOKEN and PLAID_ACCOUNT_ID."
        )


def ensure_status_config() -> None:
    """Status reads need only client credentials, and still sandbox only.

    /transfer/get looks up by transfer/authorization ID, so reconciliation
    does not need the destination token at all.
    """
    _require_sandbox()
    _require_env(("PLAID_CLIENT_ID",))
    _require_plaid_secret()


def cents_to_amount(amount_cents: int) -> str:
    sign = "-" if amount_cents < 0 else ""
    cents = abs(amount_cents)
    return f"{sign}{cents // 100}.{cents % 100:02d}"


def _plaid_client():
    secret = _require_plaid_secret()  # refuses non-sandbox first
    _require_env(("PLAID_CLIENT_ID",))
    from plaid import Plaid
    from plaid.environment import PlaidEnvironment

    return Plaid(
        environment=PlaidEnvironment.SANDBOX,
        client_id=os.environ["PLAID_CLIENT_ID"],
        secret=secret,
    )


def _as_dict(value) -> dict:
    if isinstance(value, dict):
        return value
    if hasattr(value, "model_dump"):
        return value.model_dump()
    return vars(value)


def _provider_error(exc: Exception) -> str:
    """Plaid error code/message only -- never credentials or tokens."""
    body = getattr(exc, "body", None)
    if isinstance(body, dict) and body.get("error_code"):
        return f"Plaid {body['error_code']}: {body.get('error_message') or ''}".strip()
    return f"Plaid request failed ({type(exc).__name__})."


def create_sandbox_destination(client=None) -> dict:
    """Create one sandbox test item and store it as the destination.

    Uses Plaid's sandbox-only /sandbox/public_token/create (bypasses Link),
    exchanges the public token, and selects a depository checking account.
    Stores nothing unless every step succeeds. The caller checks for an
    existing destination first, and the DB singleton makes a race safe:
    the first stored item wins.
    """
    ensure_status_config()
    client = client or _plaid_client()
    try:
        public = _as_dict(client.sandbox.create_public_token(
            institution_id=SANDBOX_INSTITUTION_ID,
            initial_products=["transfer"],
        ))["public_token"]
        exchanged = _as_dict(client.item.exchange_public_token(public_token=public))
        accounts = _as_dict(client.accounts.get(
            access_token=exchanged["access_token"]))["accounts"]
    except Exception as exc:
        raise SandboxSetupError(_provider_error(exc)) from None

    accounts = [_as_dict(a) for a in accounts]
    depository = [a for a in accounts if a.get("type") == "depository"]
    chosen = next((a for a in depository if a.get("subtype") == "checking"),
                  depository[0] if depository else None)
    if not chosen or not chosen.get("account_id"):
        raise SandboxSetupError("Sandbox item has no depository account.")
    return db.store_sandbox_destination({
        "access_token": exchanged["access_token"],
        "account_id": chosen["account_id"],
        "item_id": exchanged.get("item_id"),
        "institution_id": SANDBOX_INSTITUTION_ID,
        "account_mask": chosen.get("mask"),
        "account_type": chosen.get("type"),
        "account_subtype": chosen.get("subtype"),
    })


def execute_plaid_payout(job: dict, client=None) -> dict:
    """Create one sandbox ACH credit to the configured destination.

    Returns provider IDs on success. Raises PayoutRejected only when the
    authorization stage proves no transfer was created (a declined
    decision, or any authorization error before transfer creation).
    """
    ensure_payout_config()
    destination = configured_destination()
    client = client or _plaid_client()
    try:
        auth = _as_dict(client.transfer.authorization.create(
            access_token=destination["access_token"],
            account_id=destination["account_id"],
            type="credit",
            network="ach",
            amount=cents_to_amount(job["amount_cents"]),
            ach_class="ppd",
            user={"legal_name": os.environ["PLAID_LEGAL_NAME"]},
        ))["authorization"]
    except Exception as exc:
        # Transfer creation was never called, so no transfer can
        # exist for this job: definite non-execution, not UNKNOWN.
        raise PayoutRejected(_provider_error(exc)) from None
    auth = _as_dict(auth)

    if auth.get("decision") != "approved":
        raise PayoutRejected(
            f"Plaid authorization {auth.get('decision', 'not approved')}"
        )

    # Persist before creating the transfer: if the create response is lost,
    # reconciliation can still find the transfer by authorization ID.
    db.record_provider_ids(job["idempotency_key"], authorization_id=auth["id"])

    transfer = _as_dict(_as_dict(client.transfer.create(
        access_token=destination["access_token"],
        account_id=destination["account_id"],
        authorization_id=auth["id"],
        description="BlazePay",
    ))["transfer"])

    return {
        "provider_authorization_id": auth["id"],
        "provider_transfer_id": transfer["id"],
    }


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
    kwargs = ({"transfer_id": transfer_id} if transfer_id
              else {"authorization_id": authorization_id})
    return _as_dict(_as_dict(_plaid_client().transfer.get(**kwargs))["transfer"])


# Plaid sandbox transfers never advance on their own: a credit stays
# pending until /sandbox/transfer/simulate is called, one compatible
# event at a time (pending -> posted -> settled). funds_available is
# only applicable to ACH debits, so a payout credit stops at settled.
_SIMULATE_TO_SETTLED = {
    db.SUBMITTED: ("posted", "settled"),  # Plaid: pending
    db.POSTED: ("settled",),
    db.SETTLED: (),
}


def simulate_sandbox_settled(job: dict, client=None) -> list:
    """Simulate the sandbox events that settle one existing transfer.

    Sandbox only, and only the transfer already stored on the job --
    this never creates a transfer and moves no money, fake or real
    (Plaid: a simulated event takes no transaction, even in Sandbox).
    The caller syncs first, so the job status says which events remain.
    An invalid-transition error means Plaid is already past that event
    (e.g. advanced in the Dashboard); it is skipped, never forced, and
    the caller's follow-up sync records Plaid's actual status. Any
    other provider error raises, with the error code/message only.

    Returns the event types Plaid accepted, in order.
    """
    ensure_status_config()  # refuses non-sandbox before any call
    transfer_id = job.get("provider_transfer_id")
    if not transfer_id:
        raise SandboxSimulationError("Payout has no Plaid transfer ID.")
    events = _SIMULATE_TO_SETTLED.get(job["status"])
    if events is None:
        raise SandboxSimulationError(
            f"A {job['status']} payout cannot be simulated to settled."
        )
    if not events:
        return []
    client = client or _plaid_client()
    simulated = []
    for event_type in events:
        try:
            client.sandbox.simulate_transfer(
                transfer_id=transfer_id, event_type=event_type
            )
        except Exception as exc:
            body = getattr(exc, "body", None)
            code = body.get("error_code") if isinstance(body, dict) else None
            if code == "SANDBOX_TRANSFER_EVENT_TRANSITION_INVALID":
                continue  # already advanced; sync will show the truth
            raise SandboxSimulationError(_provider_error(exc)) from None
        simulated.append(event_type)
    return simulated
