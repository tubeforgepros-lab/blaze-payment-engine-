"""Plaid Auth/Balance + approved ACH originator: the aggregator's
external-bank ACH funding rail, DISABLED and client-less by default.

The boundary first, because everything here follows from it: Plaid
Auth verifies and links an external bank account and can provide ACH
details to an approved originator, and Plaid Balance reads a balance.
Neither moves money. ACH is the only pull rail in this slice, and the
only thing that can originate an ACH debit is an approved ACH
originator -- Plaid Transfer after Plaid approves it for this team,
or a contracted ACH originator bank/processor. No such approved
production client exists in this repo (``tasks.py`` is sandbox-only
Plaid Transfer, refused outside sandbox, for credits to one test
destination; ``plaid_readonly.py`` is masked eyes only), so this
module is the default-off adapter interface plus its state machine,
exercised by mocks only. It contains no HTTP client, no NACHA file
generation, and no way to reach a provider: a live client must be
injected by a later, separately approved change.

Sequence, in order, with no shortcut:

1. Plaid Link enrollment (outside this module) leaves an opaque
   enrollment/item/account reference and a secret-store reference
   for the access token -- a name, never a value. The user's ACH
   debit authorization is recorded here as an opaque record
   (``record_ach_authorization``): no authorization record, no ACH.
2. Auth + Balance recheck through the injectable client. An Auth
   numbers response is discarded except verification status: routing
   and account numbers and access tokens are never stored, logged or
   returned, in plaintext or otherwise. A verified account and an
   enough balance are information, not money, and seed nothing.
3. The approved ACH originator authorizes and creates the debit,
   keyed by this module's event reference as the provider
   idempotency key, under the $1 default caps. Originator not
   configured/approved, or no client wired: the cycle is
   ``blocked``/``originator_missing`` and seeds nothing.
4. Status arrives by bounded poll or signature-verified webhook,
   idempotent by event/webhook reference, never moving backwards:
   AUTHORIZATION_REQUIRED -> PENDING -> POSTED -> SETTLED, or
   FAILED, or RETURNED. Pending and posted-to-the-ACH-network are
   not settled money. A returned/reversed/NSF ACH never seeds, is
   never compensated here, and blocks the money stage until a human
   acknowledges it after review.
5. Pool seeding is never done here. This module writes no ledger
   entry and no Injector row, so there is no second credit
   authority: settled external funding is recorded, and when the
   real deposit posts at Mercury the existing Injector seeds the
   pool exactly once by Mercury transaction ID. This adapter then
   only links its settled event to that credited deposit by hashed
   reference and exact amount. If Mercury later reverses the
   deposit, the Injector's own reversal entry is the compensation;
   this module just keeps the cycle blocked for a human.

Gates, all false by default: ``PLAID_AUTH_FUNDING_ENABLED`` (the
aggregator stage), ``PLAID_TRANSFER_ENABLED`` (required on top when
the originator kind is ``plaid_transfer``) and
``ACH_ORIGINATOR_APPROVED``. Caps ``PLAID_AUTH_FUNDING_MAX_CENTS`` and
``PLAID_AUTH_FUNDING_DAILY_MAX_CENTS`` default to 100 ($1). See
PLAID_AUTH_AGGREGATOR.md for the exact provider approvals missing.
"""

from __future__ import annotations

import hashlib
import os
import re
import uuid
from datetime import datetime, timezone

import db
import mercury

AUTHORIZATION_REQUIRED = "AUTHORIZATION_REQUIRED"
PENDING = "PENDING"
POSTED = "POSTED"          # posted to the ACH network, not settled
SETTLED = "SETTLED"        # originator says settled; Injector still seeds
LINKED = "LINKED_TO_INJECTOR"
FAILED = "FAILED"
RETURNED = "RETURNED"      # returned / reversed / NSF; blocks, manual
AUTH_VERIFIED = "AUTH_VERIFIED"
AUTH_UNVERIFIED = "AUTH_UNVERIFIED"

_VERIFIED = {"verified", "automatically_verified", "manually_verified"}
_PROVIDER_STATUS = {
    "pending": PENDING, "posted": POSTED, "settled": SETTLED,
    "funds_available": SETTLED, "failed": FAILED, "cancelled": FAILED,
    "canceled": FAILED, "returned": RETURNED, "reversed": RETURNED,
    "nsf": RETURNED,
}
_ALLOWED = {
    AUTHORIZATION_REQUIRED: {PENDING, POSTED, SETTLED, FAILED, RETURNED},
    PENDING: {POSTED, SETTLED, FAILED, RETURNED},
    POSTED: {SETTLED, FAILED, RETURNED},
    SETTLED: {RETURNED},   # a settled ACH can still be returned
    LINKED: {RETURNED},
    FAILED: set(), RETURNED: set(),
}
# Settled/linked stay pollable: a late return must be caught, not missed.
_POLLABLE = (PENDING, POSTED, SETTLED, LINKED)
_ORIGINATOR_KINDS = ("plaid_transfer", "ach_processor")
# A secret-store / environment NAME, never a value. This module never
# reads the named secret; the injected client boundary resolves it.
_SECRET_REF = re.compile(r"[A-Z][A-Z0-9_]{2,80}")
_RETURN_CODE = re.compile(r"R[0-9]{2}")


class PlaidAuthFundingError(Exception):
    """Refused before any provider call or state change."""


def _gate(name: str) -> bool:
    return (os.getenv(name) or "").strip().lower() == "true"


def enabled() -> bool:
    return _gate("PLAID_AUTH_FUNDING_ENABLED")


def transfer_enabled() -> bool:
    return _gate("PLAID_TRANSFER_ENABLED")


def max_cents() -> int:
    return mercury._positive_env("PLAID_AUTH_FUNDING_MAX_CENTS", 100)


def daily_max_cents() -> int:
    return mercury._positive_env("PLAID_AUTH_FUNDING_DAILY_MAX_CENTS", 100)


def _ref(kind: str, value) -> str | None:
    if value is None or str(value) == "":
        return None
    return hashlib.sha256(
        f"blaze-plaid-ach:{kind}:{value}".encode()).hexdigest()[:32]


def _config() -> dict:
    """Opaque refs and gate state only; raw env values never leave."""
    kind = (os.getenv("ACH_ORIGINATOR_KIND") or "").strip().lower()
    secret_ref = (os.getenv("PLAID_AUTH_FUNDING_TOKEN_SECRET_REF")
                  or "").strip()
    return {
        "enrollment_ref": _ref(
            "enrollment", os.getenv("PLAID_AUTH_FUNDING_ENROLLMENT_REF")),
        "item_ref": _ref("item", os.getenv("PLAID_AUTH_FUNDING_ITEM_REF")),
        "account_ref": _ref(
            "account", os.getenv("PLAID_AUTH_FUNDING_ACCOUNT_REF")),
        "originator_ref": _ref("originator", os.getenv("ACH_ORIGINATOR_REF")),
        "originator_kind": kind if kind in _ORIGINATOR_KINDS else None,
        "originator_approved": _gate("ACH_ORIGINATOR_APPROVED"),
        "token_secret_ref": (secret_ref
                             if _SECRET_REF.fullmatch(secret_ref) else None),
        "token_secret_ref_invalid": bool(secret_ref)
        and not _SECRET_REF.fullmatch(secret_ref),
    }


def originator_configured(cfg: dict | None = None) -> bool:
    cfg = _config() if cfg is None else cfg
    if not (cfg["originator_ref"] and cfg["originator_kind"]
            and cfg["originator_approved"]):
        return False
    # Plaid Transfer needs its own gate on top of the approval flag.
    return cfg["originator_kind"] != "plaid_transfer" or transfer_enabled()


def status() -> dict:
    """Configuration only; zero provider calls, no database touch."""
    cfg = _config()
    return {
        "plaid_auth_funding": "ach_aggregator_adapter",
        "enabled": enabled(), "plaid_transfer_enabled": transfer_enabled(),
        "originator_kind": cfg["originator_kind"],
        "originator_configured": originator_configured(cfg),
        "enrollment_configured": bool(cfg["enrollment_ref"]
                                      and cfg["account_ref"]),
        "token_secret_ref_configured": bool(cfg["token_secret_ref"]),
        "live_client_wired": all(_gate(n) for n in (
                "PLAID_TRANSFER_LIVE_ENABLED", "PLAID_AUTH_FUNDING_ENABLED",
                "PLAID_TRANSFER_ENABLED", "ACH_ORIGINATOR_APPROVED")), "nacha_files": False,
        "auth_numbers_stored": False, "credits_ledger": False,
        "seeds_pool": False, "max_cents": max_cents(),
        "daily_max_cents": daily_max_cents(), "provider_calls": 0,
        "detail": "Plaid Auth/Balance verify and read; they move no "
                  "money. ACH origination needs an approved Plaid "
                  "Transfer or ACH originator, absent here, and only "
                  "the Injector seeds the pool from a settled "
                  "Mercury deposit."}


def init_db() -> None:
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute("""CREATE TABLE IF NOT EXISTS plaid_auth_checks (
                   check_ref TEXT PRIMARY KEY,
                   enrollment_ref TEXT, account_ref TEXT,
                   auth_status TEXT NOT NULL, balance_result TEXT NOT NULL,
                   checked_at TEXT NOT NULL)""")
        # The user's ACH debit authorization, as an opaque record:
        # hashed refs, a cap and a status. No name, no bank numbers.
        cur.execute("""CREATE TABLE IF NOT EXISTS ach_user_authorizations (
                   authorization_ref TEXT PRIMARY KEY,
                   enrollment_ref TEXT NOT NULL, account_ref TEXT NOT NULL,
                   method TEXT NOT NULL,
                   max_cents BIGINT NOT NULL CHECK (max_cents > 0),
                   status TEXT NOT NULL, authorized_at TEXT NOT NULL,
                   revoked_at TEXT, created_at TEXT NOT NULL)""")
        cur.execute("""CREATE TABLE IF NOT EXISTS plaid_auth_funding_events (
                   event_ref TEXT PRIMARY KEY,
                   enrollment_ref TEXT, account_ref TEXT,
                   ach_authorization_ref TEXT NOT NULL,
                   originator_ref TEXT, provider_authorization_ref TEXT,
                   transfer_ref TEXT,
                   amount_cents BIGINT NOT NULL CHECK (amount_cents > 0),
                   status TEXT NOT NULL, return_code TEXT,
                   blocking INTEGER NOT NULL DEFAULT 0,
                   mercury_txn_ref TEXT, injector_linked_at TEXT,
                   settled_at TEXT, returned_at TEXT,
                   created_at TEXT NOT NULL, updated_at TEXT NOT NULL)""")
        cur.execute("""CREATE TABLE IF NOT EXISTS plaid_ach_webhook_events (
                   webhook_ref TEXT PRIMARY KEY, event_ref TEXT NOT NULL,
                   provider_status TEXT NOT NULL,
                   received_at TEXT NOT NULL)""")
        conn.commit()
    finally:
        conn.close()


_EVENT_COLS = ("event_ref", "enrollment_ref", "account_ref",
               "ach_authorization_ref", "originator_ref",
               "provider_authorization_ref", "transfer_ref",
               "amount_cents", "status", "return_code", "blocking",
               "mercury_txn_ref", "injector_linked_at", "settled_at",
               "returned_at", "created_at", "updated_at")


def _event(row) -> dict | None:
    if row is None:
        return None
    out = dict(zip(_EVENT_COLS, row))
    out["amount_cents"] = int(out["amount_cents"])
    out["blocking"] = bool(out["blocking"])
    # Eligibility is a statement about evidence, never a credit.
    out["settled_evidence"] = out["status"] in (SETTLED, LINKED)
    out["pool_seeded_by_adapter"] = False
    out["ledger_credit"] = "none_injector_only"
    return out


def _fetch_event(cur, event_ref):
    cur.execute(db.q(
        f"SELECT {', '.join(_EVENT_COLS)} FROM plaid_auth_funding_events "
        "WHERE event_ref = ?"), (event_ref,))
    return _event(cur.fetchone())


def get_event(event_id) -> dict | None:
    init_db()
    conn = db.get_conn()
    try:
        return _fetch_event(conn.cursor(), _ref("event", event_id))
    finally:
        conn.close()


def record_ach_authorization(authorization_id, *, max_cents_authorized,
                             method="plaid_link", consent_confirmed=False,
                             authorized_at=None) -> dict:
    """Record one user ACH debit authorization from the Link/consent
    flow. Refuses unconfirmed consent; stores hashed refs only.
    Re-recording the same authorization is a no-op, never a widening."""
    cfg = _config()
    if consent_confirmed is not True:
        raise PlaidAuthFundingError(
            "An ACH authorization record needs confirmed user consent.")
    if method not in ("plaid_link", "signed_record"):
        raise PlaidAuthFundingError("Unknown ACH authorization method.")
    if not (cfg["enrollment_ref"] and cfg["account_ref"]):
        raise PlaidAuthFundingError(
            "No Plaid Link enrollment/account reference is configured.")
    if (isinstance(max_cents_authorized, bool)
            or not isinstance(max_cents_authorized, int)
            or not 0 < max_cents_authorized <= 2**63 - 1):
        raise PlaidAuthFundingError(
            "max_cents_authorized must be a positive BIGINT integer.")
    init_db()
    ref, now = _ref("ach-authorization", authorization_id), db._now()
    conn = db.get_conn()
    try:
        conn.cursor().execute(db.q(
            "INSERT INTO ach_user_authorizations (authorization_ref, "
            "enrollment_ref, account_ref, method, max_cents, status, "
            "authorized_at, created_at) VALUES (?, ?, ?, ?, ?, 'ACTIVE', "
            "?, ?) ON CONFLICT (authorization_ref) DO NOTHING"),
            (ref, cfg["enrollment_ref"], cfg["account_ref"], method,
             max_cents_authorized, authorized_at or now, now))
        conn.commit()
        cur = conn.cursor()
        cur.execute(db.q(
            "SELECT authorization_ref, method, max_cents, status, "
            "authorized_at FROM ach_user_authorizations "
            "WHERE authorization_ref = ?"), (ref,))
        row = cur.fetchone()
    finally:
        conn.close()
    return {"authorization_ref": row[0], "method": row[1],
            "max_cents": int(row[2]), "status": row[3],
            "authorized_at": row[4], "bank_numbers_stored": False}


def revoke_ach_authorization(authorization_id) -> dict:
    """Revocation stops every future debit under the record at once."""
    init_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q(
            "UPDATE ach_user_authorizations SET status = 'REVOKED', "
            "revoked_at = ? WHERE authorization_ref = ? "
            "AND status = 'ACTIVE'"),
            (db._now(), _ref("ach-authorization", authorization_id)))
        changed = max(cur.rowcount, 0)
        conn.commit()
    finally:
        conn.close()
    return {"revoked": bool(changed)}


def _verification(raw) -> str:
    """Verification status ONLY out of an Auth response. Numbers,
    tokens and everything else in it are discarded unread beyond
    this one field."""
    if not isinstance(raw, dict):
        return AUTH_UNVERIFIED
    value = raw.get("verification_status")
    if value is None and isinstance(raw.get("accounts"), list) \
            and raw["accounts"] and isinstance(raw["accounts"][0], dict):
        value = raw["accounts"][0].get("verification_status")
    return (AUTH_VERIFIED if isinstance(value, str)
            and value.strip().lower() in _VERIFIED else AUTH_UNVERIFIED)


def recheck(client, amount_cents: int) -> dict:
    """Auth + Balance recheck via the injectable client.

    The client gets opaque refs and the token secret-store NAME; it
    returns verification status and a normalized USD available-cents
    figure. Only the status and enough/not_enough/unknown are kept --
    not the balance, never numbers or tokens. Seeds nothing.
    """
    cfg = _config()
    check = {"auth_status": AUTH_UNVERIFIED, "balance_result": "unknown",
             "enrollment_ref": cfg["enrollment_ref"],
             "account_ref": cfg["account_ref"], "checked_at": db._now(),
             "ledger_credit": "none", "pool_seeded_by_adapter": False,
             "money_moved": False}
    args = {"enrollment_ref": cfg["enrollment_ref"],
            "item_ref": cfg["item_ref"], "account_ref": cfg["account_ref"],
            "token_secret_ref": cfg["token_secret_ref"]}
    try:
        check["auth_status"] = _verification(client.auth_get(**args))
        balance = client.balance_get(**args)
    except Exception as exc:  # unknown, never $0 and never "enough"
        check["error_class"] = type(exc).__name__
        balance = None
    if isinstance(balance, dict) and balance.get("currency") == "USD" \
            and isinstance(balance.get("available_cents"), int) \
            and not isinstance(balance.get("available_cents"), bool):
        check["balance_result"] = (
            "enough" if balance["available_cents"] >= amount_cents
            else "not_enough")
    init_db()
    conn = db.get_conn()
    try:
        conn.cursor().execute(db.q(
            "INSERT INTO plaid_auth_checks (check_ref, enrollment_ref, "
            "account_ref, auth_status, balance_result, checked_at) "
            "VALUES (?, ?, ?, ?, ?, ?)"),
            (_ref("check", uuid.uuid4()), check["enrollment_ref"],
             check["account_ref"], check["auth_status"],
             check["balance_result"], check["checked_at"]))
        conn.commit()
    finally:
        conn.close()
    return check


def _blocked(reason, detail, **kw) -> dict:
    return {"status": "blocked", "reason": reason, "detail": detail,
            "enabled": enabled(), "pool_seeded_by_adapter": False,
            "ledger_credit": "none_injector_only", "seeds": 0, **kw}


def request_funding(request: dict, client, originator) -> dict:
    """One ACH debit request, idempotent by the caller's event ID.

    An existing event is returned without a second provider write
    (an AUTHORIZATION_REQUIRED event may resume, because the
    originator protocol requires the event ref as its idempotency
    key). Caps, the user authorization record and a fresh
    Auth/Balance recheck all come before the originator is touched.
    """
    cfg = _config()
    event_id = request.get("event_id") if isinstance(request, dict) else None
    amount = request.get("amount_cents") if isinstance(request, dict) else None
    if not event_id or isinstance(amount, bool) \
            or not isinstance(amount, int) or amount <= 0:
        return _blocked("malformed_request",
                        "event_id and positive integer amount_cents "
                        "are required; nothing was requested.")
    event_ref = _ref("event", event_id)
    init_db()
    conn = db.get_conn()
    try:
        existing = _fetch_event(conn.cursor(), event_ref)
    finally:
        conn.close()
    if existing is not None and existing["amount_cents"] != amount:
        return _blocked("idempotency_conflict",
                        "That event ID already names a different "
                        "amount; nothing was requested again.",
                        event=existing)
    if existing is not None and existing["status"] != AUTHORIZATION_REQUIRED:
        return {"status": "ok", "outcome": "existing", "event": existing,
                "pool_seeded_by_adapter": False, "seeds": 0}
    if amount > max_cents():
        return _blocked("cap_exceeded",
                        f"Amount exceeds the {max_cents()}c ACH cap.")
    if not (cfg["enrollment_ref"] and cfg["account_ref"]
            and cfg["token_secret_ref"]):
        return _blocked("enrollment_missing",
                        "No Plaid Link enrollment/account reference or "
                        "token secret-store reference is configured.")
    auth_ref = _ref("ach-authorization",
                    request.get("ach_authorization_id"))
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q(
            "SELECT max_cents, status, enrollment_ref, account_ref "
            "FROM ach_user_authorizations WHERE authorization_ref = ?"),
            (auth_ref,))
        record = cur.fetchone()
        today = datetime.now(timezone.utc).date().isoformat()
        cur.execute(db.q(
            "SELECT COALESCE(SUM(amount_cents), 0) FROM "
            "plaid_auth_funding_events WHERE substr(created_at, 1, 10) = ? "
            "AND status <> 'FAILED' AND event_ref <> ?"),
            (today, event_ref))
        spent_today = int(cur.fetchone()[0])
    finally:
        conn.close()
    if record is None or record[1] != "ACTIVE" \
            or record[2] != cfg["enrollment_ref"] \
            or record[3] != cfg["account_ref"]:
        return _blocked("ach_authorization_missing",
                        "No active user ACH authorization record for "
                        "this enrollment; no ACH was requested.")
    if amount > int(record[0]):
        return _blocked("ach_authorization_cap",
                        "Amount exceeds what the user authorized.")
    if spent_today + amount > daily_max_cents():
        return _blocked("daily_cap_exceeded",
                        f"Daily {daily_max_cents()}c ACH cap reached.")
    check = recheck(client, amount)
    if check["auth_status"] != AUTH_VERIFIED:
        return _blocked("auth_unverified",
                        "Plaid Auth did not verify the account; no "
                        "ACH was requested and nothing seeded.",
                        check=check)
    if check["balance_result"] != "enough":
        return _blocked("balance_" + check["balance_result"],
                        "Plaid Balance did not show enough; a balance "
                        "is information, not money. Nothing seeded.",
                        check=check)
    now = db._now()
    conn = db.get_conn()
    try:
        conn.cursor().execute(db.q(
            "INSERT INTO plaid_auth_funding_events (event_ref, "
            "enrollment_ref, account_ref, ach_authorization_ref, "
            "originator_ref, amount_cents, status, created_at, "
            "updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT (event_ref) DO NOTHING"),
            (event_ref, cfg["enrollment_ref"], cfg["account_ref"], auth_ref,
             cfg["originator_ref"], amount, AUTHORIZATION_REQUIRED,
             now, now))
        conn.commit()
    finally:
        conn.close()
    # The originator boundary: opaque refs, the secret-store NAME and
    # the event ref as the provider idempotency key. Bank numbers, if
    # an approved originator needs them, move Plaid -> originator
    # inside that client; they never pass through or rest here.
    args = {"idempotency_key": event_ref, "amount_cents": amount,
            "enrollment_ref": cfg["enrollment_ref"],
            "item_ref": cfg["item_ref"], "account_ref": cfg["account_ref"],
            "ach_authorization_ref": auth_ref,
            "token_secret_ref": cfg["token_secret_ref"],
            "direction": "ach_debit_to_mercury"}
    try:
        authorization = originator.authorize(**args)
        if not isinstance(authorization, dict) \
                or authorization.get("decision") != "approved":
            _transition(event_ref, FAILED)
            return _blocked("originator_declined",
                            "The ACH originator did not approve; no "
                            "debit exists and nothing seeded.",
                            event=get_event(event_id))
        transfer = originator.create_transfer(
            **args,
            provider_authorization_ref=_ref(
                "provider-authorization",
                authorization.get("authorization_id")))
    except Exception as exc:
        # Ambiguous: the event stays AUTHORIZATION_REQUIRED and the
        # cycle blocks. A resume reuses the same idempotency key;
        # nothing is guessed settled or failed.
        return _blocked("originator_unknown",
                        "The ACH originator call did not prove an "
                        "outcome; manual/poll reconciliation, never a "
                        "blind second debit.",
                        error_class=type(exc).__name__,
                        event=get_event(event_id))
    transfer = transfer if isinstance(transfer, dict) else {}
    conn = db.get_conn()
    try:
        conn.cursor().execute(db.q(
            "UPDATE plaid_auth_funding_events SET "
            "provider_authorization_ref = ?, transfer_ref = ?, "
            "updated_at = ? WHERE event_ref = ?"),
            (_ref("provider-authorization",
                  authorization.get("authorization_id")),
             _ref("transfer", transfer.get("transfer_id")), db._now(),
             event_ref))
        conn.commit()
    finally:
        conn.close()
    outcome = apply_provider_status(
        event_id, transfer.get("status") or "pending",
        amount_cents=transfer.get("amount_cents"),
        mercury_transaction_id=transfer.get("mercury_transaction_id"))
    return {"status": "ok" if outcome["outcome"] != "anomaly" else "blocked",
            "reason": outcome.get("reason"), "outcome": outcome["outcome"],
            "ach_initiated": 1, "event": outcome.get("event"),
            "pool_seeded_by_adapter": False, "seeds": 0}


def _transition(event_ref, target, *, return_code=None,
                mercury_txn_ref=None) -> bool:
    now = db._now()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q(
            "UPDATE plaid_auth_funding_events SET status = ?, "
            "return_code = COALESCE(?, return_code), "
            "mercury_txn_ref = COALESCE(?, mercury_txn_ref), "
            "blocking = CASE WHEN ? = 'RETURNED' THEN 1 ELSE blocking END, "
            "settled_at = CASE WHEN ? = 'SETTLED' AND settled_at IS NULL "
            "THEN ? ELSE settled_at END, "
            "returned_at = CASE WHEN ? = 'RETURNED' THEN ? "
            "ELSE returned_at END, updated_at = ? WHERE event_ref = ?"),
            (target, return_code, mercury_txn_ref, target, target, now,
             target, now, now, event_ref))
        changed = max(cur.rowcount, 0)
        conn.commit()
    finally:
        conn.close()
    return bool(changed)


def apply_provider_status(event_id, provider_status, *, amount_cents=None,
                          return_code=None,
                          mercury_transaction_id=None) -> dict:
    """One poll/webhook evidence item, idempotent and never backwards.

    Settled evidence only records settlement; the Injector seeds.
    Returned/reversed/NSF blocks. An amount mismatch or an
    unrecognised status is an anomaly and changes nothing.
    """
    init_db()
    event_ref = _ref("event", event_id)
    conn = db.get_conn()
    try:
        event = _fetch_event(conn.cursor(), event_ref)
    finally:
        conn.close()
    if event is None:
        return {"outcome": "anomaly", "reason": "unknown_event",
                "event": None}
    target = _PROVIDER_STATUS.get(
        str(provider_status or "").strip().lower())
    if target is None:
        return {"outcome": "anomaly", "reason": "unknown_provider_status",
                "event": event}
    if amount_cents is not None and amount_cents != event["amount_cents"]:
        return {"outcome": "anomaly", "reason": "amount_mismatch",
                "event": event}
    txn_ref = _ref("mercury-transaction", mercury_transaction_id)
    if txn_ref and event["mercury_txn_ref"] \
            and txn_ref != event["mercury_txn_ref"]:
        return {"outcome": "anomaly", "reason": "mercury_txn_mismatch",
                "event": event}
    if target == event["status"] or (
            event["status"] == LINKED and target == SETTLED):
        if txn_ref and not event["mercury_txn_ref"]:
            _transition(event_ref, event["status"], mercury_txn_ref=txn_ref)
            event = get_event(event_id)
        return {"outcome": "unchanged", "event": event}
    if target not in _ALLOWED.get(event["status"], set()):
        return {"outcome": "ignored_backward", "event": event}
    code = (str(return_code).strip().upper()
            if return_code and _RETURN_CODE.fullmatch(
                str(return_code).strip().upper()) else None)
    _transition(event_ref, target, return_code=code,
                mercury_txn_ref=txn_ref)
    return {"outcome": target.lower(), "event": get_event(event_id)}


def record_webhook(webhook_id, event_id, provider_status, *,
                   signature_verified=False, **evidence) -> dict:
    """Signature-verified webhook evidence, deduped by webhook ID.
    No HTTP route exists here; a future receiver must verify the
    provider signature first and may then call only this."""
    if signature_verified is not True:
        return _blocked("webhook_unverified",
                        "An unverified webhook is not evidence; "
                        "nothing changed.")
    init_db()
    webhook_ref = _ref("webhook", webhook_id)
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q(
            "INSERT INTO plaid_ach_webhook_events (webhook_ref, "
            "event_ref, provider_status, received_at) "
            "VALUES (?, ?, ?, ?) ON CONFLICT (webhook_ref) DO NOTHING"),
            (webhook_ref, _ref("event", event_id),
             str(provider_status or "")[:32], db._now()))
        fresh = max(cur.rowcount, 0)
        conn.commit()
    finally:
        conn.close()
    if not fresh:
        return {"status": "ok", "outcome": "duplicate_webhook",
                "event": get_event(event_id),
                "pool_seeded_by_adapter": False, "seeds": 0}
    out = apply_provider_status(event_id, provider_status, **evidence)
    return {"status": "blocked" if out["outcome"] == "anomaly" else "ok",
            **out, "pool_seeded_by_adapter": False, "seeds": 0}


def link_settled() -> dict:
    """Link settled events to Injector-credited Mercury deposits.

    Reads ``mercury_injections`` (CREDITED, production) and matches
    by hashed transaction reference and exact amount only -- never by
    amount alone, never by guessing. Writes no ledger or Injector
    row: the deposit was seeded by the Injector whether or not this
    link ever happens.
    """
    init_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT event_ref, amount_cents, mercury_txn_ref FROM "
            "plaid_auth_funding_events WHERE status = 'SETTLED' "
            "AND mercury_txn_ref IS NOT NULL")
        events = cur.fetchall()
        if not events:
            return {"linked": 0, "mismatches": 0}
        cur.execute(
            "SELECT transaction_id, amount_cents FROM mercury_injections "
            "WHERE environment = 'production' AND status = 'CREDITED'")
        credited = {_ref("mercury-transaction", txn): int(cents)
                    for txn, cents in cur.fetchall()}
        linked = mismatches = 0
        for event_ref, cents, txn_ref in events:
            if txn_ref not in credited:
                continue  # not posted/credited at Mercury yet
            if credited[txn_ref] != int(cents):
                mismatches += 1
                continue
            cur.execute(db.q(
                "UPDATE plaid_auth_funding_events SET status = ?, "
                "injector_linked_at = ?, updated_at = ? "
                "WHERE event_ref = ? AND status = 'SETTLED'"),
                (LINKED, db._now(), db._now(), event_ref))
            linked += max(cur.rowcount, 0)
        conn.commit()
    finally:
        conn.close()
    return {"linked": linked, "mismatches": mismatches}


def reconcile_sweep_evidence(event_id, mercury_transaction_id, *,
                             amount_cents) -> dict:
    """The Plaid Ledger -> Mercury sweep evidence gate.

    A settled debit is Plaid Ledger evidence only: it seeds nothing,
    funds no payer, and no code here initiates a Ledger withdrawal
    (no such API is verified in the approval packet; the operator
    sweeps outside this code). Mercury funding exists only when the
    existing Injector has CREDITED a real settled Mercury deposit.
    This records the operator's Mercury transaction ID (hashed)
    against an already-SETTLED event of the exact amount, then lets
    ``link_settled`` link it -- hashed reference and exact amount
    only. Deposit not credited yet: blocked, unlinked, and the
    ordinary cycle links it later if and when the Injector credits
    that exact transaction. Writes no ledger or Injector row.
    """
    event = get_event(event_id)
    if event is None or event["status"] not in (SETTLED, LINKED):
        return _blocked("sweep_event_not_settled",
                        "Only a settled ACH event can carry sweep "
                        "evidence; nothing changed.", event=event)
    if not mercury_transaction_id or isinstance(amount_cents, bool) \
            or amount_cents != event["amount_cents"]:
        return _blocked("sweep_amount_mismatch",
                        "Sweep evidence must name the Mercury "
                        "transaction and the exact event amount; "
                        "nothing changed.", event=event)
    out = apply_provider_status(
        event_id, "settled", amount_cents=amount_cents,
        mercury_transaction_id=mercury_transaction_id)
    if out["outcome"] == "anomaly":
        return _blocked("sweep_anomaly",
                        "Sweep evidence conflicts with the recorded "
                        "event; nothing was guessed.", event=get_event(event_id))
    link = link_settled()
    event = get_event(event_id)
    if event["status"] != LINKED:
        return _blocked("mercury_not_credited",
                        "The Injector has not credited that exact "
                        "Mercury transaction; settled Ledger money "
                        "funds nothing here.", event=event, **link)
    return {"status": "ok", "outcome": "linked_to_injector",
            "event": event, "pool_seeded_by_adapter": False,
            "ledger_credit": "none_injector_only", "seeds": 0, **link}


def acknowledge_return(event_id, *, confirm=False) -> dict:
    """A human, after review, clears a return's block. This credits,
    debits and compensates nothing: any Mercury-side reversal is the
    Injector's own compensating entry."""
    if confirm is not True:
        raise PlaidAuthFundingError(
            "Acknowledging a returned ACH needs confirm=true.")
    init_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q(
            "UPDATE plaid_auth_funding_events SET blocking = 0, "
            "updated_at = ? WHERE event_ref = ? AND status = 'RETURNED'"),
            (db._now(), _ref("event", event_id)))
        changed = max(cur.rowcount, 0)
        conn.commit()
    finally:
        conn.close()
    return {"acknowledged": bool(changed), "ledger_credit": "none"}


def run_cycle(client=None, originator=None, request=None) -> dict:
    """The aggregator stage. Disabled is a no-op that touches no
    database and no provider. Enabled without an approved, wired ACH
    originator blocks the money stage. Enabled and wired (mocks in
    this repo): optional new request, bounded poll of open and
    settled events, Injector link, and any unacknowledged return or
    anomaly blocks."""
    if not enabled():
        return {"status": "skipped", "reason": "disabled",
                "enabled": False, "provider_calls": 0, "seeds": 0,
                "pool_seeded_by_adapter": False,
                "detail": "PLAID_AUTH_FUNDING_ENABLED is not true; "
                          "no Plaid or ACH call, no database touch."}
    if mercury.validate_environment() != "production":
        return _blocked("production_only",
                        "ACH aggregator funding is production only; "
                        "sandbox dummy money never enters this cycle.")
    cfg = _config()
    if cfg["token_secret_ref_invalid"]:
        return _blocked("token_secret_ref_invalid",
                        "PLAID_AUTH_FUNDING_TOKEN_SECRET_REF must be a "
                        "secret-store/environment NAME, never a value.")
    if not originator_configured(cfg) or originator is None \
            or client is None:
        return _blocked(
            "originator_missing",
            "No approved ACH originator is configured and wired "
            "(Plaid Transfer approval or a contracted ACH "
            "originator bank/processor, plus a reviewed live "
            "client). Plaid Auth/Balance alone move no money; "
            "nothing was requested or seeded.",
            originator_kind=cfg["originator_kind"],
            originator_configured=originator_configured(cfg))
    init_db()
    counts = {"ach_initiated": 0, "polled": 0, "settled": 0,
              "returned": 0, "linked": 0, "anomalies": 0}
    if request is not None:
        out = request_funding(request, client, originator)
        if out["status"] == "blocked":
            return {**out, **counts}
        counts["ach_initiated"] = int(out.get("ach_initiated") or 0)
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        marks = ", ".join("?" * len(_POLLABLE))
        cur.execute(db.q(
            f"SELECT event_ref, transfer_ref, status FROM "
            f"plaid_auth_funding_events WHERE status IN ({marks}) "
            "ORDER BY created_at, event_ref LIMIT 20"), _POLLABLE)
        open_events = cur.fetchall()
    finally:
        conn.close()
    for event_ref, transfer_ref, _ in open_events:
        try:
            evidence = originator.get_transfer(
                idempotency_key=event_ref, transfer_ref=transfer_ref)
        except Exception:
            counts["anomalies"] += 1  # unknown stays unknown, and blocks
            continue
        counts["polled"] += 1
        if not isinstance(evidence, dict):
            counts["anomalies"] += 1
            continue
        # Poll evidence is keyed by the stored ref, so apply it by ref.
        out = _apply_by_ref(event_ref, evidence)
        if out["outcome"] == "anomaly":
            counts["anomalies"] += 1
        elif out["outcome"] == "settled":
            counts["settled"] += 1
        elif out["outcome"] == "returned":
            counts["returned"] += 1
    link = link_settled()
    counts["linked"], counts["anomalies"] = (
        link["linked"], counts["anomalies"] + link["mismatches"])
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute("SELECT COUNT(*) FROM plaid_auth_funding_events "
                    "WHERE blocking = 1")
        blocking_returns = int(cur.fetchone()[0])
    finally:
        conn.close()
    if blocking_returns:
        return _blocked("ach_returned",
                        "A returned/reversed/NSF ACH is unacknowledged. "
                        "It never seeded or compensated here; a human "
                        "reviews it (any Mercury reversal is the "
                        "Injector's entry) before money stages run.",
                        blocking_returns=blocking_returns, **counts)
    if counts["anomalies"]:
        return _blocked("ach_anomaly",
                        "ACH poll/link evidence was unknown or "
                        "mismatched; nothing was guessed.", **counts)
    return {"status": "ok", "reason": None, "enabled": True,
            "originator_kind": cfg["originator_kind"], "seeds": 0,
            "pool_seeded_by_adapter": False,
            "ledger_credit": "none_injector_only", **counts,
            "detail": "Settled ACH evidence recorded only; the "
                      "Injector seeds the pool once from the settled "
                      "Mercury deposit."}


def _apply_by_ref(event_ref, evidence: dict) -> dict:
    """apply_provider_status for a stored ref (poll path): the raw
    event ID is deliberately not stored anywhere to re-derive it."""
    conn = db.get_conn()
    try:
        event = _fetch_event(conn.cursor(), event_ref)
    finally:
        conn.close()
    if event is None:
        return {"outcome": "anomaly", "reason": "unknown_event"}
    target = _PROVIDER_STATUS.get(
        str(evidence.get("status") or "").strip().lower())
    if target is None or (evidence.get("amount_cents") is not None
                          and evidence["amount_cents"]
                          != event["amount_cents"]):
        return {"outcome": "anomaly", "reason": "unknown_or_mismatch"}
    txn_ref = _ref("mercury-transaction",
                   evidence.get("mercury_transaction_id"))
    if txn_ref and event["mercury_txn_ref"] \
            and txn_ref != event["mercury_txn_ref"]:
        return {"outcome": "anomaly", "reason": "mercury_txn_mismatch"}
    if target == event["status"] or (event["status"] == LINKED
                                     and target == SETTLED):
        if txn_ref and not event["mercury_txn_ref"]:
            _transition(event_ref, event["status"], mercury_txn_ref=txn_ref)
        return {"outcome": "unchanged"}
    if target not in _ALLOWED.get(event["status"], set()):
        return {"outcome": "ignored_backward"}
    code = evidence.get("return_code")
    code = (str(code).strip().upper() if code and _RETURN_CODE.fullmatch(
        str(code).strip().upper()) else None)
    _transition(event_ref, target, return_code=code, mercury_txn_ref=txn_ref)
    return {"outcome": target.lower()}
