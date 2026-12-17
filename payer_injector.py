"""Payer injector: the default-off outbound ("push fiat") authority.

One stage under the worker aggregator's single lock, never a
scheduler, HTTP endpoint or live client of its own:

    plaid_auth_funding -> reconciliation -> injector
      -> payer_injector (this module) -> automation -> transfer_worker

It can push only money the Injector already credited as settled and
held in one named enrolled Mercury account -- never pending, manual,
simulated or another account's money, and never a dollar it creates.
Four rails, all behind an immutable, consent-confirmed, expiring
authorization and a confirm=true local payout record:

- ``mercury_internal``: queues exactly one existing Mercury job via
  ``mercury.create_job`` (job + hold + negative ledger entry, one
  deterministic key). The transfer worker still sends it, under its
  own gates and checks; only the aggregator's validated scope may
  claim a payer-owned job, one job total per cycle.
- ``ach_credit``: an injectable approved-originator client only. No
  HTTP client, NACHA file or live wiring exists here, and no approved
  production originator is configured in this repo, so in practice
  this rail blocks as ``originator_missing`` and sends nothing.
  Direction is hard-coded credit/ACH (never env-selectable), Plaid
  Auth numbers are discarded except verification status, authorize
  must say approved before create, stage idempotency keys are
  deterministic, and a create response is never immediate settlement:
  pending/submitted stays SUBMITTED until a later poll proves settled.

- ``wise_payout``: an injectable Wise client only (USD to USD, one
  hashed business profile and recipient, operator/signed record
  only). ``amount_cents`` is the TOTAL source debit including Wise's
  fee, so the quote must match it exactly (fee + target = total)
  before anything is reserved; same-currency fees may exceed the $1
  caps, which simply refuses. Create-plus-fund is one collapsed
  client write, never immediate settlement, and SCA/approval-required
  is blocking UNKNOWN, never success or a blind retry. No live or
  sandbox client is wired here or in the aggregator
  (``wise_payout_sandbox.py`` is a separate proof client).
  Funding-model honesty: the Mercury hold is an accounting constraint
  against settled Injector-held money, NOT Wise funding -- Wise funds
  from a Wise balance. Live Wise-balance funding/reconciliation and
  Mercury top-up accounting must be designed and approved before any
  live wiring; the client-less default enforces that. See
  WISE_PAYOUT.md.

- ``mercury_rtp``: modular Mercury RTP/FedNow adapter
  (``mercury_rtp.py``) delegating to the existing movements
  real_time_payment lifecycle, approval or direct mode bound in the
  authorization. Client-less unless every payer/Mercury/movement gate
  is true; ACH fallback is explicit-policy only before a write or
  after definite FAILED, never after UNKNOWN or human rejection.

Historical TubeForge banker Plaid code was deliberately NOT
transplanted: it had env-selectable direction, immediate settlement
and no UNKNOWN. Only authorize -> approved -> create, integer cents
and deterministic idempotency were kept as concepts. Nothing here
assumes a deployed direction or linked account.

Fail-closed, like every money stage: a cycle needs the aggregator's
same-cycle reconciliation report and Injector summary, rechecks
money_safety plus skipped/disabled/unconfigured/truncated/blocking
Injector outcomes itself, and when execution is blocked it only
syncs (mirrors internal jobs, polls existing ACH reads) -- it queues,
reserves and submits nothing. At most one new payer action per cycle,
oldest first. SUBMITTING/UNKNOWN, anomalies and unacknowledged
returns block downstream money; ambiguous provider outcomes are
UNKNOWN with the hold spent and are never blindly resent or requeued
-- a human resolves them with gates off.

Gates, all false by default: PAYER_INJECTOR_ENABLED,
PAYER_ACH_CREDIT_ENABLED, PAYER_ACH_ORIGINATOR_APPROVED,
PAYER_WISE_ENABLED, PAYER_WISE_APPROVED (plus
MERCURY_TRANSFERS_ENABLED, and PLAID_TRANSFER_ENABLED when
ACH_ORIGINATOR_KIND=plaid_transfer). Caps PAYER_INJECTOR_MAX_CENTS
and PAYER_INJECTOR_DAILY_MAX_CENTS default to 100 ($1), on top of the
Mercury caps. No bank number or token value is stored, logged or
returned; the token reference is a secret-store NAME only.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
from datetime import datetime, timezone

import db
import injector
import mercury
import mercury_rtp
import movements
import money_safety
import plaid_auth_funding

INTERNAL = "mercury_internal"
ACH_CREDIT = "ach_credit"
WISE = "wise_payout"
RTP = "mercury_rtp"
CREATED = "CREATED"
QUEUED = mercury.QUEUED
SUBMITTING = mercury.SUBMITTING
SUBMITTED = mercury.SUBMITTED
SETTLED = mercury.SETTLED
FAILED = mercury.FAILED
REVERSED = mercury.REVERSED
RETURNED = "RETURNED"
UNKNOWN = mercury.UNKNOWN

_RAILS = (INTERNAL, ACH_CREDIT, WISE, RTP)
_EXTERNAL = (ACH_CREDIT, WISE, RTP)
_DIRECTION = {INTERNAL: "internal_transfer", ACH_CREDIT: "ach_credit",
              WISE: "wise_payout", RTP: "mercury_rtp"}
_BLOCKING_INJECTOR_OUTCOMES = frozenset({
    "amount_mismatch", "account_mismatch", "direction_mismatch",
    "status_mismatch", "malformed_transaction", "unknown_status"})
_PROVIDER_STATUS = {
    "pending": SUBMITTED, "posted": SUBMITTED, "submitted": SUBMITTED,
    "settled": SETTLED, "funds_available": SETTLED,
    "failed": FAILED, "cancelled": FAILED, "canceled": FAILED,
    "returned": RETURNED, "nsf": RETURNED, "reversed": REVERSED}
_ORIGINATOR_KINDS = ("plaid_transfer", "ach_processor")
_SECRET_REF = re.compile(r"[A-Z][A-Z0-9_]{2,80}")
_RETURN_CODE = re.compile(r"R[0-9]{2}")
_POLL_LIMIT = 20


class PayerInjectorError(Exception):
    """Refused before any provider call or state change."""


class PayerProviderRejected(Exception):
    """Injectable-client signal for a DEFINITE non-execution. Every
    other provider exception is ambiguous and becomes UNKNOWN."""


class PayerApprovalRequired(Exception):
    """Provider SCA / approval challenge (e.g. Wise 403
    x-2fa-approval). Before a write it blocks untouched; during a
    write it is UNKNOWN with the hold spent -- never success, never
    a blind retry. ``transfer_id``, if the client knows one, is
    hashed into the payout as evidence for the human drill."""

    def __init__(self, message="", *, transfer_id=None):
        super().__init__(message)
        self.transfer_id = transfer_id


def _gate(name: str) -> bool:
    return (os.getenv(name) or "").strip().lower() == "true"


def enabled() -> bool:
    return _gate("PAYER_INJECTOR_ENABLED")


def ach_credit_enabled() -> bool:
    return _gate("PAYER_ACH_CREDIT_ENABLED")


def originator_approved() -> bool:
    return _gate("PAYER_ACH_ORIGINATOR_APPROVED")


def wise_enabled() -> bool:
    return _gate("PAYER_WISE_ENABLED")


def wise_approved() -> bool:
    return _gate("PAYER_WISE_APPROVED")


def wise_live_enabled() -> bool:
    return _gate("PAYER_WISE_LIVE_ENABLED")


def rtp_enabled() -> bool:
    return _gate("PAYER_RTP_ENABLED")


def rtp_approved() -> bool:
    return _gate("PAYER_RTP_APPROVED")


def max_cents() -> int:
    return mercury._positive_env("PAYER_INJECTOR_MAX_CENTS", 100)


def daily_max_cents() -> int:
    return mercury._positive_env("PAYER_INJECTOR_DAILY_MAX_CENTS", 100)


def _now_dt() -> datetime:
    return datetime.now(timezone.utc)


def _now() -> str:
    return _now_dt().isoformat()


def _ref(kind: str, value) -> str | None:
    if value is None or str(value) == "":
        return None
    return hashlib.sha256(
        f"blaze-payer:{kind}:{value}".encode()).hexdigest()[:32]


def _parse_time(value, name="expires_at") -> datetime:
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        raise PayerInjectorError(f"{name} must be an ISO timestamp.")
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def _positive_int(value, name) -> int:
    if isinstance(value, bool) or not isinstance(value, int) \
            or not 0 < value <= 2**63 - 1:
        raise PayerInjectorError(f"{name} must be a positive BIGINT integer.")
    return value


def _originator_config() -> dict:
    kind = (os.getenv("ACH_ORIGINATOR_KIND") or "").strip().lower()
    return {"kind": kind if kind in _ORIGINATOR_KINDS else None,
            "ref": _ref("originator", os.getenv("ACH_ORIGINATOR_REF")),
            "approved": originator_approved()}


def originator_configured(cfg: dict | None = None) -> bool:
    cfg = _originator_config() if cfg is None else cfg
    if not (cfg["kind"] and cfg["ref"] and cfg["approved"]):
        return False
    return cfg["kind"] != "plaid_transfer" or _gate("PLAID_TRANSFER_ENABLED")


def status() -> dict:
    """Configuration only; zero provider calls, no database touch."""
    cfg = _originator_config()
    return {"payer_injector": "default_off_outbound_authority",
            "enabled": enabled(),
            "ach_credit_enabled": ach_credit_enabled(),
            "ach_originator_approved": cfg["approved"],
            "originator_kind": cfg["kind"],
            "originator_configured": originator_configured(cfg),
            "plaid_transfer_enabled": _gate("PLAID_TRANSFER_ENABLED"),
            "wise_enabled": wise_enabled(),
            "wise_approved": wise_approved(),
            "wise_live_enabled": wise_live_enabled(),
            "rtp_enabled": rtp_enabled(), "rtp_approved": rtp_approved(),
            "rails": {
                INTERNAL: {"client": "mercury_job_queue",
                           "live_client_wired": False},
                ACH_CREDIT: {"enabled": ach_credit_enabled(),
                             "approved": cfg["approved"],
                             "configured": originator_configured(cfg),
                             "live_client_wired": False},
                WISE: {"enabled": wise_enabled(),
                       "approved": wise_approved(),
                       "currency": "USD",
                       "amount_is_total_source_debit_incl_fee": True,
                       "mercury_hold_is_accounting_only": True,
                       "live_balance_funding_designed": True,
                       "live_gate": wise_live_enabled(),
                       "live_client_wired": wise_live_enabled()
                       and wise_enabled() and wise_approved()},
                RTP: {"enabled": rtp_enabled(), "approved": rtp_approved(),
                      "adapter": "mercury_rtp.MercuryRtpAdapter",
                      "modes": ["approval", "direct"],
                      "live_client_wired": mercury_rtp.gates_on()}},
            "mercury_transfers_enabled": mercury.transfers_enabled(),
            "live_client_wired": False, "http_endpoint": False,
            "own_scheduler": False, "nacha_files": False,
            "bank_numbers_stored": False, "credits_ledger": False,
            "ach_direction": "credit_only_hard_coded",
            "max_cents": max_cents(), "daily_max_cents": daily_max_cents(),
            "provider_calls": 0,
            "detail": "Pushes only settled Injector-held money from one "
                      "enrolled account, under an immutable authorization. "
                      "Wise live is default-off behind a separate gate; see "
                      "PAYER_INJECTOR.md and WISE_PAYOUT.md."}


_AUTH_COLS = ("authorization_ref", "request_hash", "environment", "rail",
              "status", "source_account_id", "destination_account_id",
              "enrollment_ref", "item_ref", "account_ref",
              "token_secret_ref", "method", "max_cents", "currency",
              "consent_confirmed", "expires_at", "authorized_at",
              "revoked_at", "created_at", "updated_at")
_PAYOUT_COLS = ("payout_ref", "request_hash", "authorization_ref",
                "environment", "rail", "direction", "amount_cents",
                "currency", "status", "action_key", "source_account_id",
                "destination_account_id", "provider_authorization_ref",
                "transfer_ref", "mercury_transaction_id",
                "return_transaction_id", "return_code", "blocking",
                "failure_reason", "expires_at", "reserved_at", "settled_at",
                "returned_at", "acknowledged_at", "created_at", "updated_at")


def _fetch(cur, table, cols, column, value):
    cur.execute(db.q(f"SELECT {', '.join(cols)} FROM {table} "
                     f"WHERE {column} = ?"), (value,))
    row = cur.fetchone()
    return dict(zip(cols, row)) if row else None


def _auth(cur, ref):
    return _fetch(cur, "payer_authorizations", _AUTH_COLS,
                  "authorization_ref", ref)


def _payout(cur, ref):
    return _fetch(cur, "payer_payouts", _PAYOUT_COLS, "payout_ref", ref)


def _public_auth(a: dict) -> dict:
    return {"authorization_ref": a["authorization_ref"], "rail": a["rail"],
            "status": a["status"],
            "source_account_ref": mercury.account_ref(a["source_account_id"]),
            "destination_account_ref": (
                mercury.account_ref(a["destination_account_id"])
                if a["destination_account_id"] else None),
            "enrollment_ref": a["enrollment_ref"], "item_ref": a["item_ref"],
            "account_ref": a["account_ref"],
            "wise_profile_ref": (a["enrollment_ref"]
                                 if a["rail"] == WISE else None),
            "wise_recipient_ref": (a["account_ref"]
                                   if a["rail"] == WISE else None),
            "rtp_recipient_ref": (a["enrollment_ref"]
                                  if a["rail"] == RTP else None),
            "token_secret_ref_configured": bool(a["token_secret_ref"]),
            "method": a["method"], "max_cents": int(a["max_cents"]),
            "currency": a["currency"],
            "consent_confirmed": bool(a["consent_confirmed"]),
            "expires_at": a["expires_at"], "revoked_at": a["revoked_at"],
            "bank_numbers_stored": False}


def _public_payout(p: dict) -> dict:
    # Hashed refs only: no full account, Mercury transaction or action key.
    return {"payout_ref": p["payout_ref"],
            "authorization_ref": p["authorization_ref"], "rail": p["rail"],
            "direction": p["direction"],
            "amount_cents": int(p["amount_cents"]),
            "currency": p["currency"], "status": p["status"],
            "source_account_ref": mercury.account_ref(p["source_account_id"]),
            "destination_account_ref": (
                mercury.account_ref(p["destination_account_id"])
                if p["destination_account_id"] else None),
            "transfer_ref": p["transfer_ref"],
            "return_code": p["return_code"],
            "blocking": bool(p["blocking"]),
            "failure_reason": p["failure_reason"],
            "expires_at": p["expires_at"], "reserved_at": p["reserved_at"],
            "settled_at": p["settled_at"], "returned_at": p["returned_at"],
            "created_at": p["created_at"], "updated_at": p["updated_at"]}


def _production() -> None:
    if mercury.validate_environment() != "production":
        raise PayerInjectorError(
            "The payer injector is production only; sandbox dummy money "
            "never enters it.")


def _enrolled_id(ref, name) -> str:
    rows = [r for r in mercury.enrolled_accounts()
            if mercury.account_ref(r["account_id"]) == ref]
    if len(rows) != 1:
        raise PayerInjectorError(f"{name} is not an enrolled Mercury account.")
    return rows[0]["account_id"]


def record_authorization(authorization_id, *, rail, source_account_ref,
                         max_cents_authorized, expires_at,
                         consent_confirmed=False,
                         destination_account_ref=None, enrollment_ref=None,
                         item_ref=None, account_ref=None,
                         token_secret_ref=None,
                         wise_profile_ref=None, wise_recipient_ref=None,
                         rtp_recipient_ref=None, rtp_mode="approval",
                         rtp_ach_fallback=False,
                         method="operator_record") -> dict:
    """One immutable payer authorization (revocation is the only change).

    Internal binds two enrolled Mercury accounts; ACH credit binds an
    enrolled source to hashed enrollment/item/account refs and a token
    secret-store NAME; Wise binds an enrolled source to hashed
    wise-profile/recipient refs (migration 17 enrollment/account
    columns, USD only, operator/signed record only -- never a Plaid
    Link) and a token NAME. Same ID + same request is a no-op (a revoked
    record stays revoked); same ID + different request conflicts.
    Records consent evidence only -- it queues and moves nothing.
    """
    _production()
    if consent_confirmed is not True:
        raise PayerInjectorError("Confirmed consent is required.")
    if rail not in _RAILS:
        raise PayerInjectorError(f"rail must be one of {_RAILS}.")
    if method not in ("operator_record", "plaid_link", "signed_record"):
        raise PayerInjectorError("Unknown authorization method.")
    if not authorization_id or not isinstance(authorization_id, str):
        raise PayerInjectorError("authorization_id is required.")
    limit = _positive_int(max_cents_authorized, "max_cents_authorized")
    expiry = _parse_time(expires_at)
    if expiry <= _now_dt():
        raise PayerInjectorError("expires_at must be in the future.")
    source_id = _enrolled_id(source_account_ref, "source_account_ref")
    destination_id = None
    if rail == INTERNAL:
        if not destination_account_ref or enrollment_ref or account_ref \
                or token_secret_ref or wise_profile_ref \
                or wise_recipient_ref or rtp_recipient_ref:
            raise PayerInjectorError(
                "Internal needs a destination enrolled account and no ACH "
                "enrollment fields.")
        destination_id = _enrolled_id(destination_account_ref,
                                      "destination_account_ref")
        if destination_id == source_id:
            raise PayerInjectorError("Source and destination must differ.")
        enrollment = item = account = secret = None
    elif rail in _EXTERNAL:
        secret = (token_secret_ref or "").strip()
        if not _SECRET_REF.fullmatch(secret):
            raise PayerInjectorError(
                "token_secret_ref must be a secret-store/environment NAME, "
                "never a value.")
        if rail == ACH_CREDIT:
            if destination_account_ref or wise_profile_ref \
                    or wise_recipient_ref or rtp_recipient_ref \
                    or not (enrollment_ref and account_ref):
                raise PayerInjectorError(
                    "ACH credit needs enrollment/account refs and no "
                    "Mercury destination or Wise fields.")
            enrollment, item, account = (
                _ref("enrollment", enrollment_ref), _ref("item", item_ref),
                _ref("account", account_ref))
        elif rail == RTP:
            if method not in ("operator_record", "signed_record") \
                    or rtp_mode not in ("approval", "direct") \
                    or not isinstance(rtp_ach_fallback, bool):
                raise PayerInjectorError(
                    "RTP needs operator/signed record, approval or direct "
                    "mode, and a boolean ACH fallback policy.")
            if destination_account_ref or enrollment_ref or item_ref \
                    or account_ref or wise_profile_ref \
                    or wise_recipient_ref or not rtp_recipient_ref \
                    or secret != "MERCURY_PRODUCTION_TOKEN":
                raise PayerInjectorError(
                    "RTP needs one Mercury recipient ref, the Mercury "
                    "token NAME, and no other rail fields.")
            enrollment, item, account = (
                mercury_rtp.recipient_ref(rtp_recipient_ref), None, None)
            method = f"rtp_{rtp_mode}" + (
                "_ach_fallback" if rtp_ach_fallback else "")
        else:  # WISE, explicitly -- never an ACH else-branch
            if method not in ("operator_record", "signed_record"):
                raise PayerInjectorError(
                    "Wise authorization is operator_record or "
                    "signed_record only.")
            if destination_account_ref or enrollment_ref or item_ref \
                    or account_ref or rtp_recipient_ref \
                    or not (wise_profile_ref
                                           and wise_recipient_ref):
                raise PayerInjectorError(
                    "Wise needs wise profile/recipient refs and no "
                    "Mercury destination or ACH enrollment fields.")
            enrollment, item, account = (
                _ref("wise-profile", wise_profile_ref), None,
                _ref("wise-recipient", wise_recipient_ref))
    request = {"rail": rail, "source": source_id,
               "destination": destination_id, "enrollment": enrollment,
               "item": item, "account": account, "secret_name": secret,
               "method": method, "max_cents": limit, "currency": "USD",
               "expires_at": expiry.isoformat()}
    request_hash = hashlib.sha256(json.dumps(
        request, sort_keys=True).encode()).hexdigest()
    ref, now = _ref("authorization", authorization_id), _now()
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        db._begin(conn)
        existing = _auth(cur, ref)
        if existing is not None:
            conn.commit()
            if existing["request_hash"] != request_hash:
                raise PayerInjectorError(
                    "That authorization ID already names a different, "
                    "immutable authorization.")
            return _public_auth(existing)
        cur.execute(db.q(
            "INSERT INTO payer_authorizations (authorization_ref, "
            "request_hash, environment, rail, status, source_account_id, "
            "destination_account_id, enrollment_ref, item_ref, account_ref, "
            "token_secret_ref, method, max_cents, currency, "
            "consent_confirmed, expires_at, authorized_at, created_at, "
            "updated_at) VALUES (?, ?, 'production', ?, 'ACTIVE', ?, ?, ?, "
            "?, ?, ?, ?, ?, 'USD', 1, ?, ?, ?, ?)"),
            (ref, request_hash, rail, source_id, destination_id, enrollment,
             item, account, secret, method, limit, expiry.isoformat(),
             now, now, now))
        row = _auth(cur, ref)
        conn.commit()
        return _public_auth(row)
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    finally:
        conn.close()


def revoke_authorization(authorization_id, *, confirm=False) -> dict:
    """The one allowed change. Stops every future execution at once;
    an already-submitted payout is evidence, not rewritten here."""
    if confirm is not True:
        raise PayerInjectorError("Explicit confirm=true is required.")
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q(
            "UPDATE payer_authorizations SET status = 'REVOKED', "
            "revoked_at = ?, updated_at = ? WHERE authorization_ref = ? "
            "AND status = 'ACTIVE'"),
            (_now(), _now(), _ref("authorization", authorization_id)))
        changed = max(cur.rowcount, 0)
        conn.commit()
    finally:
        conn.close()
    return {"revoked": bool(changed)}


def get_payout(payout_id) -> dict | None:
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        row = _payout(conn.cursor(), _ref("payout", payout_id))
        return _public_payout(row) if row else None
    finally:
        conn.close()


def create_payout(payout_id, authorization_id, *, amount_cents,
                  confirm=False, currency="USD", rail=None, direction=None,
                  expires_at=None) -> dict:
    """A local CREATED payout only: no hold, ledger or provider call.

    Idempotent by payout ID (a different request under the same ID
    conflicts). Rail/direction, if named, must match the authorization
    exactly -- direction is never caller- or env-selectable.
    """
    _production()
    if confirm is not True:
        raise PayerInjectorError("Explicit confirm=true is required.")
    if not payout_id or not isinstance(payout_id, str):
        raise PayerInjectorError("payout_id is required.")
    amount = _positive_int(amount_cents, "amount_cents")
    if currency != "USD":
        raise PayerInjectorError("Only USD payouts exist here.")
    mercury.init_mercury_db()
    auth_ref = _ref("authorization", authorization_id)
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        auth = _auth(cur, auth_ref)
        if auth is None:
            raise PayerInjectorError("No such payer authorization.")
        if rail is not None and rail != auth["rail"]:
            raise PayerInjectorError("rail does not match the authorization.")
        if direction is not None and direction != _DIRECTION[auth["rail"]]:
            raise PayerInjectorError(
                "direction is hard-coded by the rail and does not match.")
        expiry = _parse_time(expires_at) if expires_at else _parse_time(
            auth["expires_at"])
        request = {"authorization": auth_ref, "amount_cents": amount,
                   "currency": currency, "rail": auth["rail"],
                   "direction": _DIRECTION[auth["rail"]],
                   "expires_at": expiry.isoformat()}
        request_hash = hashlib.sha256(json.dumps(
            request, sort_keys=True).encode()).hexdigest()
        ref = _ref("payout", payout_id)
        db._begin(conn)
        existing = _payout(cur, ref)
        if existing is not None:
            conn.commit()
            if existing["request_hash"] != request_hash:
                raise PayerInjectorError(
                    "That payout ID already names a different payout.")
            return _public_payout(existing)
        if auth["status"] != "ACTIVE":
            raise PayerInjectorError("The authorization is not active.")
        if _parse_time(auth["expires_at"]) <= _now_dt() \
                or expiry <= _now_dt() \
                or expiry > _parse_time(auth["expires_at"]):
            raise PayerInjectorError(
                "Payout expiry must be future and within the authorization.")
        if amount > int(auth["max_cents"]):
            raise PayerInjectorError("Amount exceeds the authorized maximum.")
        if amount > max_cents() or amount > mercury.max_transfer_cents():
            raise PayerInjectorError("Amount exceeds a payer/Mercury cap.")
        now = _now()
        cur.execute(db.q(
            "INSERT INTO payer_payouts (payout_ref, request_hash, "
            "authorization_ref, environment, rail, direction, amount_cents, "
            "currency, status, action_key, source_account_id, "
            "destination_account_id, expires_at, created_at, updated_at) "
            "VALUES (?, ?, ?, 'production', ?, ?, ?, 'USD', ?, ?, ?, ?, ?, "
            "?, ?)"),
            (ref, request_hash, auth_ref, auth["rail"],
             _DIRECTION[auth["rail"]], amount, CREATED, f"payer-{ref}",
             auth["source_account_id"], auth["destination_account_id"],
             expiry.isoformat(), now, now))
        row = _payout(cur, ref)
        conn.commit()
        return _public_payout(row)
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    finally:
        conn.close()


def _transition(payout, from_statuses, to, *, hold=None, failure=None,
                transfer_ref=None, provider_authorization_ref=None,
                mercury_txn=None, return_txn=None, return_code=None,
                blocking=None, reserved_at=None) -> bool:
    """Payout (+ its hold, if named) in one transaction, guarded by
    the expected status so a loser changes nothing."""
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        db._begin(conn)
        now = _now()
        marks = ",".join("?" for _ in from_statuses)
        cur.execute(db.q(
            f"UPDATE payer_payouts SET status = ?, updated_at = ?, "
            "failure_reason = COALESCE(?, failure_reason), "
            "transfer_ref = COALESCE(?, transfer_ref), "
            "provider_authorization_ref = COALESCE(?, "
            "provider_authorization_ref), "
            "mercury_transaction_id = COALESCE(?, mercury_transaction_id), "
            "return_transaction_id = COALESCE(?, return_transaction_id), "
            "return_code = COALESCE(?, return_code), "
            "blocking = COALESCE(?, blocking), "
            "reserved_at = COALESCE(?, reserved_at), "
            "settled_at = CASE WHEN ? = 'SETTLED' AND settled_at IS NULL "
            "THEN ? ELSE settled_at END, "
            "returned_at = CASE WHEN ? IN ('RETURNED', 'REVERSED') "
            "AND returned_at IS NULL THEN ? ELSE returned_at END "
            f"WHERE payout_ref = ? AND status IN ({marks})"),
            (to, now, failure, transfer_ref, provider_authorization_ref,
             mercury_txn, return_txn, return_code, blocking, reserved_at,
             to, now, to, now, payout["payout_ref"], *from_statuses))
        won = cur.rowcount == 1
        if won and hold:
            cur.execute(db.q(
                "UPDATE mercury_holds SET status = ?, job_status = ?, "
                "updated_at = ?, released_at = ? WHERE idempotency_key = ?"),
                (hold, to, now,
                 now if hold == mercury.HOLD_RELEASED else None,
                 payout["action_key"]))
        conn.commit()
        return won
    finally:
        conn.close()


def _rows(where="", args=(), limit=None):
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q(
            f"SELECT {', '.join(_PAYOUT_COLS)} FROM payer_payouts {where} "
            "ORDER BY created_at, payout_ref"
            + (f" LIMIT {int(limit)}" if limit else "")), args)
        return [dict(zip(_PAYOUT_COLS, r)) for r in cur.fetchall()]
    finally:
        conn.close()


def _auth_of(payout):
    conn = db.get_conn()
    try:
        return _auth(conn.cursor(), payout["authorization_ref"])
    finally:
        conn.close()


def _auth_usable(auth, payout) -> str | None:
    if payout["rail"] not in _RAILS:
        return "unknown_rail"  # a foreign row is never treated as ACH
    if auth is None or auth["rail"] != payout["rail"] \
            or auth["source_account_id"] != payout["source_account_id"] \
            or auth["destination_account_id"] != payout["destination_account_id"]:
        return "authorization_mismatch"
    if auth["status"] != "ACTIVE":
        return "authorization_revoked"
    if _parse_time(auth["expires_at"]) <= _now_dt() \
            or _parse_time(payout["expires_at"]) <= _now_dt():
        return "expired"
    if int(payout["amount_cents"]) > int(auth["max_cents"]):
        return "authorization_cap"
    return None


def _sync_internal(counts) -> None:
    """Mirror internal jobs, including crash recovery: a job created
    by the deterministic key before the payout update is adopted,
    never queued a second time. Mismatched evidence is an anomaly."""
    for p in _rows("WHERE rail = ? AND status <> ?", (INTERNAL, FAILED)):
        job = mercury.get_job(p["action_key"])
        if job is None:
            if p["status"] != CREATED:
                counts["anomalies"] += 1
            continue
        src, dst = mercury.job_accounts(p["action_key"])
        if int(job["amount_cents"]) != int(p["amount_cents"]) \
                or src != p["source_account_id"] \
                or dst != p["destination_account_id"]:
            counts["anomalies"] += 1
            continue
        if job["status"] != p["status"] or not p["reserved_at"]:
            _transition(p, (p["status"],), job["status"],
                        reserved_at=job["created_at"],
                        blocking=1 if job["status"] == REVERSED else None)
            counts["mirrored"] += 1


def _poll_external(rail, client, counts) -> None:
    """Bounded reads of existing ACH/Wise payouts. Never backwards,
    exact amount and transfer identity required, UNKNOWN/SUBMITTING
    are manual-only and are not even polled. Wise evidence of
    "pending" (including outgoing_payment_sent) is not settlement;
    only an injectable client saying settled -- beneficiary-side
    proof the Wise API alone does not give -- settles here."""
    if client is None:
        return
    for p in _rows("WHERE rail = ? AND status IN (?, ?)",
                   (rail, SUBMITTED, SETTLED), limit=_POLL_LIMIT):
        extra = {}
        if rail == WISE:
            auth = _auth_of(p)
            if auth is None:
                counts["anomalies"] += 1
                continue
            extra = {"wise_profile_ref": auth["enrollment_ref"],
                     "wise_recipient_ref": auth["account_ref"],
                     "token_secret_ref": auth["token_secret_ref"]}
        try:
            evidence = client.get_transfer(
                idempotency_key=f"{p['action_key']}:create",
                transfer_ref=p["transfer_ref"], **extra)
        except Exception:
            counts["anomalies"] += 1
            continue
        counts["polled"] += 1
        if not isinstance(evidence, dict):
            counts["anomalies"] += 1
            continue
        target = _PROVIDER_STATUS.get(
            str(evidence.get("status") or "").strip().lower())
        transfer_ref = _ref("transfer", evidence.get("transfer_id"))
        if target is None or evidence.get("amount_cents") != int(
                p["amount_cents"]) or not p["transfer_ref"] or (
                transfer_ref and transfer_ref != p["transfer_ref"]):
            counts["anomalies"] += 1
            continue
        if target == p["status"] or (p["status"] == SETTLED
                                     and target not in (RETURNED, REVERSED)):
            continue  # unchanged, or never backwards
        code = str(evidence.get("return_code") or "").strip().upper()
        txn = evidence.get("mercury_transaction_id")
        return_txn = evidence.get("return_transaction_id")
        _transition(
            p, (p["status"],), target,
            hold=(mercury.HOLD_RELEASED if target == FAILED
                  else mercury.HOLD_SPENT),
            mercury_txn=txn if isinstance(txn, str) and txn else None,
            return_txn=(return_txn if isinstance(return_txn, str)
                        and return_txn else None),
            return_code=code if _RETURN_CODE.fullmatch(code) else None,
            blocking=1 if target in (RETURNED, REVERSED) else None,
            failure="provider_failed" if target == FAILED else None)
        counts["settled" if target == SETTLED else
               "returned" if target in (RETURNED, REVERSED)
               else "mirrored"] += 1


def _cleanup_dead(counts) -> None:
    """Execution-allowed cycles only: revoked/expired work that was
    never submitted fails terminally (an external hold releases; an
    internal QUEUED job fails through mercury.transition, which
    releases its hold and mirrors the payout)."""
    for p in _rows("WHERE status IN (?, ?)", (CREATED, QUEUED)):
        reason = _auth_usable(_auth_of(p), p)
        if reason not in ("authorization_revoked", "expired"):
            continue
        if p["rail"] == INTERNAL and p["status"] == QUEUED:
            mercury.transition(p["action_key"], (QUEUED,), FAILED,
                               failure_reason=reason)
        elif p["rail"] == RTP and p["status"] == QUEUED:
            order = mercury_rtp.current_order(p["action_key"])
            if order and order["status"] in (movements.CREATED,
                                             movements.APPROVED):
                movements.cancel_order(order["idempotency_key"])
            _transition(p, (QUEUED,), FAILED, failure=reason)
        else:
            _transition(p, (p["status"],), FAILED, failure=reason,
                        hold=mercury.HOLD_RELEASED
                        if p["status"] == QUEUED else None)
        counts["expired_or_revoked"] += 1


def _daily_used(payout) -> tuple[int, int]:
    """(payer cents reserved today, Mercury-cap cents today), self
    excluded. Internal payer jobs sit in mercury_transfer_jobs, so
    the Mercury total adds only external (ACH + Wise) payer
    reservations to jobs -- the $1 aggregate caps are shared."""
    today = _now_dt().date().isoformat()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q(
            "SELECT COALESCE(SUM(amount_cents), 0) FROM payer_payouts "
            "WHERE substr(reserved_at, 1, 10) = ? AND status <> 'FAILED' "
            "AND payout_ref <> ?"), (today, payout["payout_ref"]))
        payer = int(cur.fetchone()[0])
        cur.execute(db.q(
            "SELECT COALESCE(SUM(amount_cents), 0) FROM "
            "mercury_transfer_jobs WHERE substr(created_at, 1, 10) = ? "
            "AND status NOT IN ('FAILED', 'REVERSED')"), (today,))
        jobs = int(cur.fetchone()[0])
        cur.execute(db.q(
            "SELECT COALESCE(SUM(amount_cents), 0) FROM payer_payouts "
            "WHERE rail IN (?, ?, ?) AND substr(reserved_at, 1, 10) = ? "
            "AND status <> 'FAILED' AND payout_ref <> ?"),
            (*_EXTERNAL, today, payout["payout_ref"]))
        return payer, jobs + int(cur.fetchone()[0])
    finally:
        conn.close()


def _caps_reason(p, *, daily=True) -> str | None:
    amount = int(p["amount_cents"])
    if amount > max_cents() or amount > mercury.max_transfer_cents():
        return "cap_exceeded"
    if daily:
        payer, mercury_total = _daily_used(p)
        if payer + amount > daily_max_cents() \
                or mercury_total + amount > mercury.daily_max_cents():
            return "daily_cap_exceeded"
    return None


def _enrolled_ids() -> set:
    return {r["account_id"] for r in mercury.enrolled_accounts()}


def _execute_internal(p, counts):
    if not mercury.transfers_enabled():
        return "mercury_transfers_disabled", False, False
    if not {p["source_account_id"], p["destination_account_id"]} \
            <= _enrolled_ids():
        return "account_unenrolled", True, False
    if reason := _caps_reason(p):
        return reason, False, False
    available = injector.available_cents(p["source_account_id"])
    if available is None:
        return "account_unenrolled", True, False
    if available < int(p["amount_cents"]):
        return "insufficient_settled_held", False, False
    try:
        job, _created = mercury.create_job(
            p["action_key"], int(p["amount_cents"]),
            source_account_ref=mercury.account_ref(p["source_account_id"]),
            destination_account_ref=mercury.account_ref(
                p["destination_account_id"]))
    except mercury.DailyCapExceeded:
        return "daily_cap_exceeded", False, False
    except (db.IdempotencyConflict, mercury.MercuryConfigError):
        return "internal_job_conflict", True, False
    _transition(p, (CREATED,), job["status"], reserved_at=job["created_at"])
    counts["queued"] += 1
    return "queued", False, True


def _available_sql(cur, account_id) -> int:
    """injector.available_cents arithmetic inside the caller's
    transaction, so the external reserve rechecks under its lock. The
    confirmed primary (owner of NULL-source pre-registry holds) is
    read on this same cursor -- never a second connection under lock."""
    cur.execute("SELECT source_account_id FROM mercury_account_config "
                "WHERE environment = 'production'")
    row = cur.fetchone()
    primary = row[0] if row else None
    cur.execute(db.q(
        "SELECT (SELECT COALESCE(SUM(amount_cents),0) FROM "
        " mercury_injections WHERE source_account_id = ? AND "
        " status = 'CREDITED') + (SELECT COALESCE(SUM(amount_cents),0) "
        " FROM mercury_external_outflows WHERE source_account_id = ? "
        " AND status = 'RECORDED') + (SELECT "
        " COALESCE(SUM(amount_cents),0) FROM injector_internal_credits "
        " WHERE destination_account_id = ? AND status = 'CREDITED') "
        "- (SELECT COALESCE(SUM(amount_cents),0) FROM mercury_holds "
        " WHERE COALESCE(source_account_id, ?) = ? "
        " AND status IN ('ACTIVE','SPENT'))"),
        (account_id,) * 3 + (primary, account_id))
    return int(cur.fetchone()[0])


def _reserve_external(p, ledger_kind) -> bool:
    """QUEUED + ACTIVE hold + negative ledger entry, atomically."""
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        db._begin(conn)
        if db.database_url():
            cur.execute("SELECT pg_advisory_xact_lock(727271)")
        row = _payout(cur, p["payout_ref"])
        if row is None or row["status"] != CREATED:
            conn.rollback()
            return False
        cur.execute(db.q("SELECT 1 FROM mercury_holds WHERE "
                         "idempotency_key = ? UNION SELECT 1 FROM "
                         "mercury_transfer_jobs WHERE idempotency_key = ? "
                         "UNION SELECT 1 FROM movement_orders WHERE "
                         "idempotency_key = ?"), (p["action_key"],) * 3)
        if cur.fetchone() is not None \
                or _available_sql(cur, p["source_account_id"]) \
                < int(p["amount_cents"]):
            conn.rollback()
            return False
        now = _now()
        cur.execute(db.q(
            "UPDATE payer_payouts SET status = ?, reserved_at = ?, "
            "updated_at = ? WHERE payout_ref = ? AND status = ?"),
            (QUEUED, now, now, p["payout_ref"], CREATED))
        if cur.rowcount != 1:
            conn.rollback()
            return False
        db.insert_ledger_entry(
            cur, "mercury_production", -int(p["amount_cents"]),
            ledger_kind, f"payer:{p['action_key']}", now,
            mercury_account_id=p["source_account_id"])
        cur.execute(db.q(
            "INSERT INTO mercury_holds (idempotency_key, environment, "
            "amount_cents, status, job_status, created_at, updated_at, "
            "source_account_id) VALUES (?, 'production', ?, ?, ?, ?, ?, ?)"),
            (p["action_key"], int(p["amount_cents"]), mercury.HOLD_ACTIVE,
             QUEUED, now, now, p["source_account_id"]))
        conn.commit()
        return True
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    finally:
        conn.close()


def _external_funding_reason(p):
    """Shared ACH/Wise pre-write checks, or None: enrolled source,
    shared caps, settled Injector-held funds (or an intact ACTIVE
    hold on QUEUED resume) and the real Mercury balance. For Wise
    the Mercury checks are an accounting constraint only -- Wise
    funds from a Wise balance (see WISE_PAYOUT.md)."""
    if p["source_account_id"] not in _enrolled_ids():
        return "account_unenrolled", True, False
    if reason := _caps_reason(p, daily=p["status"] == CREATED):
        return reason, False, False
    amount = int(p["amount_cents"])
    if p["status"] == CREATED:
        available = injector.available_cents(p["source_account_id"])
        if available is None:
            return "account_unenrolled", True, False
        if available < amount:
            return "insufficient_settled_held", False, False
    else:  # QUEUED resume: its own ACTIVE hold must be intact
        conn = db.get_conn()
        try:
            cur = conn.cursor()
            cur.execute(db.q(
                "SELECT status, amount_cents, source_account_id FROM "
                "mercury_holds WHERE idempotency_key = ?"),
                (p["action_key"],))
            hold = cur.fetchone()
        finally:
            conn.close()
        if not hold or hold[0] != mercury.HOLD_ACTIVE \
                or int(hold[1]) != amount \
                or hold[2] != p["source_account_id"]:
            return "hold_mismatch", True, False
    # Real Mercury balance too, before any write; unknown fails closed.
    try:
        accounts = {a.get("id"): a for a in mercury.get_accounts()
                    if isinstance(a, dict)}
    except Exception:
        return "unknown_mercury_balance", True, False
    balance = mercury._cents_or_none(
        (accounts.get(p["source_account_id"]) or {}).get("availableBalance"))
    if balance is None:
        return "unknown_mercury_balance", True, False
    if balance < amount:
        return "insufficient_mercury_balance", False, False
    return None


def _record_create_result(p, transfer, amount, provider_auth, counts):
    """One collapsed provider write, recorded: malformed is UNKNOWN
    spent, a create response never settles, definite failure
    releases, returns block."""
    target = _PROVIDER_STATUS.get(
        str((transfer or {}).get("status") or "").strip().lower()) \
        if isinstance(transfer, dict) else None
    if target is None or transfer.get("amount_cents") != amount \
            or not isinstance(transfer.get("transfer_id"), str) \
            or not transfer["transfer_id"]:
        _transition(p, (SUBMITTING,), UNKNOWN, hold=mercury.HOLD_SPENT,
                    failure="provider_response_malformed",
                    provider_authorization_ref=provider_auth)
        return "provider_unknown", True, True
    if target == SETTLED:
        target = SUBMITTED  # never immediate settlement; a poll proves it
    txn = transfer.get("mercury_transaction_id")
    _transition(p, (SUBMITTING,), target,
                hold=(mercury.HOLD_RELEASED if target == FAILED
                      else mercury.HOLD_SPENT),
                transfer_ref=_ref("transfer", transfer["transfer_id"]),
                provider_authorization_ref=provider_auth,
                mercury_txn=txn if isinstance(txn, str) and txn else None,
                blocking=1 if target in (RETURNED, REVERSED) else None,
                failure="provider_failed" if target == FAILED else None)
    counts["submitted" if target == SUBMITTED else
           "returned" if target in (RETURNED, REVERSED) else "mirrored"] += 1
    return target.lower(), target in (RETURNED, REVERSED), True



def _execute_ach(p, auth, client, originator, counts):
    if not ach_credit_enabled() or not mercury.transfers_enabled():
        return "ach_credit_disabled", False, False
    if not originator_configured() or client is None or originator is None:
        return "originator_missing", True, False
    if problem := _external_funding_reason(p):
        return problem
    amount = int(p["amount_cents"])
    refs = {"enrollment_ref": auth["enrollment_ref"],
            "item_ref": auth["item_ref"], "account_ref": auth["account_ref"],
            "token_secret_ref": auth["token_secret_ref"]}
    try:
        verification = plaid_auth_funding._verification(client.auth_get(**refs))
    except Exception:
        return "auth_unknown", True, False
    if verification != plaid_auth_funding.AUTH_VERIFIED:
        return "auth_unverified", True, False
    if p["status"] == CREATED and not _reserve_external(
            p, "MERCURY_PAYER_ACH_QUEUED"):
        return "insufficient_settled_held", False, False
    p = {**p, "status": QUEUED}
    if not _transition(p, (QUEUED,), SUBMITTING, hold=mercury.HOLD_ACTIVE):
        return "hold_mismatch", True, False
    counts["provider_writes"] += 1
    args = {"amount_cents": amount, "currency": "USD", "type": "credit",
            "network": "ach", "direction": ACH_CREDIT, **refs,
            "authorization_ref": auth["authorization_ref"],
            "payout_ref": p["payout_ref"],
            "source_account_ref": mercury.account_ref(p["source_account_id"])}
    try:
        authorization = originator.authorize(
            idempotency_key=f"{p['action_key']}:authorize", **args)
        if isinstance(authorization, dict) and authorization.get(
                "decision") in ("declined", "denied", "rejected"):
            _transition(p, (SUBMITTING,), FAILED,
                        hold=mercury.HOLD_RELEASED,
                        failure="originator_declined")
            return "originator_declined", False, True
        if not isinstance(authorization, dict) \
                or authorization.get("decision") != "approved" \
                or not isinstance(authorization.get("authorization_id"), str) \
                or not authorization["authorization_id"]:
            raise ValueError("malformed authorization")
        provider_auth = _ref("provider-authorization",
                             authorization["authorization_id"])
        transfer = originator.create_transfer(
            idempotency_key=f"{p['action_key']}:create",
            provider_authorization_ref=provider_auth, **args)
    except PayerProviderRejected:
        _transition(p, (SUBMITTING,), FAILED, hold=mercury.HOLD_RELEASED,
                    failure="provider_rejected")
        return "provider_rejected", False, True
    except Exception:
        _transition(p, (SUBMITTING,), UNKNOWN, hold=mercury.HOLD_SPENT,
                    failure="provider_outcome_unknown")
        return "provider_unknown", True, True
    return _record_create_result(p, transfer, amount, provider_auth,
                                 counts)

def _execute_wise(p, auth, wise_client, counts):
    """Quote exactly, then one collapsed create+fund write.

    The quote moves no money, so it comes BEFORE the reserve: a
    declined, unknown or inexact quote (total != amount_cents, or
    fee + target != total -- e.g. a same-currency fee that eats the
    $1 cap) blocks with the payout untouched. After SUBMITTING,
    definite rejection fails and releases; SCA/approval-required and
    every ambiguous outcome are UNKNOWN with the hold spent, never
    success and never a blind retry or fresh-quote resend.
    """
    if not wise_enabled() or not mercury.transfers_enabled():
        return "wise_payout_disabled", False, False
    if not wise_approved():
        return "wise_not_approved", True, False
    if wise_client is None:
        # Aggregator wires live client only if every live gate is true.
        return "wise_client_missing", True, False
    if problem := _external_funding_reason(p):
        return problem
    amount = int(p["amount_cents"])
    refs = {"wise_profile_ref": auth["enrollment_ref"],
            "wise_recipient_ref": auth["account_ref"],
            "token_secret_ref": auth["token_secret_ref"]}
    args = {"amount_cents": amount, "currency": "USD",
            "direction": WISE, **refs,
            "authorization_ref": auth["authorization_ref"],
            "payout_ref": p["payout_ref"],
            "source_account_ref": mercury.account_ref(
                p["source_account_id"])}
    try:
        quote = wise_client.authorize(
            idempotency_key=f"{p['action_key']}:authorize", **args)
    except PayerApprovalRequired:
        return "wise_approval_required", True, False
    except PayerProviderRejected:
        return "wise_quote_rejected", True, False
    except Exception:
        return "wise_quote_unknown", True, False
    if isinstance(quote, dict) and quote.get("decision") in (
            "declined", "denied", "rejected"):
        return "wise_quote_declined", True, False
    fee = quote.get("fee_cents") if isinstance(quote, dict) else None
    target = quote.get("target_cents") if isinstance(quote, dict) else None
    if not isinstance(quote, dict) \
            or quote.get("decision") != "approved" \
            or not isinstance(quote.get("authorization_id"), str) \
            or not quote["authorization_id"] \
            or quote.get("currency", "USD") != "USD" \
            or quote.get("total_cents") != amount \
            or isinstance(fee, bool) or not isinstance(fee, int) \
            or isinstance(target, bool) or not isinstance(target, int) \
            or fee < 0 or target <= 0 or fee + target != amount:
        return "wise_quote_mismatch", True, False
    provider_auth = _ref("provider-authorization",
                         quote["authorization_id"])
    if p["status"] == CREATED and not _reserve_external(
            p, "MERCURY_PAYER_WISE_QUEUED"):
        return "insufficient_settled_held", False, False
    p = {**p, "status": QUEUED}
    if not _transition(p, (QUEUED,), SUBMITTING, hold=mercury.HOLD_ACTIVE):
        return "hold_mismatch", True, False
    counts["provider_writes"] += 1
    try:
        transfer = wise_client.create_transfer(
            idempotency_key=f"{p['action_key']}:create",
            provider_authorization_ref=provider_auth,
            fee_cents=fee, target_cents=target, **args)
    except PayerApprovalRequired as exc:
        _transition(p, (SUBMITTING,), UNKNOWN, hold=mercury.HOLD_SPENT,
                    failure="approval_required",
                    provider_authorization_ref=provider_auth,
                    transfer_ref=_ref("transfer", exc.transfer_id)
                    if isinstance(exc.transfer_id, str)
                    and exc.transfer_id else None)
        return "wise_approval_required", True, True
    except PayerProviderRejected:
        _transition(p, (SUBMITTING,), FAILED, hold=mercury.HOLD_RELEASED,
                    failure="provider_rejected",
                    provider_authorization_ref=provider_auth)
        return "provider_rejected", False, True
    except Exception as exc:
        known = getattr(exc, "transfer_id", None)
        _transition(p, (SUBMITTING,), UNKNOWN, hold=mercury.HOLD_SPENT,
                    failure="provider_outcome_unknown",
                    provider_authorization_ref=provider_auth,
                    transfer_ref=_ref("transfer", known)
                    if isinstance(known, str) and known else None)
        return "provider_unknown", True, True
    return _record_create_result(p, transfer, amount, provider_auth,
                                 counts)


def _mirror_rtp(p, order, counts):
    if order is None:
        if p["status"] != CREATED:
            counts["anomalies"] += 1
        return None
    if int(order["amount_cents"]) != int(p["amount_cents"]) \
            or order.get("source_account_id") != p["source_account_id"]:
        counts["anomalies"] += 1
        return None
    target = mercury_rtp.payout_status(order)
    if target is None:
        counts["anomalies"] += 1
        return None
    txn = order.get("provider_transaction_id")
    if target != p["status"] or not p["reserved_at"] or txn:
        _transition(
            p, (p["status"],), target,
            reserved_at=order.get("approved_at") or order.get("created_at"),
            transfer_ref=_ref("transfer", txn) if txn else None,
            mercury_txn=txn if isinstance(txn, str) and txn else None,
            blocking=1 if target == REVERSED else None,
            failure="mercury_rtp_failed" if target == FAILED else
            "provider_outcome_unknown" if target == UNKNOWN else None)
        counts["mirrored"] += int(target != p["status"])
    return target


def _sync_rtp(client, counts) -> None:
    """Mirror movement evidence; bounded poll only with a gated client."""
    for p in _rows("WHERE rail = ? AND status <> ?", (RTP, FAILED)):
        order = mercury_rtp.current_order(p["action_key"])
        if client is not None and p["status"] == SUBMITTED and order:
            try:
                order = client.poll(p, _auth_of(p))
                counts["polled"] += 1
            except Exception:
                counts["anomalies"] += 1
                continue
        _mirror_rtp(p, order, counts)


def _execute_rtp(p, auth, client, counts):
    if not rtp_enabled() or not mercury.transfers_enabled():
        return "rtp_disabled", False, False
    if not rtp_approved():
        return "rtp_not_approved", True, False
    if client is None:
        return "rtp_client_missing", True, False
    if problem := _external_funding_reason(p):
        return problem
    try:
        prepared = client.prepare(p, auth)
        result = client.submit_once(p, auth, prepared)
    except mercury_rtp.RtpRefused as exc:
        return exc.reason, exc.reason not in (
            "cap_exceeded", "insufficient_mercury_balance"), False
    except Exception:
        # Movements records ambiguous provider writes as UNKNOWN itself;
        # an unexpected local error is surfaced by mirroring that state.
        order = mercury_rtp.current_order(p["action_key"])
        if order is None:
            return "rtp_order_unknown", True, False
        result = {"order": order, "provider_writes": 0}
    counts["provider_writes"] += int(result.get("provider_writes") or 0)
    target = _mirror_rtp(p, result.get("order"), counts)
    if target is None:
        return "rtp_order_mismatch", True, True
    if target == SUBMITTED:
        counts["submitted"] += 1
    elif target == SETTLED:
        counts["settled"] += 1
    elif target == QUEUED:
        counts["queued"] += 1
    return target.lower(), target in (UNKNOWN, SUBMITTING, REVERSED), True


def _eligible_keys() -> tuple:
    """Exact internal keys the aggregator may claim this cycle: gates
    on, authorization usable, enrolled, capped, job QUEUED and exact.
    Raw keys travel only in the aggregator's internal hand-off."""
    if not enabled() or not mercury.transfers_enabled():
        return ()
    enrolled, keys = _enrolled_ids(), []
    for p in _rows("WHERE rail = ? AND status = ?", (INTERNAL, QUEUED)):
        job = mercury.get_job(p["action_key"])
        if _auth_usable(_auth_of(p), p) is None \
                and {p["source_account_id"], p["destination_account_id"]} \
                <= enrolled and _caps_reason(p, daily=False) is None \
                and job and job["status"] == QUEUED \
                and int(job["amount_cents"]) == int(p["amount_cents"]):
            keys.append(p["action_key"])
    return tuple(keys)


def _execution_blockers(reconciliation_report, injector_summary) -> list:
    reasons = []
    if money_safety.blocking_findings(reconciliation_report):
        reasons.append("reconciliation_blocking_findings")
    outcomes = injector_summary.get("outcomes")
    if injector_summary.get("skipped"):
        reasons.append("injector_skipped")
    if injector_summary.get("injector_enabled") is not True:
        reasons.append("injector_disabled")
    if injector_summary.get("configured") is not True:
        reasons.append("injector_unconfigured")
    if injector_summary.get("truncated"):
        reasons.append("injector_truncated")
    if not isinstance(outcomes, dict) or any(
            outcomes.get(k) for k in _BLOCKING_INJECTOR_OUTCOMES):
        reasons.append("injector_blocking_outcomes")
    return reasons


def run_cycle(reconciliation_report=None, injector_summary=None, *,
              client=None, originator=None, wise_client=None,
              rtp_client=None) -> dict:
    """The aggregator stage. Disabled touches no database or provider.
    Enabled needs same-cycle evidence; blocked execution syncs only."""
    counts = {"queued": 0, "submitted": 0, "polled": 0, "settled": 0,
              "returned": 0, "mirrored": 0, "anomalies": 0,
              "expired_or_revoked": 0, "provider_writes": 0,
              "new_actions": 0}
    if not enabled():
        return {"status": "skipped", "reason": "disabled", "enabled": False,
                "sync_only": False, "block_reasons": [], **counts,
                "blocking_returns": 0, "submitting": 0, "unknown": 0,
                "eligible_count": 0, "_eligible_action_keys": (),
                "detail": "PAYER_INJECTOR_ENABLED is not true; no database "
                          "or provider touch, nothing pushed."}
    if mercury.validate_environment() != "production":
        return {"status": "blocked", "reason": "production_only",
                "enabled": True, "sync_only": True,
                "block_reasons": ["production_only"], **counts,
                "blocking_returns": 0, "submitting": 0, "unknown": 0,
                "eligible_count": 0, "_eligible_action_keys": ()}
    if not isinstance(reconciliation_report, dict) \
            or not isinstance(injector_summary, dict):
        return {"status": "blocked", "reason": "missing_same_cycle_evidence",
                "enabled": True, "sync_only": True,
                "block_reasons": ["missing_same_cycle_evidence"], **counts,
                "blocking_returns": 0, "submitting": 0, "unknown": 0,
                "eligible_count": 0, "_eligible_action_keys": (),
                "detail": "Same-cycle reconciliation and Injector evidence "
                          "are required; nothing was touched."}
    mercury.init_mercury_db()
    reasons = _execution_blockers(reconciliation_report, injector_summary)
    _sync_internal(counts)
    _poll_external(ACH_CREDIT, originator, counts)
    _poll_external(WISE, wise_client, counts)
    _sync_rtp(rtp_client, counts)
    outcome, action_blocked = None, False
    if not reasons and not counts["anomalies"]:
        _cleanup_dead(counts)
        state = _state()
        if not (state["submitting"] or state["unknown"]
                or state["blocking_returns"]):
            candidate = next(iter(_rows(
                "WHERE status = ? OR (rail IN (?, ?, ?) AND status = ?)",
                (CREATED, *_EXTERNAL, QUEUED), limit=1)), None)
            if candidate is not None:
                auth = _auth_of(candidate)
                problem = _auth_usable(auth, candidate)
                if problem:
                    outcome, action_blocked = problem, True
                elif candidate["rail"] == INTERNAL:
                    outcome, action_blocked, acted = _execute_internal(
                        candidate, counts)
                    counts["new_actions"] += int(acted)
                elif candidate["rail"] == ACH_CREDIT:
                    outcome, action_blocked, acted = _execute_ach(
                        candidate, auth, client, originator, counts)
                    counts["new_actions"] += int(acted)
                elif candidate["rail"] == WISE:
                    outcome, action_blocked, acted = _execute_wise(
                        candidate, auth, wise_client, counts)
                    counts["new_actions"] += int(acted)
                elif candidate["rail"] == RTP:
                    outcome, action_blocked, acted = _execute_rtp(
                        candidate, auth, rtp_client, counts)
                    counts["new_actions"] += int(acted)
                else:  # unreachable via _auth_usable; never guess ACH
                    outcome, action_blocked = "unknown_rail", True
    state = _state()
    if counts["anomalies"]:
        reasons.append("payer_anomaly")
    if state["submitting"]:
        reasons.append("payer_submitting")
    if state["unknown"]:
        reasons.append("payer_unknown")
    if state["blocking_returns"]:
        reasons.append("payer_returned_unacknowledged")
    if action_blocked and outcome and outcome not in reasons:
        reasons.append(outcome)
    blocked = bool(reasons)
    keys = () if blocked else _eligible_keys()
    return {"status": "blocked" if blocked else "ok",
            "reason": reasons[0] if reasons else outcome,
            "outcome": outcome, "enabled": True,
            "sync_only": bool(_execution_blockers(
                reconciliation_report, injector_summary)),
            "block_reasons": reasons, **counts, **state,
            "eligible_count": len(keys), "_eligible_action_keys": keys,
            "detail": "Settled Injector-held money only, one new action "
                      "at most; SUBMITTING/UNKNOWN/returns block and are "
                      "never blindly resent."}


def _state() -> dict:
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute("SELECT status, COUNT(*) FROM payer_payouts "
                    "WHERE status IN ('SUBMITTING', 'UNKNOWN') "
                    "GROUP BY status")
        found = {r[0]: int(r[1]) for r in cur.fetchall()}
        cur.execute("SELECT COUNT(*) FROM payer_payouts WHERE blocking = 1")
        return {"submitting": found.get(SUBMITTING, 0),
                "unknown": found.get(UNKNOWN, 0),
                "blocking_returns": int(cur.fetchone()[0])}
    finally:
        conn.close()


def acknowledge_return(payout_id, *, confirm=False,
                       return_transaction_id=None) -> dict:
    """A human clears a return's block after review.

    An external (ACH/Wise) hold releases only when the Mercury
    return-leg ID is
    supplied (recorded internally, so the Injector excludes that leg
    and the release is the one restoration). Without it the hold stays
    SPENT -- any return deposit the Injector credits is then the
    restoration, never both. Internal reversals already released
    through mercury.transition. Credits nothing itself.
    """
    if confirm is not True:
        raise PayerInjectorError("Explicit confirm=true is required.")
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        p = _payout(conn.cursor(), _ref("payout", payout_id))
    finally:
        conn.close()
    if p is None or p["status"] not in (RETURNED, REVERSED) \
            or not p["blocking"]:
        return {"acknowledged": False}
    return_txn = return_transaction_id or p["return_transaction_id"]
    if return_txn is not None and (not isinstance(return_txn, str)
                                   or not return_txn):
        raise PayerInjectorError("return_transaction_id must be a string.")
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        db._begin(conn)
        now = _now()
        cur.execute(db.q(
            "UPDATE payer_payouts SET blocking = 0, acknowledged_at = ?, "
            "return_transaction_id = COALESCE(?, return_transaction_id), "
            "updated_at = ? WHERE payout_ref = ? AND blocking = 1"),
            (now, return_txn, now, p["payout_ref"]))
        won = cur.rowcount == 1
        released = bool(won and p["rail"] in _EXTERNAL and return_txn)
        if released:
            cur.execute(db.q(
                "UPDATE mercury_holds SET status = ?, updated_at = ?, "
                "released_at = ? WHERE idempotency_key = ? "
                "AND status = ?"),
                (mercury.HOLD_RELEASED, now, now, p["action_key"],
                 mercury.HOLD_SPENT))
        conn.commit()
    finally:
        conn.close()
    return {"acknowledged": bool(won), "hold_released": released,
            "ledger_credit": "none"}


def resolve_ambiguous(payout_id, resolution, *, confirm=False,
                      provider_transfer_id=None,
                      mercury_transaction_id=None) -> dict:
    """The human drill for ACH/Wise SUBMITTING/UNKNOWN (including a
    Wise SCA approval-required UNKNOWN), gates off. There is
    deliberately no requeue/resend resolution: not_executed/failed
    fails and releases, executed needs provider transfer evidence and
    lands in SUBMITTED for polling. Internal jobs use Mercury's own
    resolve_unknown/resolve_submitting, which mirrors the payout."""
    _production()
    if confirm is not True:
        raise PayerInjectorError("Explicit confirm=true is required.")
    if enabled() or ach_credit_enabled() or wise_enabled() \
            or rtp_enabled() or mercury.transfers_enabled():
        raise PayerInjectorError(
            "Disable the payer, ACH credit, Wise and Mercury transfer "
            "gates before resolving an ambiguous payout.")
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        p = _payout(conn.cursor(), _ref("payout", payout_id))
    finally:
        conn.close()
    if p is None:
        return {"resolved": False}
    if p["rail"] not in (ACH_CREDIT, WISE) \
            or p["status"] not in (SUBMITTING, UNKNOWN):
        raise PayerInjectorError(
            "Only ambiguous ACH/Wise payouts resolve here; internal "
            "jobs use Mercury's manual drill.")
    if resolution in ("not_executed", "failed"):
        won = _transition(p, (p["status"],), FAILED,
                          hold=mercury.HOLD_RELEASED,
                          failure="manually_verified_not_executed")
    elif resolution == "executed" and isinstance(provider_transfer_id, str) \
            and provider_transfer_id:
        txn = mercury_transaction_id
        won = _transition(
            p, (p["status"],), SUBMITTED, hold=mercury.HOLD_SPENT,
            transfer_ref=_ref("transfer", provider_transfer_id),
            mercury_txn=txn if isinstance(txn, str) and txn else None)
    else:
        raise PayerInjectorError(
            "resolution must be not_executed, failed, or executed with "
            "provider transfer evidence.")
    return {"resolved": bool(won), "payout": get_payout(payout_id)}
