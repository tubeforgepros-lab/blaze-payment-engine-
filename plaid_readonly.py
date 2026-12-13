"""Plaid READ-ONLY source verification: the eyes, never the hands.

Ryan's structure, as corrected by Gelgem on 2026-12-12: Blaze does not
need Plaid Transfer approval to look. With the account holder's Plaid
Link consent, this module can verify that a real source account exists
(masked) and read its balance before a Mercury invoice is prepared.

    Plaid read-only eyes -> Mercury invoice / email -> the source bank
    or payer pays Mercury -> Injector credits the settled deposit ->
    journal + ledger -> receipt -> existing worker

Hard limits, by construction:
- Only Plaid ``/accounts/get`` and ``/accounts/balance/get`` are called.
  There is no Transfer, Auth-number, payment, debit or credit code here.
- ``/auth/get`` is deliberately skipped: full account/routing numbers
  are not needed to check existence and balance, so Blaze never asks
  Plaid for them.
- A balance is information, not money. This module writes no ledger
  entry, creates no hold on external money, and never marks anything
  paid or settled. Only the Injector, after Mercury shows a settled
  deposit, credits Blaze.
- OFF by default (``PLAID_READONLY_ENABLED=false``). Credentials and
  the Link access token come only from distinct read-only environment
  variables, are never logged or returned, and are never stored in the
  database. Stored source checks contain masked data only.
- A failed or incomplete Plaid read is ``unknown`` -- never $0 and
  never "enough".

Environment (names only; values belong in the host secret store):
``PLAID_READONLY_ENABLED``, ``PLAID_READONLY_ENV`` (sandbox|production),
``PLAID_READONLY_CLIENT_ID``, ``PLAID_READONLY_SECRET``,
``PLAID_READONLY_ACCESS_TOKEN`` and optional
``PLAID_READONLY_ACCOUNT_ID`` for the single own-source account.
The legacy sandbox Transfer variables remain refused in Mercury
production; this read-only door does not revive them.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation

import db
import mercury

BASES = {"sandbox": "https://sandbox.plaid.com",
         "production": "https://production.plaid.com"}
READ_PATHS = {"/accounts/get", "/accounts/balance/get"}
REQUIRED_ENV = ("PLAID_READONLY_CLIENT_ID", "PLAID_READONLY_SECRET",
                "PLAID_READONLY_ACCESS_TOKEN")
CHECK_MAX_AGE = timedelta(minutes=15)


class PlaidReadOnlyError(Exception):
    """Gate/configuration error, raised before any Plaid call."""


class PlaidReadFailed(Exception):
    """Plaid could not be read. The balance is unknown, not zero."""


def enabled() -> bool:
    return (os.getenv("PLAID_READONLY_ENABLED") or "").strip().lower() == "true"


def plaid_env() -> str:
    return (os.getenv("PLAID_READONLY_ENV") or "sandbox").strip().lower()


def _require_mercury_production() -> None:
    if mercury.validate_environment() != "production":
        raise mercury.MercuryConfigError(
            "Plaid read-only source checks are part of the Mercury "
            "production structure.")


def status() -> dict:
    """Configuration only; zero Plaid calls."""
    _require_mercury_production()
    missing = [n for n in REQUIRED_ENV if not os.getenv(n)]
    return {
        "plaid_readonly": "eyes_only", "enabled": enabled(),
        "plaid_environment": plaid_env(),
        "configured": not missing, "missing_environment": missing,
        "single_source_account_configured": bool(
            os.getenv("PLAID_READONLY_ACCOUNT_ID")),
        "reads": ["accounts (masked)", "balance"],
        "auth_numbers_requested": False,
        "transfer_code": False, "credits_ledger": False,
        "creates_external_hold": False, "marks_paid_or_settled": False,
        "provider_calls": 0, "money_moved": False,
        "detail": "A balance check can inform invoice preparation. "
                  "Dollars move only when the source bank or payer "
                  "pays Mercury; the Injector credits the settled "
                  "Mercury deposit."}


def _ensure_ready() -> str:
    _require_mercury_production()
    if not enabled():
        raise PlaidReadOnlyError(
            "PLAID_READONLY_ENABLED is false; no Plaid call was made.")
    env = plaid_env()
    if env not in BASES:
        raise PlaidReadOnlyError(
            "PLAID_READONLY_ENV must be sandbox or production.")
    missing = [n for n in REQUIRED_ENV if not os.getenv(n)]
    if missing:
        raise PlaidReadOnlyError(
            "Missing Plaid read-only configuration: " + ", ".join(missing))
    return env


def _request(path: str) -> dict:
    """One allowlisted Plaid read. Secrets stay in this request body."""
    env = _ensure_ready()
    if path not in READ_PATHS:  # defensive: no other Plaid door exists
        raise PlaidReadOnlyError("That Plaid endpoint is not read-only here.")
    body = {"client_id": os.environ["PLAID_READONLY_CLIENT_ID"],
            "secret": os.environ["PLAID_READONLY_SECRET"],
            "access_token": os.environ["PLAID_READONLY_ACCESS_TOKEN"]}
    account_id = os.getenv("PLAID_READONLY_ACCOUNT_ID")
    if account_id:
        body["options"] = {"account_ids": [account_id]}
    req = urllib.request.Request(
        BASES[env] + path, method="POST",
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json",
                 "Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            data = json.loads(resp.read().decode() or "{}")
    except urllib.error.HTTPError as exc:
        code = ""
        try:
            parsed = json.loads(exc.read().decode(errors="replace"))
            raw = str(parsed.get("error_code") or "")
            code = raw if re.fullmatch(r"[A-Z0-9_]{1,64}", raw) else ""
        except Exception:
            pass
        raise PlaidReadFailed(
            f"Plaid read failed (HTTP {exc.code}"
            + (f", {code}" if code else "") + "); balance unknown.") from None
    except Exception as exc:
        raise PlaidReadFailed(
            f"Plaid read failed ({type(exc).__name__}); "
            "balance unknown.") from None
    if not isinstance(data, dict) or not isinstance(data.get("accounts"), list):
        raise PlaidReadFailed("Plaid returned no account list; balance unknown.")
    return data


def _cents(value) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        amount = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None
    if not amount.is_finite():
        return None
    return mercury.dollars_to_cents(amount)


def _public_account(row: dict) -> dict | None:
    if not isinstance(row, dict) or not row.get("account_id"):
        return None
    balances = row.get("balances") if isinstance(row.get("balances"), dict) else {}
    digits = re.sub(r"\D", "", str(row.get("mask") or ""))
    return {
        # A one-way reference for choosing the account again; the Plaid
        # account ID itself is neither returned nor stored.
        "account_ref": hashlib.sha256(
            str(row["account_id"]).encode()).hexdigest()[:16],
        "account_mask": f"...{digits[-4:]}" if digits else None,
        "name": str(row.get("name") or "")[:100] or None,
        "type": row.get("type"), "subtype": row.get("subtype"),
        "available_cents": _cents(balances.get("available")),
        "current_cents": _cents(balances.get("current")),
        "currency": balances.get("iso_currency_code"),
        "balance_is_money_in_blaze": False}


def _accounts(path: str) -> list[dict]:
    rows = [_public_account(r) for r in _request(path)["accounts"]]
    return [r for r in rows if r is not None]


def accounts() -> dict:
    return {"plaid_environment": _ensure_ready(), "read_only": True,
            "accounts": _accounts("/accounts/get"),
            "checked_at": db._now(), "ledger_credit": "none",
            "money_moved": False}


def balances() -> dict:
    return {"plaid_environment": _ensure_ready(), "read_only": True,
            "accounts": _accounts("/accounts/balance/get"),
            "checked_at": db._now(), "ledger_credit": "none",
            "money_moved": False}


def _store_check(check: dict) -> None:
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        conn.cursor().execute(db.q(
            "INSERT INTO plaid_readonly_source_checks (check_id, "
            "plaid_environment, account_ref, account_mask, amount_cents, "
            "available_cents, currency, result, detail, checked_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"),
            (check["check_id"], check["plaid_environment"],
             check["account_ref"], check["account_mask"],
             check["amount_cents"], check["available_cents"],
             check["currency"], check["result"], check["detail"],
             check["checked_at"]))
        conn.commit()
    finally:
        conn.close()


def source_check(amount_cents: int, account_ref: str | None = None) -> dict:
    """Enough / not enough / unknown for one masked source account.

    The stored check is evidence for invoice preparation only. It is
    not a hold: the external balance can change the next second, and
    only a settled Mercury deposit credits Blaze.
    """
    env = _ensure_ready()
    amount = int(amount_cents)
    if amount <= 0:
        raise PlaidReadOnlyError("amount_cents must be positive.")
    check = {"check_id": uuid.uuid4().hex, "plaid_environment": env,
             "account_ref": account_ref, "account_mask": None,
             "amount_cents": amount, "available_cents": None,
             "currency": None, "result": "unknown", "detail": "",
             "checked_at": db._now(), "read_only": True,
             "ledger_credit": "none", "external_hold": False,
             "paid_or_settled": False, "money_moved": False}
    try:
        rows = _accounts("/accounts/balance/get")
    except PlaidReadFailed as exc:
        check["detail"] = str(exc)
        _store_check(check)
        return check
    if account_ref:
        rows = [r for r in rows if r["account_ref"] == account_ref]
    if len(rows) != 1:
        check["detail"] = (
            "No matching source account." if not rows else
            "More than one account: set PLAID_READONLY_ACCOUNT_ID or "
            "pass one account_ref; Blaze will not guess.")
        _store_check(check)
        return check
    row = rows[0]
    check.update(account_ref=row["account_ref"],
                 account_mask=row["account_mask"],
                 available_cents=row["available_cents"],
                 currency=row["currency"])
    if row["available_cents"] is None or row["currency"] != "USD":
        check["detail"] = ("Plaid gave no usable USD available balance; "
                           "unknown, not $0.")
    elif row["available_cents"] >= amount:
        check["result"] = "enough"
        check["detail"] = ("Available balance covered the amount when "
                           "checked. This is not a hold or a payment.")
    else:
        check["result"] = "not_enough"
        check["detail"] = "Available balance was below the amount when checked."
    _store_check(check)
    return check


def get_check(check_id: str) -> dict | None:
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q(
            "SELECT check_id, plaid_environment, account_ref, "
            "account_mask, amount_cents, available_cents, currency, "
            "result, detail, checked_at FROM "
            "plaid_readonly_source_checks WHERE check_id = ?"),
            (check_id,))
        row = cur.fetchone()
    finally:
        conn.close()
    if row is None:
        return None
    keys = ("check_id", "plaid_environment", "account_ref", "account_mask",
            "amount_cents", "available_cents", "currency", "result",
            "detail", "checked_at")
    return dict(zip(keys, row))


def require_invoice_check(check_id: str, invoice_cents: int) -> dict:
    """Validate an optional check before invoice preparation.

    Production, fresh, enough, covering this invoice, and not already
    used. Still not a hold and still no ledger credit.
    """
    check = get_check(check_id)
    if check is None:
        raise PlaidReadOnlyError("No such Plaid read-only source check.")
    if check["plaid_environment"] != "production":
        raise PlaidReadOnlyError(
            "A sandbox Plaid check is dummy money and cannot support "
            "a production invoice.")
    if check["result"] != "enough" or int(check["amount_cents"]) < invoice_cents:
        raise PlaidReadOnlyError(
            "That source check did not show enough for this invoice.")
    try:
        checked = datetime.fromisoformat(check["checked_at"])
    except (TypeError, ValueError):
        raise PlaidReadOnlyError("That source check has no valid time.")
    if checked.tzinfo is None:
        checked = checked.replace(tzinfo=timezone.utc)
    if datetime.now(timezone.utc) - checked > CHECK_MAX_AGE:
        raise PlaidReadOnlyError(
            "That source check is stale; read the balance again.")
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q(
            "SELECT invoice_id FROM mercury_invoice_plaid_checks "
            "WHERE check_id = ?"), (check_id,))
        if cur.fetchone() is not None:
            raise PlaidReadOnlyError(
                "That source check was already used for an invoice.")
    finally:
        conn.close()
    return check


def record_invoice_check(invoice_id: str, check_id: str) -> None:
    conn = db.get_conn()
    try:
        conn.cursor().execute(db.q(
            "INSERT INTO mercury_invoice_plaid_checks (invoice_id, "
            "check_id, created_at) VALUES (?, ?, ?)"),
            (invoice_id, check_id, db._now()))
        conn.commit()
    finally:
        conn.close()
