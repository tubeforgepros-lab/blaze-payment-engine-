"""Unified, safe Mercury Movement layer. Everything OFF by default.

RESTRICTION FIRST (official docs, checked 2026-12-11):
https://docs.mercury.com/reference/createtransaction.md -- the Mercury
API may not be used, without Mercury's advance approval, for activity
requiring a licence, including money services business / money
transmission. Unacceptable uses named there include cash advances,
currency conversion, escrow and payment-facilitating marketplaces;
acceptable use is the company's OWN invoices and bills. Questions:
api@mercury.com. That is one reason every external gate here defaults
false: enabling a rail is an owner + Mercury decision, not a deploy.
No code here creates dollars, and at $0 there is nothing to move.

Rails (only what Mercury documents; unsupported = disabled stub):
- internal_transfer: POST /transfer, DELEGATED to the existing
  mercury_transfer_jobs/worker (one hold, MERCURY_TRANSFERS_ENABLED
  still governs). Replay behaviour is NOT documented.
  https://docs.mercury.com/reference/createinternaltransfer.md
- Direct send (ach, domestic_wire, real_time_payment, check):
  POST /account/{accountId}/transactions, required recipientId,
  amount (JSON dollars, >= 0.01), paymentMethod, idempotencyKey;
  internationalWire is NOT allowed here. purpose is required for a
  domestic wire. duplicateCheckOverride is never exposed and never
  sent (Mercury blocks same account/amount/recipient/method within
  24h; that guard stays). Prose says a replayed idempotencyKey gets
  409 with the original transaction, but the OpenAPI omits 409, so
  mercury._request keeps 409 = MercuryUnknown: UNKNOWN, hold spent,
  manual drill, never a second create. Real-time payments: documented
  $10,000,000 max, Column N.A. accounts only, canSendRealTimePayments,
  recipient routing must be RTP/FedNow eligible, generally irrevocable.
  ACH/check/wire limits and fees are not documented. Scope Send Money,
  IP whitelist required. 'sent' is not guaranteed irrevocable.
  https://docs.mercury.com/reference/createtransaction.md
- Send with approval (the four above + international_wire_approval):
  POST /account/{accountId}/request-send-money, scope "Send Money with
  Approval" (the current token does NOT have it), no IP whitelist,
  approver must differ from the token creator. International wire is
  approval-only; chargeType ours|shared, USD only, 'ours' = $15 fee
  (default), held on top of the amount. Purpose required for domestic
  and international wires. Poll GET /request-send-money/{requestId}.
  The resulting transaction ID is NOT documented in the approval
  response (a transaction carries a nullable requestId), so an
  approved order is honestly AWAITING_TRANSACTION until a transaction
  with that requestId is found; otherwise it is flagged for a human.
  https://docs.mercury.com/reference/createrequestsendmoney.md
- internal_transfer_approval: POST /request-transfer (same body as
  /transfer), GET /request-transfer/{requestId}. Scope, IP whitelist
  and approver rules are NOT documented for this endpoint; said so in
  capabilities rather than guessed.
  https://docs.mercury.com/reference/createrequesttransfer.md
- Poll: GET /account/{accountId}/transaction/{transactionId}; statuses
  pending|sent|cancelled|failed|reversed|blocked. Debit sign is not
  specified, so amounts are compared by absolute value.
  https://docs.mercury.com/reference/gettransaction.md
Recipients, invoices and webhooks live in mercury_services.py.

Accounting -- ONE pool, no second system. A movement order is created
with NO hold and NO Mercury call (useful and safe while disabled).
Local operator approval (confirm=true, separate from any Mercury
approval rail) writes, in one transaction, a mercury_holds row for
amount+fee and a NEGATIVE ledger entry. So injector.pool_balance
already counts it, injector.available_for_job subtracts movement
holds, and injector.available_for_movement subtracts every other
hold: an ACH and an internal transfer cannot spend the same injected
dollar in either direction. FAILED/REVERSED/CANCELLED/REJECTED release
the hold exactly once and write NO positive ledger entry (the injector
stays sole credit authority). UNKNOWN counts spent and a movement
write is NEVER auto-retried.

Reversal, thought through: the movement transaction ID is an own leg
(injector._own_leg_ids), so the injector never counts the sent ACH as
an external outflow too. If Mercury flips that same transaction to
reversed, sync releases the hold and nothing credits -- net correct.
If instead the money comes back as a SEPARATE opposite transaction,
the original stays sent/SPENT and the injector credits the separate
deposit -- also net correct. If Mercury ever did BOTH (no documented
link field lets us detect it), expected balance would exceed Mercury
and injector drift flags it for a human; nothing auto-fixes money.

Production only (the pool is production only; sandbox is dummy money),
caps default $1 per movement and $1/UTC day on amount+fee, execution
needs the master gate + the rail gate (+ the approval gate), runs one
injector cycle first, checks injected availability AND the real
Mercury available balance, claims atomically, makes ONE write attempt.
Sync is read-only and allowed with execution gates off, so a submitted
movement can always be reconciled. Current token scopes are only Fetch
Depository Accounts, Fetch Transactions and Send Money.
"""

from __future__ import annotations

import hashlib
import json
import os
import time
from datetime import datetime, timedelta, timezone

import db
import injector
import mercury
import money_sources
import reconciliation_loop

CREATED = "CREATED"            # local order only: no hold, no call
APPROVED = "APPROVED"          # local operator approval: hold ACTIVE
SUBMITTING = "SUBMITTING"      # claimed; one write attempt in flight
PENDING_APPROVAL = "PENDING_APPROVAL"      # at Mercury, hold ACTIVE
AWAITING_TRANSACTION = "AWAITING_TRANSACTION"  # Mercury approved, SPENT
SUBMITTED = "SUBMITTED"        # Mercury: pending
SETTLED = "SETTLED"            # Mercury: sent (not irrevocable)
FAILED = "FAILED"
REVERSED = "REVERSED"
CANCELLED = "CANCELLED"
REJECTED = "REJECTED"          # Mercury approver said no
UNKNOWN = "UNKNOWN"

_HOLD_FOR = {APPROVED: mercury.HOLD_ACTIVE, SUBMITTING: mercury.HOLD_ACTIVE,
             PENDING_APPROVAL: mercury.HOLD_ACTIVE,
             AWAITING_TRANSACTION: mercury.HOLD_SPENT,
             SUBMITTED: mercury.HOLD_SPENT, SETTLED: mercury.HOLD_SPENT,
             UNKNOWN: mercury.HOLD_SPENT, FAILED: mercury.HOLD_RELEASED,
             REVERSED: mercury.HOLD_RELEASED,
             CANCELLED: mercury.HOLD_RELEASED,
             REJECTED: mercury.HOLD_RELEASED}
_DEAD = (FAILED, REVERSED, CANCELLED, REJECTED)

RESTRICTION = (
    "Mercury API restriction (https://docs.mercury.com/reference/"
    "createtransaction.md): the API may not be used without Mercury's "
    "advance approval for licence-requiring activity, including MSB / "
    "money transmission. Unacceptable: cash advances, currency "
    "conversion, escrow, payment-facilitating marketplaces. Acceptable: "
    "the company's own invoices and bills. Contact api@mercury.com. "
    "External gates default off partly for this reason.")

RTP_MAX_CENTS = 1_000_000_000          # documented $10,000,000
INTL_OURS_FEE_CENTS = 1_500            # documented $15
PURPOSE_CATEGORIES = (
    "employee", "landlord", "vendor", "contractor", "subsidiary",
    "transferToMyExternalAccount", "familyMemberOrFriend",
    "forGoodsOrServices", "angelInvestment", "savingsOrInvestments",
    "expenses", "travel", "other")
_INFO_REQUIRED = ("vendor", "contractor", "other")
_INFO_ALLOWED = _INFO_REQUIRED + ("subsidiary",)

# method = Mercury paymentMethod (None = internal); gate is per method,
# shared by its direct and approval variants.
_METHODS = {
    "ach": ("ach", "MOVEMENT_ACH_ENABLED"),
    "domestic_wire": ("domesticWire", "MOVEMENT_DOMESTIC_WIRE_ENABLED"),
    "real_time_payment": ("realTimePayment",
                          "MOVEMENT_REAL_TIME_PAYMENT_ENABLED"),
    "check": ("check", "MOVEMENT_CHECK_ENABLED"),
}
RAILS = {}
for _name, (_method, _gate) in _METHODS.items():
    RAILS[_name] = {"method": _method, "gate": _gate, "approval": False,
                    "external": True, "recipient": True}
    RAILS[_name + "_approval"] = {"method": _method, "gate": _gate,
                                  "approval": True, "external": True,
                                  "recipient": True}
RAILS["international_wire_approval"] = {
    "method": "internationalWire", "gate": "MOVEMENT_INTERNATIONAL_WIRE_ENABLED",
    "approval": True, "external": True, "recipient": True}
RAILS["internal_transfer_approval"] = {
    "method": None, "gate": "MOVEMENT_INTERNAL_TRANSFER_APPROVAL_ENABLED",
    "approval": True, "external": False, "recipient": False}
del _name, _method, _gate


class MovementError(Exception):
    pass


class MovementDisabled(MovementError):
    pass


class MovementCapExceeded(MovementError):
    pass


def _on(name: str) -> bool:
    return (os.getenv(name) or "").strip().lower() == "true"


def gates() -> dict:
    names = (["MOVEMENTS_EXTERNAL_ENABLED", "MOVEMENT_APPROVAL_ENABLED",
              "RECIPIENTS_ENABLED", "INVOICES_ENABLED", "WEBHOOKS_ENABLED"]
             + sorted({r["gate"] for r in RAILS.values()}))
    return {n: _on(n) for n in names}


def max_cents() -> int:
    return mercury._positive_env("MOVEMENT_MAX_CENTS", 100)


def daily_max_cents() -> int:
    return mercury._positive_env("MOVEMENT_DAILY_MAX_CENTS", 100)


def rail_enabled(rail: str) -> bool:
    r = RAILS[rail]
    return (_on(r["gate"])
            and (not r["external"] or _on("MOVEMENTS_EXTERNAL_ENABLED"))
            and (not r["approval"] or _on("MOVEMENT_APPROVAL_ENABLED")))


def _production_only() -> None:
    if mercury.validate_environment() != "production":
        raise mercury.MercuryConfigError(
            "Movements are production only: the shared pool is real "
            "injected money, and sandbox balances are dummy.")


def capabilities() -> dict:
    """Documented rails, scopes and gates. No provider call."""
    rows = [{
        "rail": "internal_transfer", "endpoint": "POST /transfer",
        "delegated_to": "existing mercury_transfer_jobs + worker",
        "required_scope": "Send Money (+ IP whitelist)",
        "current_token_has_it": "yes", "gate": "MERCURY_TRANSFERS_ENABLED",
        "enabled": mercury.transfers_enabled(),
        "note": "Replay behaviour not documented; UNKNOWN never retried."}]
    for name, r in RAILS.items():
        if r["method"] is None:
            endpoint, scope, has = ("POST /request-transfer",
                                    "not documented (nor IP/approver rules)",
                                    "unknown")
        elif r["approval"]:
            endpoint = "POST /account/{accountId}/request-send-money"
            scope, has = ("Send Money with Approval (approver must differ "
                          "from token creator; no IP whitelist)"), "no"
        else:
            endpoint = "POST /account/{accountId}/transactions"
            scope, has = "Send Money (+ IP whitelist)", "yes"
        note = ""
        if r["method"] == "realTimePayment":
            note = ("$10,000,000 documented max, Column N.A. accounts only, "
                    "canSendRealTimePayments, generally irrevocable.")
        elif r["method"] == "internationalWire":
            note = ("Approval-only, USD, chargeType ours ($15 fee, held) "
                    "or shared (shared fee not documented, held as 0); "
                    "purpose required.")
        elif r["method"] == "domesticWire":
            note = "Purpose required; limits/fees not documented."
        elif r["external"]:
            note = "Limits/fees not documented."
        if r["approval"] and r["method"]:
            note += (" Resulting transaction ID not documented; approved "
                     "orders await a requestId match or a human.")
        rows.append({"rail": name, "endpoint": endpoint,
                     "payment_method": r["method"],
                     "required_scope": scope, "current_token_has_it": has,
                     "gate": r["gate"], "enabled": rail_enabled(name),
                     "note": note.strip()})
    rows += [
        {"rail": "recipients",
         "endpoint": "GET/POST /recipients, GET/POST/DELETE /recipient/{id}, "
                     "POST/GET /recipients/invites, "
                     "GET/DELETE /recipients/invites/{id}",
         "required_scope": "exact write scope not documented "
                           "(recipients:read/request mentioned)",
         "current_token_has_it": "unknown", "gate": "RECIPIENTS_ENABLED",
         "enabled": _on("RECIPIENTS_ENABLED"),
         "note": "Invites let the recipient enter their own bank details "
                 "at Mercury; the onboardingUrl is omitted from Blaze "
                 "responses. Bank numbers/addresses/emails are never "
                 "stored or returned."},
        {"rail": "invoices",
         "endpoint": "GET/POST /ar/customers, GET/POST /ar/invoices",
         "required_scope": "exact scopes not documented",
         "current_token_has_it": "unknown", "gate": "INVOICES_ENABLED",
         "enabled": _on("INVOICES_ENABLED"),
         "note": "AR invoices are Mercury's request-money (no generic "
                 "payment-request API). An invoice credits NOTHING; only "
                 "a settled deposit the injector sees credits. Default "
                 "sendEmailOption DontSend (omitted sends immediately)."},
        {"rail": "webhooks",
         "endpoint": "GET/POST /webhooks (management not exposed here); "
                     "receiver POST /v1/mercury/webhooks/receiver",
         "required_scope": "exact scopes not documented",
         "current_token_has_it": "unknown", "gate": "WEBHOOKS_ENABLED",
         "enabled": _on("WEBHOOKS_ENABLED"),
         "note": "Not in sandbox. Signed receiver records event ID/type "
                 "only, never credits; approval polling still runs."}]
    return {"environment": mercury.mercury_env(), "restriction": RESTRICTION,
            "current_token_scopes": ["Fetch Depository Accounts",
                                     "Fetch Transactions", "Send Money"],
            "custom_scopes_note": "Custom scopes cannot be edited; a new "
                                  "token is needed. Unused tokens are "
                                  "deleted after 45 days.",
            "gates": gates(), "max_cents": max_cents(),
            "daily_max_cents": daily_max_cents(),
            "caps_apply_to": "amount_cents + fee_cents",
            "rails": rows,
            "funding_source": money_sources.registry(),
            "honest_state": "All external movement is disabled by default "
                            "and no code creates dollars; at a $0 balance "
                            "there is nothing to move."}


# --- storage -------------------------------------------------------------
_COLS = ("idempotency_key, request_hash, environment, rail, amount_cents, "
         "fee_cents, currency, recipient_id, purpose_category, "
         "purpose_additional_info, charge_type, note, external_memo, "
         "status, provider_transaction_id, provider_fee_transaction_id, "
         "provider_request_id, failure_reason, approved_at, created_at, "
         "updated_at, source_account_id, destination_account_id")
_KEYS = [c.strip() for c in _COLS.split(",")]


def _row(row) -> dict:
    return dict(zip(_KEYS, row))


def public(order: dict | None) -> dict | None:
    """Masked: no hash, free text, or full provider IDs. A recipient ID
    is not a bank number and the operator needs it, so it stays."""
    if order is None:
        return None
    out = {k: v for k, v in order.items()
           if k not in ("request_hash", "note", "external_memo",
                        "purpose_additional_info")}
    for k in ("provider_transaction_id", "provider_fee_transaction_id",
              "provider_request_id"):
        out[k] = mercury.mask(out.get(k))
    for label in ("source", "destination"):
        account_id = out.pop(f"{label}_account_id", None)
        out[f"{label}_account"] = mercury.mask(account_id)
        out[f"{label}_account_ref"] = (mercury.account_ref(account_id)
                                       if account_id else None)
    out["total_cents"] = int(order["amount_cents"]) + int(order["fee_cents"])
    if order["status"] == AWAITING_TRANSACTION:
        out["manual_review"] = ("Mercury approved, but the resulting "
                                "transaction ID is not documented; sync "
                                "matches by requestId, else a human checks "
                                "the dashboard. Hold counts spent.")
    return out


def _fetch(cur, key):
    cur.execute(db.q(f"SELECT {_COLS} FROM movement_orders "
                     "WHERE idempotency_key = ?"), (key,))
    return cur.fetchone()


def get_order(key: str) -> dict | None:
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        row = _fetch(conn.cursor(), key)
        return _row(row) if row else None
    finally:
        conn.close()


def list_orders(limit=100) -> list[dict]:
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q(f"SELECT {_COLS} FROM movement_orders WHERE "
                         "environment = ? ORDER BY created_at DESC LIMIT ?"),
                    (mercury.mercury_env(), min(int(limit), 500)))
        return [public(_row(r)) for r in cur.fetchall()]
    finally:
        conn.close()


def _validate(rail, amount_cents, recipient_id, purpose_category,
              purpose_additional_info, charge_type, note, external_memo):
    if rail not in RAILS:
        raise MovementError(f"Unknown rail; use one of {sorted(RAILS)} "
                            "or internal_transfer.")
    r = RAILS[rail]
    if int(amount_cents) < 1:
        raise MovementError("Amount must be at least $0.01.")
    if r["recipient"] and not recipient_id:
        raise MovementError("recipient_id is required for this rail.")
    if not r["recipient"] and recipient_id:
        raise MovementError("Internal transfer approval takes no recipient.")
    wire = r["method"] in ("domesticWire", "internationalWire")
    if wire and not purpose_category:
        raise MovementError("purpose_category is required for wires.")
    if purpose_category is not None:
        if purpose_category not in PURPOSE_CATEGORIES:
            raise MovementError("purpose_category is not a documented "
                                "Mercury category.")
        if purpose_category in _INFO_REQUIRED and not purpose_additional_info:
            raise MovementError("purpose_additional_info is required for "
                                f"{purpose_category}.")
        if purpose_additional_info and purpose_category not in _INFO_ALLOWED:
            raise MovementError("additionalInfo is not accepted for "
                                f"{purpose_category}.")
    elif purpose_additional_info:
        raise MovementError("purpose_additional_info needs a category.")
    if note and len(note) > 280:
        raise MovementError("note is at most 280 characters.")
    if external_memo and len(external_memo) > 299:
        raise MovementError("external_memo is at most 299 characters.")
    fee = 0
    if r["method"] == "internationalWire":
        charge_type = charge_type or "ours"
        if charge_type not in ("ours", "shared"):
            raise MovementError("charge_type must be ours or shared.")
        fee = INTL_OURS_FEE_CENTS if charge_type == "ours" else 0
    elif charge_type:
        raise MovementError("charge_type is international wire only.")
    if r["method"] == "realTimePayment" and int(amount_cents) > RTP_MAX_CENTS:
        raise MovementCapExceeded("Real-time payments are capped by Mercury "
                                  "at $10,000,000.")
    return charge_type, fee


def create_order(key, rail, amount_cents, *, recipient_id=None,
                 purpose_category=None, purpose_additional_info=None,
                 charge_type=None, note=None, external_memo=None,
                 source_account_ref=None, destination_account_ref=None):
    """Local order only: no hold, no Mercury call, allowed while the
    rail is disabled. internal_transfer delegates to the existing job
    (its own gate, one hold) and creates no movement row. Every rail
    names ONE enrolled source account (default the confirmed primary,
    so existing callers are unchanged); its hold and spend check are
    against that account's Injector pool only. Only internal rails
    take an enrolled destination."""
    _production_only()
    if rail == "internal_transfer":
        if recipient_id or purpose_category or charge_type:
            raise MovementError("internal_transfer takes amount only.")
        if not mercury.transfers_enabled():
            raise MovementDisabled("Mercury transfers are disabled "
                                   "(MERCURY_TRANSFERS_ENABLED).")
        if int(amount_cents) > mercury.max_transfer_cents():
            raise MovementCapExceeded(
                "Amount exceeds MERCURY_MAX_TRANSFER_CENTS.")
        if mercury.configured_accounts() is None:
            raise MovementError("Mercury accounts are not configured.")
        job, created = mercury.create_job(
            key, int(amount_cents), source_account_ref=source_account_ref,
            destination_account_ref=destination_account_ref)
        return {"rail": rail, "delegated": True, **job}, created
    charge_type, fee = _validate(rail, amount_cents, recipient_id,
                                 purpose_category, purpose_additional_info,
                                 charge_type, note, external_memo)
    config = mercury.configured_accounts()
    if config is None:
        raise MovementError("Mercury accounts are not configured.")
    try:
        src = mercury.resolve_enrolled(source_account_ref)
        if rail == "internal_transfer_approval":
            dst = mercury.resolve_enrolled(
                destination_account_ref,
                default_id=None if destination_account_ref
                else config["destination_account_id"])
            if src["account_id"] == dst["account_id"]:
                raise MovementError("Source and destination must differ.")
            if (src.get("routing_ref") and dst.get("routing_ref")
                    and src["routing_ref"] != dst["routing_ref"]):
                raise MovementError(
                    "Internal transfers need two enrolled accounts at "
                    "the same underlying bank.")
            destination_id = dst["account_id"]
        elif destination_account_ref:
            raise MovementError(
                "Only internal rails take a destination account; "
                "external rails pay a recipient.")
        else:
            destination_id = None
    except mercury.MercuryConfigError as exc:
        raise MovementError(str(exc))
    source_id = src["account_id"]
    total = int(amount_cents) + fee
    request = {"rail": rail, "amount_cents": int(amount_cents),
               "fee_cents": fee, "recipient_id": recipient_id,
               "purpose_category": purpose_category,
               "purpose_additional_info": purpose_additional_info,
               "charge_type": charge_type, "note": note,
               "external_memo": external_memo, "currency": db.CURRENCY}
    if source_account_ref or destination_account_ref:
        request["source_account_ref"] = source_account_ref
        request["destination_account_ref"] = destination_account_ref
    request_hash = hashlib.sha256(json.dumps(
        request, sort_keys=True).encode()).hexdigest()
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        db._begin(conn)
        if db.database_url():
            cur.execute("SELECT pg_advisory_xact_lock(727271)")
        row = _fetch(cur, key)
        if row is not None:
            conn.commit()
            if row[1] != request_hash:
                raise db.IdempotencyConflict(key)
            return public(_row(row)), False
        cur.execute(db.q("SELECT 1 FROM mercury_transfer_jobs WHERE "
                         "idempotency_key = ? UNION SELECT 1 FROM "
                         "mercury_holds WHERE idempotency_key = ?"),
                    (key, key))
        if cur.fetchone() is not None:
            raise db.IdempotencyConflict(key)
        if total > max_cents():
            raise MovementCapExceeded(
                "Amount+fee exceeds MOVEMENT_MAX_CENTS.")
        today = datetime.now(timezone.utc).date().isoformat()
        ph = ",".join("?" for _ in _DEAD)
        cur.execute(db.q(
            "SELECT COALESCE(SUM(amount_cents + fee_cents),0) FROM "
            f"movement_orders WHERE substr(created_at,1,10) = ? AND "
            f"status NOT IN ({ph})"), (today, *_DEAD))
        if int(cur.fetchone()[0]) + total > daily_max_cents():
            raise MovementCapExceeded(
                "Amount+fee exceeds MOVEMENT_DAILY_MAX_CENTS for today "
                "(UTC; unapproved orders count, conservatively).")
        now = db._now()
        cur.execute(db.q(
            "INSERT INTO movement_orders (idempotency_key, request_hash, "
            "environment, rail, amount_cents, fee_cents, currency, "
            "recipient_id, purpose_category, purpose_additional_info, "
            "charge_type, note, external_memo, status, created_at, "
            "updated_at, source_account_id, destination_account_id) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"),
            (key, request_hash, mercury.mercury_env(), rail,
             int(amount_cents), fee, db.CURRENCY, recipient_id,
             purpose_category, purpose_additional_info, charge_type,
             note, external_memo, CREATED, now, now, source_id,
             destination_id))
        row = _fetch(cur, key)
        conn.commit()
        return public(_row(row)), True
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    finally:
        conn.close()


def approve_order(key, *, confirm=False):
    """Local approval: the hold (amount+fee) and a negative ledger entry
    commit with the status. Still no Mercury call."""
    _production_only()
    if confirm is not True:
        raise MovementError("Explicit confirm=true is required.")
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        db._begin(conn)
        if db.database_url():
            cur.execute("SELECT pg_advisory_xact_lock(727271)")
        row = _fetch(cur, key)
        if row is None:
            conn.commit()
            return None
        order = _row(row)
        if order["status"] != CREATED:
            raise MovementError(f"Only CREATED orders can be approved "
                                f"(this one is {order['status']}).")
        cur.execute(db.q("SELECT 1 FROM mercury_holds WHERE "
                         "idempotency_key = ?"), (key,))
        if cur.fetchone() is not None:
            raise db.IdempotencyConflict(key)
        now = db._now()
        total = int(order["amount_cents"]) + int(order["fee_cents"])
        cur.execute(db.q("UPDATE movement_orders SET status = ?, "
                         "approved_at = ?, updated_at = ? WHERE "
                         "idempotency_key = ? AND status = ?"),
                    (APPROVED, now, now, key, CREATED))
        if cur.rowcount != 1:
            raise MovementError("Order changed under approval; retry read.")
        db.insert_ledger_entry(
            cur, f"mercury_{mercury.mercury_env()}", -total,
            "MERCURY_MOVEMENT_APPROVED", f"movement:{key}", now,
            mercury_account_id=order.get("source_account_id"))
        cur.execute(db.q(
            "INSERT INTO mercury_holds (idempotency_key, environment, "
            "amount_cents, status, job_status, created_at, updated_at, "
            "source_account_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?)"),
            (key, mercury.mercury_env(), total, mercury.HOLD_ACTIVE,
             APPROVED, now, now, order.get("source_account_id")))
        row = _fetch(cur, key)
        conn.commit()
        return public(_row(row))
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    finally:
        conn.close()


def _transition(key, from_statuses, to_status, *, transaction_id=None,
                fee_transaction_id=None, request_id=None,
                failure_reason=None):
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        db._begin(conn)
        ph = ",".join("?" for _ in from_statuses)
        cur.execute(db.q(
            f"UPDATE movement_orders SET status = ?, updated_at = ?, "
            "provider_transaction_id = COALESCE(?, provider_transaction_id), "
            "provider_fee_transaction_id = COALESCE(?, "
            "provider_fee_transaction_id), provider_request_id = "
            "COALESCE(?, provider_request_id), failure_reason = "
            f"COALESCE(?, failure_reason) WHERE idempotency_key = ? AND "
            f"status IN ({ph})"),
            (to_status, db._now(), transaction_id, fee_transaction_id,
             request_id, (failure_reason or None) and
             mercury._redact(str(failure_reason)), key, *from_statuses))
        won = cur.rowcount == 1
        row = _fetch(cur, key)
        if won and row is not None and to_status in _HOLD_FOR:
            hold, now = _HOLD_FOR[to_status], db._now()
            cur.execute(db.q(
                "UPDATE mercury_holds SET status = ?, job_status = ?, "
                "updated_at = ?, released_at = ? WHERE idempotency_key = ?"),
                (hold, to_status, now,
                 now if hold == mercury.HOLD_RELEASED else None, key))
        conn.commit()
        return _row(row) if row else None, won
    finally:
        conn.close()


def cancel_order(key):
    _production_only()
    order = get_order(key)
    if order is None:
        return None
    if order["status"] not in (CREATED, APPROVED):
        raise MovementError("Only CREATED/APPROVED orders can be cancelled "
                            "locally; anything sent is reconciled, not "
                            "un-sent.")
    out, _ = _transition(key, (CREATED, APPROVED), CANCELLED,
                         failure_reason="Cancelled locally before execution.")
    return public(out)


# --- execution -----------------------------------------------------------
def _purpose(order):
    if not order["purpose_category"]:
        return None
    simple = {"category": order["purpose_category"]}
    if order["purpose_additional_info"]:
        simple["additionalInfo"] = order["purpose_additional_info"]
    return {"simple": simple}


def _send_body(order):
    body = {"recipientId": order["recipient_id"],
            "amount": mercury.cents_to_dollars(int(order["amount_cents"])),
            "paymentMethod": RAILS[order["rail"]]["method"],
            "idempotencyKey": order["idempotency_key"]}
    # duplicateCheckOverride is deliberately never sent.
    if order["note"]:
        body["note"] = order["note"][:280]
    if order["external_memo"]:
        body["externalMemo"] = order["external_memo"][:299]
    if _purpose(order):
        body["purpose"] = _purpose(order)
    if order["charge_type"]:
        body["chargeType"] = order["charge_type"]
    return body


_TXN_STATUS = {"pending": SUBMITTED, "sent": SETTLED, "failed": FAILED,
               "blocked": FAILED, "cancelled": CANCELLED,
               "reversed": REVERSED}
_APPROVAL_STATUS = {"pendingApproval": PENDING_APPROVAL,
                    "approved": AWAITING_TRANSACTION, "rejected": REJECTED,
                    "cancelled": CANCELLED}


def execute_order(key):
    """One write attempt, ever, for one locally approved order."""
    _production_only()
    order = get_order(key)
    if order is None:
        return None
    if order["status"] == CREATED:
        raise MovementError("Local operator approval is required first.")
    if order["status"] != APPROVED:
        raise MovementError(f"Order is {order['status']}; movement writes "
                            "are never auto-retried.")
    if not rail_enabled(order["rail"]):
        raise MovementDisabled(
            f"Rail {order['rail']} is disabled (master, rail and any "
            "approval gate must all be true). No Mercury call was made.")
    config = mercury.configured_accounts()
    if config is None:
        raise MovementError("Mercury accounts are not configured.")
    source_id = order.get("source_account_id") or config["source_account_id"]
    destination_id = (order.get("destination_account_id")
                      or config["destination_account_id"])
    enrolled = {r["account_id"] for r in mercury.enrolled_accounts()}
    if source_id not in enrolled or (
            RAILS[order["rail"]]["method"] is None
            and destination_id not in enrolled):
        raise MovementError(
            "The order's account is no longer enrolled; nothing claimed, "
            "no movement attempted.")
    injected = injector.run_once()  # read-only, before any spend check
    if injected.get("skipped") or injected.get("injector_enabled") is False \
            or injected.get("configured") is False:
        raise MovementError("Injector did not complete a cycle; nothing "
                            "claimed, no movement attempted.")
    order, won = _transition(key, (APPROVED,), SUBMITTING)
    if not won:
        raise MovementError("Order was claimed elsewhere; no second write.")
    total = int(order["amount_cents"]) + int(order["fee_cents"])

    def fail(reason):
        out, _ = _transition(key, (SUBMITTING,), FAILED,
                             failure_reason=reason)
        return public(out)

    if total > max_cents():
        return fail("Amount+fee exceeds MOVEMENT_MAX_CENTS.")
    try:
        accounts = {a["id"]: a for a in mercury.get_accounts()}
    except Exception:
        return fail("Could not check Mercury balance; no movement attempted.")
    source = accounts.get(source_id)
    if source is None:
        return fail("Configured Mercury source account not found.")
    if RAILS[order["rail"]]["method"] == "realTimePayment" and \
            source.get("canSendRealTimePayments") is not True:
        return fail("Source account cannot send real-time payments "
                    "(canSendRealTimePayments; Column N.A. only).")
    balance = mercury._cents_or_none(source.get("availableBalance"))
    if balance is None or balance < total:  # unknown fails closed
        return fail("Insufficient Mercury balance.")
    if injector.available_for_movement(key) < total:
        return fail("Insufficient Injector pool source (injected ledger) balance: no credited "
                    "Mercury deposit in THIS account covers this movement "
                    "once every other hold on it is counted; balances in "
                    "other enrolled accounts do not fund it.")
    r = RAILS[order["rail"]]
    try:
        if r["method"] is None:
            result = mercury._request("POST", "/request-transfer", {
                "sourceAccountId": source_id,
                "destinationAccountId": destination_id,
                "amount": mercury.cents_to_dollars(int(order["amount_cents"])),
                "idempotencyKey": key,
                "note": (order["note"] or f"Blaze movement {key}")[:280]})
        elif r["approval"]:
            result = mercury._request(
                "POST", f"/account/{source_id}"
                        "/request-send-money", _send_body(order))
        else:
            result = mercury._request(
                "POST", f"/account/{source_id}"
                        "/transactions", _send_body(order))
    except mercury.MercuryRejected as exc:
        return fail(str(exc))
    except Exception:
        out, _ = _transition(key, (SUBMITTING,), UNKNOWN,
                             failure_reason="Provider outcome unknown "
                             "(incl. 409/429/5xx/network); hold spent, "
                             "manual reconciliation required, never retried.")
        return public(out)
    if not isinstance(result, dict):
        result = {}
    if r["approval"]:
        request_id = result.get("requestId") or result.get("id")
        target = _APPROVAL_STATUS.get(result.get("status"))
        if not isinstance(request_id, str) or not request_id or target is None:
            out, _ = _transition(key, (SUBMITTING,), UNKNOWN,
                                 request_id=request_id if isinstance(request_id, str) else None,
                                 failure_reason="Approval response not "
                                 "recognised; manual review.")
            return public(out)
        out, _ = _transition(key, (SUBMITTING,), target,
                             request_id=request_id)
        return public(out)
    txn_id, target = result.get("id"), _TXN_STATUS.get(result.get("status"))
    cents = mercury._cents_or_none(result.get("amount"))
    if (not isinstance(txn_id, str) or not txn_id or target is None
            or cents is None or abs(cents) != int(order["amount_cents"])):
        # Missing/wrong amount is not evidence of this order, even
        # with a recognised status: UNKNOWN, hold spent, no retry.
        out, _ = _transition(key, (SUBMITTING,), UNKNOWN,
                             transaction_id=txn_id if isinstance(txn_id, str) else None,
                             failure_reason="Transaction response not "
                             "recognised; manual review.")
        return public(out)
    out, _ = _transition(
        key, (SUBMITTING,), target, transaction_id=txn_id,
        fee_transaction_id=result.get("feeId"),
        failure_reason=result.get("reasonForFailure")
        if target in _DEAD else None)
    # Same cycle, go back to Mercury with bounded READS only. The POST
    # above was the one write attempt ever; pending stays pending (an
    # ACH will), sent settles, failed/reversed/cancelled releases once.
    polled, poll = poll_order(key)
    mercury.audit("reconciliation_poll", {
        "kind": "movement", "idempotency_key": key,
        "attempts": poll["attempts"], "read_errors": poll["read_errors"],
        "stopped": poll["stopped"], "status": poll["status"]})
    return {**(polled or public(out)), "reconciliation": poll}


def run_once() -> dict:
    """Execute at most one enabled, locally approved order (oldest).
    With every gate off this makes zero Mercury calls."""
    _production_only()
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q(f"SELECT {_COLS} FROM movement_orders WHERE "
                         "status = ? ORDER BY created_at"), (APPROVED,))
        approved = [_row(r) for r in cur.fetchall()]
    finally:
        conn.close()
    for order in approved:
        if rail_enabled(order["rail"]):
            return {"processed": execute_order(order["idempotency_key"]),
                    "gates": gates()}
    return {"processed": None, "gates": gates(),
            "detail": "No locally approved order on an enabled rail; "
                      "no Mercury call was made."}


# --- sync / reconciliation (read-only) ------------------------------------
def _sync_order_once(key):
    """One read-only poll -> (public order, outcome). Creates nothing,
    retries no write, and returns UNKNOWN untouched without even a
    read: an ambiguous write is a human's job, not a loop's."""
    _production_only()
    order = get_order(key)
    if order is None:
        return None, "not_found"
    if order["status"] == UNKNOWN:
        return public(order), "manual_unknown"
    config = mercury.configured_accounts()
    if config is None:
        return public(order), "no_evidence"
    source = order.get("source_account_id") or config["source_account_id"]
    if order["status"] in (PENDING_APPROVAL,) and order["provider_request_id"]:
        path = ("/request-transfer/" if RAILS[order["rail"]]["method"] is None
                else "/request-send-money/") + order["provider_request_id"]
        try:
            result = mercury._request("GET", path)
        except Exception:
            return public(order), "read_error"
        if not isinstance(result, dict):
            return public(order), "read_error"
        target = _APPROVAL_STATUS.get(result.get("status"))
        if target is None:
            return public(order), "unrecognised_status"
        if target != order["status"]:
            order, _ = _transition(key, (PENDING_APPROVAL,), target)
            injector.settle_internal_transfers()
            return public(order), "transitioned"
        return public(order), "unchanged"
    if order["status"] == AWAITING_TRANSACTION:
        # Honest match only: a transaction naming our requestId.
        today = datetime.now(timezone.utc).date()
        try:
            txns = mercury.list_transactions(
                source, start=(today - timedelta(days=365)).isoformat(),
                end=(today + timedelta(days=1)).isoformat(), limit=1000, offset=0)
        except Exception:
            return public(order), "read_error"
        match = next((t for t in txns if isinstance(t, dict)
                      and t.get("requestId")
                      == order["provider_request_id"]), None) \
            if isinstance(txns, list) else None
        if match is None or not isinstance(match.get("id"), str) \
                or not match["id"]:
            return public(order), "no_evidence"  # manual_review; hold spent
        cents = mercury._cents_or_none(match.get("amount"))
        if cents is None or abs(cents) != int(order["amount_cents"]):
            return public(order), "amount_mismatch"
        target = _TXN_STATUS.get(match.get("status"))
        if target is None:
            return public(order), "unrecognised_status"
        order, _ = _transition(key, (AWAITING_TRANSACTION,), target,
                               transaction_id=match["id"],
                               fee_transaction_id=match.get("feeId"))
        injector.settle_internal_transfers()
        return public(order), "transitioned"
    if order["status"] in (SUBMITTED, SETTLED) \
            and order["provider_transaction_id"]:
        try:
            txn = mercury.get_transaction(source,
                                          order["provider_transaction_id"])
        except Exception:
            return public(order), "read_error"  # no evidence, no change
        if not isinstance(txn, dict):
            return public(order), "read_error"
        cents = mercury._cents_or_none(txn.get("amount"))
        if (txn.get("id") is not None
                and txn["id"] != order["provider_transaction_id"]
                or cents is None or abs(cents) != int(order["amount_cents"])):
            return public(order), "amount_mismatch"  # never guess
        target = _TXN_STATUS.get(txn.get("status"))
        if target is None:
            return public(order), "unrecognised_status"
        if target == order["status"]:
            return public(order), "unchanged"
        if order["status"] == SETTLED and target != REVERSED:
            return public(order), "unchanged"  # only a reversal follows sent
        order, _ = _transition(
            key, (order["status"],), target,
            fee_transaction_id=txn.get("feeId"),
            failure_reason=(txn.get("reasonForFailure")
                            or f"Mercury status {txn.get('status')}")
            if target in _DEAD else None)
        injector.settle_internal_transfers()
        return public(order), "transitioned"
    if order["status"] in (SUBMITTED, PENDING_APPROVAL):
        return public(order), "no_evidence"
    return public(order), "not_reconcilable"


def sync_order(key):
    """One poll of Mercury evidence only; creates nothing, retries no
    write. The bounded multi-poll loop is poll_order()."""
    return _sync_order_once(key)[0]


def poll_order(key, *, cfg=None, deadline=None, sleep=None, clock=None,
               random_fn=None):
    """Bounded backoff polling of one SUBMITTED direct order.

    Only a known Mercury transaction ID is loop-polled. Approval rails
    are deliberately one sync per cycle (a human approver, then an
    undocumented transaction ID found by searching up to 1000 rows --
    neither resolves in seconds, and hammering that search would be
    rude and pointless), UNKNOWN is manual, and SETTLED history is
    not re-swept. SETTLED here means Mercury said "sent", nothing else.
    """
    _production_only()
    order = get_order(key)
    if order is None or order["status"] != SUBMITTED:
        reason = ("manual_unknown" if order and order["status"] == UNKNOWN
                  else "not_pending")
        return public(order), reconciliation_loop.skipped(
            (order or {}).get("status"), reason)
    return reconciliation_loop.poll_pending(
        lambda: _sync_order_once(key), (SUBMITTED,), cfg=cfg,
        deadline=deadline, sleep=sleep, clock=clock, random_fn=random_fn)


def _orders_by_status(statuses):
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        ph = ",".join("?" for _ in statuses)
        cur.execute(db.q(f"SELECT {_COLS} FROM movement_orders WHERE "
                         f"environment = ? AND status IN ({ph}) "
                         "ORDER BY created_at LIMIT 500"),
                    (mercury.mercury_env(), *statuses))
        return [_row(r) for r in cur.fetchall()]
    finally:
        conn.close()


def sweep_open_orders(*, cfg=None, deadline=None, budget=None, sleep=None,
                      clock=None, random_fn=None):
    """One bounded, read-only sweep of open movement orders.

    SUBMITTED gets the backoff loop, approval states one sync each,
    UNKNOWN is counted and never read. Shared item budget/deadline
    with the internal sweep when the caller passes them.
    """
    _production_only()
    cfg = cfg or reconciliation_loop.config()
    clock = time.monotonic if clock is None else clock
    if deadline is None:
        deadline = clock() + cfg["cycle_max_elapsed_seconds"]
    budget = cfg["cycle_max_items"] if budget is None else budget
    metrics = {"items": 0, "attempts": 0, "read_errors": 0,
               "settled_now": 0, "released_now": 0, "still_pending": 0,
               "unknown_manual": len(_orders_by_status((UNKNOWN,))),
               "skipped_deadline_or_cap": 0, "writes": 0}
    orders, polls = [], {}
    for order in _orders_by_status(
            (SUBMITTED, PENDING_APPROVAL, AWAITING_TRANSACTION)):
        if len(orders) >= budget or clock() > deadline:
            metrics["skipped_deadline_or_cap"] += 1
            continue
        key, before = order["idempotency_key"], order["status"]
        if before == SUBMITTED:
            out, poll = poll_order(key, cfg=cfg, deadline=deadline,
                                   sleep=sleep, clock=clock,
                                   random_fn=random_fn)
        else:
            out, outcome = _sync_order_once(key)
            poll = {"attempts": 1,
                    "read_errors": int(outcome == "read_error"),
                    "delays_seconds": [], "last_outcome": outcome,
                    "stopped": "single_sync_approval_rail",
                    "elapsed_seconds": 0.0,
                    "status": (out or {}).get("status")}
        orders.append(out); polls[key] = poll
        metrics["items"] += 1
        metrics["attempts"] += poll["attempts"]
        metrics["read_errors"] += poll["read_errors"]
        after = (out or {}).get("status")
        if after == SETTLED and before != SETTLED:
            metrics["settled_now"] += 1
        elif after in _DEAD and before != after:
            metrics["released_now"] += 1
        elif after in (SUBMITTED, PENDING_APPROVAL, AWAITING_TRANSACTION):
            metrics["still_pending"] += 1
    return {"orders": orders, "polls": polls, "metrics": metrics}


def reconciliation_counts() -> dict:
    """Masked counts only; no provider call."""
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q("SELECT status, COUNT(*), "
                         "COALESCE(SUM(amount_cents),0) FROM movement_orders "
                         "WHERE environment = ? GROUP BY status"),
                    (mercury.mercury_env(),))
        by = {r[0]: {"orders": r[1], "amount_cents": int(r[2])}
              for r in cur.fetchall()}
    finally:
        conn.close()
    n = lambda *names: sum(by.get(x, {}).get("orders", 0) for x in names)  # noqa: E731
    return {"by_status": by,
            "open": n(SUBMITTED, PENDING_APPROVAL, AWAITING_TRANSACTION),
            "pending": n(SUBMITTED),
            "pending_approval": n(PENDING_APPROVAL),
            "awaiting_transaction": n(AWAITING_TRANSACTION),
            "unknown_manual": n(UNKNOWN), "settled": n(SETTLED)}

def source_capabilities() -> dict:
    """All enrolled accounts, all rails, one Injector source. No
    provider call. Per-account pools and consolidated come from the
    Injector; each rail names the accounts it may draw from (spending
    is still checked per account at execution, on top of the real
    Mercury balance and every gate)."""
    _production_only()
    pool = injector.pool_balance()
    refs = [a["account_ref"] for a in pool["accounts"]]
    caps = capabilities()
    rails = []
    for row in caps["rails"]:
        row = dict(row)
        if row["rail"] in ("recipients", "webhooks"):
            row["draws_from_account_refs"] = []
            row["source_rule"] = "Moves no money and credits nothing."
        elif row["rail"] == "invoices":
            row["draws_from_account_refs"] = []
            row["destination_account_refs"] = refs
            row["source_rule"] = ("Credits nothing; a paid invoice "
                                  "becomes money only as a settled "
                                  "deposit the Injector sees in an "
                                  "enrolled account.")
        elif row["rail"] in ("internal_transfer",
                             "internal_transfer_approval"):
            row["draws_from_account_refs"] = refs
            row["destination_account_refs"] = refs
            row["source_rule"] = ("One enrolled source -> a different "
                                  "enrolled destination at the same "
                                  "underlying bank; settled held moves, "
                                  "consolidated unchanged.")
        else:
            row["draws_from_account_refs"] = refs
            row["source_rule"] = ("One named enrolled source (default "
                                  "primary); only that account's "
                                  "injected available funds it."
                                  + (" Real-time capability "
                                     "(canSendRealTimePayments) is "
                                     "checked on that account at "
                                     "execution." if "real_time" in
                                     row["rail"] else ""))
        rails.append(row)
    return {"source": injector.SOURCE, "sole_funding_source": True,
            "environment": "production",
            "accounts": pool["accounts"],
            "consolidated": {k: pool[k] for k in (
                "held_cents", "available_cents", "reserved_cents",
                "spent_cents", "injected_net_cents",
                "internal_credits_cents", "internal_in_transit_cents",
                "pending_deposits_cents", "pending_outflows_cents",
                "enrolled_accounts", "holding_limit_cents")},
            "pool": pool, "rails": rails, "gates": caps["gates"],
            "transfer_caps": pool["transfer_caps"],
            "movement_caps": {"max_cents": max_cents(),
                              "daily_max_cents": daily_max_cents()},
            "arrival": money_sources.registry(),
            "restriction": RESTRICTION,
            "honest_state": caps["honest_state"]}
