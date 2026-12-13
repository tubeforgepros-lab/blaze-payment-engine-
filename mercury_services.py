"""Mercury recipients, AR invoices and the webhook receiver. OFF default.

Official docs checked 2026-12-11 (recipient invites rechecked
2026-12-11); only documented behaviour is built. See
movements.RESTRICTION: no
licence-requiring activity (MSB/money transmission, escrow, payment
marketplaces...) without Mercury's advance approval; api@mercury.com.

Recipients (RECIPIENTS_ENABLED): GET/POST /recipients,
GET/POST/DELETE /recipient/{recipientId}
https://docs.mercury.com/reference/createrecipient.md
Create requires name (1-299) and emails; optional nickname,
contactEmail, electronicRoutingInfo / domesticWireRoutingInfo /
realTimePaymentRoutingInfo / checkInfo, requireApproval. There is no
international routing in create (invite/dashboard). 200 RecipientInfo
or 202 approval. Exact write scope is not documented
(recipients:read/request are mentioned); the current token (Fetch
Depository Accounts, Fetch Transactions, Send Money) likely lacks it.
Responses contain bank numbers and addresses = PII, so this module is
pass-through behind the gate and NEVER stores, logs or returns them in
full: a recipient ID is not a bank number and stays, account/routing
become last-4, addresses and emails are dropped.

Recipient invites (same RECIPIENTS_ENABLED gate):
POST/GET /recipients/invites, GET/DELETE /recipients/invites/{inviteId}
https://docs.mercury.com/reference/createrecipientinvite
Create requires contactEmail, paymentMethods (at least one of ach,
check, domesticWire, internationalWire, realTimePayment),
requireTaxDocument and sendEmail; name is required when recipientId
is absent, and notes / organizationNameOnRequest are optional. The
recipient enters their own bank details at Mercury, so Blaze never
handles them. The returned onboardingUrl is a sensitive link to that
form, so it is OMITTED from every Blaze response (as is contactEmail,
matching recipient masking) and never stored or logged; with
sendEmail=false Blaze therefore cannot deliver the link -- use
Mercury's dashboard if the invite must be shared by hand. An invite
moves no money and credits nothing.

Invoices (INVOICES_ENABLED): GET/POST /ar/customers,
GET/POST/DELETE /ar/customers/{id}, GET/POST /ar/invoices,
GET/POST /ar/invoices/{id}, POST /ar/invoices/{id}/cancel
https://docs.mercury.com/reference/createarinvoice.md
AR invoices are Mercury's request-money; there is no generic
payment-request API. Create requires dueDate, invoiceDate, customerId,
ccEmails, destinationAccountId (filled from the confirmed source
account here, so no account ID is handled by callers),
creditCardEnabled, achDebitEnabled, useRealAccountNumber and
lineItems[{name, unitPrice, quantity}]. sendEmailOption omitted sends
IMMEDIATELY, so this layer defaults DontSend. invoiceNumber reuse is
an error; supply your own. Status Unpaid|Processing|Paid|Cancelled;
achDebit is USD only, creditCard requires Stripe. An invoice credits
NOTHING in Blaze -- hosted payment or not, only a settled deposit the
injector sees credits the ledger. Invoice PDF/attachments are NOT
exposed here: downloading or attaching files is an owner/dashboard
action in Mercury, and no Blaze route fetches or stores them.
Exact scopes are not documented.

Webhooks (WEBHOOKS_ENABLED + MERCURY_WEBHOOK_SECRET): not in sandbox.
https://docs.mercury.com/reference/createwebhook.md
Management (GET/POST /webhooks etc., secret shown only on creation) is
deliberately not exposed: creating a webhook and copying its
one-time secret is an owner/dashboard action (the owner then sets
MERCURY_WEBHOOK_SECRET in the host's environment directly), and a
secret must never travel through this API's responses or logs. The
receiver verifies Mercury-Signature: t=<unix>,v1=<hex HMAC-SHA256>
over '<timestamp>.<raw body>', constant-time, rejecting deliveries
older than 5 minutes, dedupes the event ID (at-least-once), and stores
event ID/type/masked resource only. It NEVER credits the ledger and
never triggers a Mercury call (an unauthenticated route must not be a
denial-of-service lever; the injector's own cycle credits deposits).
Events include transaction.created/updated, account balance updates
and approvalRequest.created/updated -- the send guide still says poll
send approvals, so movements.sync_order polls anyway.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import time
from urllib.parse import quote, urlencode

import db
import mercury
import plaid_readonly
from movements import MovementDisabled, MovementError, _on

ACCOUNT_TYPES = ("businessChecking", "businessSavings", "personalChecking",
                 "personalSavings", "businessGeneralLedger",
                 "personalGeneralLedger", "businessLoan", "personalLoan")
_ROUTING = ("electronicRoutingInfo", "domesticWireRoutingInfo",
            "realTimePaymentRoutingInfo")


def _gate(name):
    if mercury.validate_environment() != "production":
        raise mercury.MercuryConfigError(
            "Mercury services are production only here.")
    if not _on(name):
        raise MovementDisabled(f"{name} is false; no Mercury call was made.")


# --- recipients ----------------------------------------------------------
def _mask_recipient(r: dict) -> dict:
    if not isinstance(r, dict):
        return {"recipient": None}
    out = {"id": r.get("id"), "status": r.get("status"),
           "require_approval": r.get("requireApproval"),
           "emails_count": len(r.get("emails") or []),
           "routing": {}}
    for field in _ROUTING:
        info = r.get(field)
        if isinstance(info, dict):
            out["routing"][field] = {
                "account_last4": mercury.mask(str(info.get("accountNumber") or "")),
                "routing_last4": mercury.mask(str(info.get("routingNumber") or "")),
                "account_type": info.get("electronicAccountType")}
    out["has_check_info"] = bool(r.get("checkInfo"))
    return out


def _check_address(address):
    if address is None:
        return
    if not isinstance(address, dict):
        raise MovementError("Address must be an object.")
    missing = [k for k in ("address1", "city", "region", "postalCode",
                           "country") if not address.get(k)]
    if missing:
        raise MovementError(f"Address is missing {missing}.")


def list_recipients():
    _gate("RECIPIENTS_ENABLED")
    result = mercury._request("GET", "/recipients")
    rows = result.get("recipients") if isinstance(result, dict) else result
    return {"recipients": [_mask_recipient(r) for r in (rows or [])]}


def get_recipient(recipient_id):
    _gate("RECIPIENTS_ENABLED")
    return _mask_recipient(mercury._request("GET", f"/recipient/{recipient_id}"))


def delete_recipient(recipient_id):
    _gate("RECIPIENTS_ENABLED")
    mercury._request("DELETE", f"/recipient/{recipient_id}")
    return {"id": recipient_id, "deleted": True}


def create_recipient(body: dict):
    _gate("RECIPIENTS_ENABLED")
    allowed = ("name", "emails", "nickname", "contactEmail",
               "electronicRoutingInfo", "domesticWireRoutingInfo",
               "realTimePaymentRoutingInfo", "checkInfo", "requireApproval")
    body = {k: v for k, v in (body or {}).items() if k in allowed}
    if not isinstance(body.get("name"), str) \
            or not 1 <= len(body["name"]) <= 299:
        raise MovementError("name (1-299 characters) is required.")
    if (not isinstance(body.get("emails"), list) or not body["emails"]
            or any(not isinstance(e, str) for e in body["emails"])):
        raise MovementError("emails (a non-empty array) is required.")
    for field in _ROUTING:
        info = body.get(field)
        if info is None:
            continue
        if not isinstance(info, dict):
            raise MovementError(f"{field} must be an object.")
        if not (info.get("accountNumber") and info.get("routingNumber")):
            raise MovementError(f"{field} needs accountNumber and "
                                "routingNumber.")
        if field == "electronicRoutingInfo" and \
                info.get("electronicAccountType") not in ACCOUNT_TYPES:
            raise MovementError("electronicAccountType is not a documented "
                                "Mercury account type.")
        _check_address(info.get("address"))
    if body.get("checkInfo") is not None:
        if not isinstance(body["checkInfo"], dict):
            raise MovementError("checkInfo must be an object.")
        _check_address(body["checkInfo"].get("address"))
    # Pass-through only: bank numbers are in this one request, never in
    # our database, logs or response (masked below, 202 included).
    return _mask_recipient(mercury._request("POST", "/recipients", body))


def update_recipient(recipient_id, body: dict):
    _gate("RECIPIENTS_ENABLED")
    return _mask_recipient(mercury._request(
        "POST", f"/recipient/{recipient_id}", body or {}))


INVITE_PAYMENT_METHODS = ("ach", "check", "domesticWire",
                          "internationalWire", "realTimePayment")
INVITE_STATUSES = ("created", "completed", "expired", "declined")


def _mask_invite(r: dict) -> dict:
    # contactEmail dropped (recipient masking) and onboardingUrl
    # omitted: it is a live link to a bank-detail form.
    r = r if isinstance(r, dict) else {}
    return {k: r.get(k) for k in ("id", "recipientId", "status",
                                  "paymentMethods", "requireTaxDocument",
                                  "expiresAt") if k in r} | {
        "onboarding_url": "omitted: sensitive link; Mercury emails it "
                          "when sendEmail is true"}


def recipient_invite(body: dict):
    """POST /recipients/invites. Gated; moves no money, credits nothing."""
    _gate("RECIPIENTS_ENABLED")
    allowed = ("contactEmail", "name", "recipientId", "notes",
               "organizationNameOnRequest", "paymentMethods",
               "requireTaxDocument", "sendEmail")
    body = {k: v for k, v in (body or {}).items()
            if k in allowed and v is not None}
    email = body.get("contactEmail")
    if not isinstance(email, str) or "@" not in email or " " in email:
        raise MovementError("contactEmail (an email address) is required.")
    methods = body.get("paymentMethods")
    if (not isinstance(methods, list) or not methods
            or any(m not in INVITE_PAYMENT_METHODS for m in methods)):
        raise MovementError(
            "paymentMethods must be a non-empty array drawn from "
            f"{list(INVITE_PAYMENT_METHODS)}.")
    body["paymentMethods"] = list(dict.fromkeys(methods))
    for field in ("requireTaxDocument", "sendEmail"):
        if not isinstance(body.get(field), bool):
            raise MovementError(f"{field} (true or false) is required.")
    if not body.get("recipientId") and not str(body.get("name") or "").strip():
        raise MovementError("name is required when recipientId is absent.")
    for field in ("name", "recipientId", "notes", "organizationNameOnRequest"):
        if field in body and not isinstance(body[field], str):
            raise MovementError(f"{field} must be a string.")
    return _mask_invite(mercury._request("POST", "/recipients/invites", body))


def list_recipient_invites(status=None, limit=None, order=None,
                           start_after=None, end_before=None):
    _gate("RECIPIENTS_ENABLED")
    query = {}
    if status is not None:
        if status not in INVITE_STATUSES:
            raise MovementError(f"status must be one of {list(INVITE_STATUSES)}.")
        query["status"] = status
    if limit is not None:
        if not 1 <= int(limit) <= 1000:
            raise MovementError("limit must be 1 to 1000.")
        query["limit"] = int(limit)
    if order is not None:
        if order not in ("asc", "desc"):
            raise MovementError("order must be asc or desc.")
        query["order"] = order
    if start_after and end_before:
        raise MovementError("start_after and end_before cannot be combined.")
    for key, value in (("start_after", start_after), ("end_before", end_before)):
        if value:
            query[key] = value
    path = "/recipients/invites" + (f"?{urlencode(query)}" if query else "")
    result = mercury._request("GET", path)
    result = result if isinstance(result, dict) else {}
    page = result.get("page") if isinstance(result.get("page"), dict) else {}
    return {"invites": [_mask_invite(r) for r in (result.get("invites") or [])],
            "page": {k: page.get(k) for k in ("nextPage", "previousPage")
                     if page.get(k)}}


def get_recipient_invite(invite_id):
    _gate("RECIPIENTS_ENABLED")
    return _mask_invite(mercury._request(
        "GET", f"/recipients/invites/{quote(str(invite_id), safe='')}"))


def delete_recipient_invite(invite_id):
    _gate("RECIPIENTS_ENABLED")
    mercury._request(
        "DELETE", f"/recipients/invites/{quote(str(invite_id), safe='')}")
    return {"id": invite_id, "deleted": True}


# --- invoices -------------------------------------------------------------
def _mask_invoice(r: dict) -> dict:
    r = r if isinstance(r, dict) else {}
    return {k: r.get(k) for k in ("id", "status", "invoiceNumber", "dueDate",
                                  "invoiceDate", "currencyCode", "customerId")
            if k in r} | {"ledger_credit": "none: only a settled deposit "
                                           "the injector sees credits"}


def _mask_customer(r: dict) -> dict:
    r = r if isinstance(r, dict) else {}
    return {"id": r.get("id"), "status": r.get("status")}


def list_customers():
    _gate("INVOICES_ENABLED")
    result = mercury._request("GET", "/ar/customers")
    rows = result.get("customers") if isinstance(result, dict) else result
    return {"customers": [_mask_customer(r) for r in (rows or [])]}


def create_customer(body: dict):
    _gate("INVOICES_ENABLED")
    return _mask_customer(mercury._request("POST", "/ar/customers", body or {}))


def get_customer(customer_id):
    _gate("INVOICES_ENABLED")
    return _mask_customer(mercury._request("GET", f"/ar/customers/{customer_id}"))


def delete_customer(customer_id):
    _gate("INVOICES_ENABLED")
    mercury._request("DELETE", f"/ar/customers/{customer_id}")
    return {"id": customer_id, "deleted": True}


def update_invoice(invoice_id, body: dict):
    _gate("INVOICES_ENABLED")
    body = dict(body or {})
    body.setdefault("sendEmailOption", "DontSend")
    return _mask_invoice(mercury._request(
        "POST", f"/ar/invoices/{invoice_id}", body))


def list_invoices():
    _gate("INVOICES_ENABLED")
    result = mercury._request("GET", "/ar/invoices")
    rows = result.get("invoices") if isinstance(result, dict) else result
    return {"invoices": [_mask_invoice(r) for r in (rows or [])]}


def get_invoice(invoice_id):
    _gate("INVOICES_ENABLED")
    from urllib.parse import quote
    return _mask_invoice(mercury._request(
        "GET", f"/ar/invoices/{quote(str(invoice_id), safe='')}"))


def cancel_invoice(invoice_id):
    _gate("INVOICES_ENABLED")
    return _mask_invoice(mercury._request(
        "POST", f"/ar/invoices/{invoice_id}/cancel", {}))


def create_invoice(body: dict):
    _gate("INVOICES_ENABLED")
    body = dict(body or {})
    body.setdefault("sendEmailOption", "DontSend")  # omitted sends at once
    if body["sendEmailOption"] not in ("DontSend", "SendNow"):
        raise MovementError("sendEmailOption must be DontSend or SendNow.")
    # Enrolled destination only (default primary): an invoice credits
    # nothing, and a paid one must land where the Injector can see it.
    ref = body.pop("destination_account_ref", None)
    try:
        if ref or not body.get("destinationAccountId"):
            body["destinationAccountId"] = mercury.resolve_enrolled(
                ref)["account_id"]
        elif body["destinationAccountId"] not in {
                r["account_id"] for r in mercury.enrolled_accounts()}:
            raise MovementError(
                "Invoice destination is not an enrolled account.")
    except mercury.MercuryConfigError as exc:
        raise MovementError(str(exc))
    required = ("dueDate", "invoiceDate", "customerId", "ccEmails",
                "destinationAccountId", "creditCardEnabled",
                "achDebitEnabled", "useRealAccountNumber", "lineItems")
    missing = [k for k in required if body.get(k) is None]
    if missing:
        raise MovementError(f"Invoice is missing {missing}.")
    if not isinstance(body["lineItems"], list) or not body["lineItems"]:
        raise MovementError("lineItems must not be empty.")
    for item in body["lineItems"]:
        if not isinstance(item, dict) or not all(
                k in item for k in ("name", "unitPrice", "quantity")):
            raise MovementError("Each lineItem needs name, unitPrice, "
                                "quantity.")
        price, qty = item["unitPrice"], item["quantity"]
        cents = (mercury._cents_or_none(price)
                 if isinstance(price, (int, float))
                 and not isinstance(price, bool) else None)
        if (not isinstance(item["name"], str) or not item["name"]
                or cents is None or cents <= 0
                or not isinstance(qty, (int, float))
                or isinstance(qty, bool) or qty != qty
                or qty in (float("inf"), float("-inf")) or qty <= 0):
            raise MovementError("Each lineItem needs a name, a positive "
                                "exact-cent unitPrice and a positive "
                                "quantity.")
    for field in ("creditCardEnabled", "achDebitEnabled",
                  "useRealAccountNumber"):
        if not isinstance(body[field], bool):
            raise MovementError(f"{field} must be true or false.")
    # Optional Plaid read-only eyes: require/record a fresh masked
    # source check before preparing this invoice. The check is not a
    # hold, payment or credit, no payer is invented, and DontSend
    # above remains the default.
    check_id = body.pop("plaid_readonly_check_id", None)
    if body.pop("require_plaid_readonly_check", False) and not check_id:
        raise MovementError(
            "require_plaid_readonly_check needs plaid_readonly_check_id.")
    check = None
    if check_id:
        from decimal import Decimal, InvalidOperation
        try:
            total = sum(Decimal(str(i["unitPrice"])) *
                        Decimal(str(i["quantity"]))
                        for i in body["lineItems"])
        except (InvalidOperation, ValueError, TypeError):
            raise MovementError("Invoice line items have no valid total.")
        invoice_cents = mercury._cents_or_none(total)
        if invoice_cents is None:
            raise MovementError("Invoice total is not exact cents.")
        if invoice_cents <= 0:
            raise MovementError("Invoice total must be positive.")
        try:
            check = plaid_readonly.require_invoice_check(
                str(check_id), invoice_cents)
        except plaid_readonly.PlaidReadOnlyError as exc:
            raise MovementError(str(exc))
    invoice = _mask_invoice(mercury._request("POST", "/ar/invoices", body))
    if check is not None:
        if not invoice.get("id"):
            raise MovementError(
                "Mercury created no identifiable invoice to record "
                "the source check against.")
        plaid_readonly.record_invoice_check(
            str(invoice["id"]), check["check_id"])
        invoice["plaid_readonly_check"] = {
            "check_id": check["check_id"], "result": check["result"],
            "account_mask": check["account_mask"],
            "checked_at": check["checked_at"],
            "hold_or_payment": False}
    return invoice


# --- webhook receiver ------------------------------------------------------
def webhooks_configured() -> bool:
    return (mercury.is_production() and _on("WEBHOOKS_ENABLED")
            and bool(os.getenv("MERCURY_WEBHOOK_SECRET")))


def receive_webhook(raw: bytes, signature: str | None, *, now=None) -> dict:
    """Verify + dedupe + record. No credit, no Mercury call.

    Raises MovementError on a bad/stale signature; the route 404s when
    disabled/unconfigured, so this is only reached when set up."""
    secret = os.getenv("MERCURY_WEBHOOK_SECRET") or ""
    parts = dict(p.split("=", 1) for p in (signature or "").split(",")
                 if "=" in p)
    timestamp, given = parts.get("t", ""), parts.get("v1", "")
    try:
        age = abs((now if now is not None else time.time()) - int(timestamp))
    except ValueError:
        raise MovementError("Invalid webhook signature.")
    if age > 300:
        raise MovementError("Stale webhook delivery (over 5 minutes).")
    expected = hmac.new(secret.encode(),
                        timestamp.encode() + b"." + raw,
                        hashlib.sha256).hexdigest()
    if not given or not hmac.compare_digest(expected.encode(), given.encode()):
        raise MovementError("Invalid webhook signature.")
    try:
        payload = json.loads(raw.decode() or "{}")
    except Exception:
        raise MovementError("Webhook body is not JSON.")
    if not isinstance(payload, dict):
        raise MovementError("Webhook body is not an object.")
    event_id = str(payload.get("id") or payload.get("eventId")
                   or hashlib.sha256(raw).hexdigest())
    event_type = str(payload.get("type") or payload.get("eventType")
                     or "unknown")[:100]
    resource = payload.get("resourceId")
    if not resource and isinstance(payload.get("data"), dict):
        resource = payload["data"].get("id")
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q(
            "INSERT INTO mercury_webhook_events (event_id, event_type, "
            "resource_id_masked, received_at) VALUES (?, ?, ?, ?) "
            "ON CONFLICT (event_id) DO NOTHING"),
            (event_id, event_type,
             mercury.mask(str(resource)) if resource else None, db._now()))
        duplicate = cur.rowcount != 1
        # A transaction/account notice asks the Injector to look; it
        # is never money. Same transaction, deduped by event ID, and
        # still no Mercury call from this unauthenticated route.
        verification_requested = False
        if not duplicate and event_type.startswith(("transaction",
                                                     "account")):
            cur.execute(db.q(
                "INSERT INTO injector_verification_requests (event_id, "
                "event_type, resource_id_masked, status, requested_at) "
                "VALUES (?, ?, ?, 'PENDING', ?) "
                "ON CONFLICT (event_id) DO NOTHING"),
                (event_id, event_type,
                 mercury.mask(str(resource)) if resource else None,
                 db._now()))
            verification_requested = cur.rowcount == 1
        conn.commit()
    finally:
        conn.close()
    return {"received": True, "duplicate": duplicate,
            "event_type": event_type,
            "verification_requested": verification_requested,
            "ledger_credit": "none: the injector cycle credits deposits"}
