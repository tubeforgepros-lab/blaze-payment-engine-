"""Ryan's Mercury structure, built on records Blaze already owns.

    real source / payer
      -> Plaid read-only eyes (masked account + balance, plaid_readonly.py)
      -> Mercury invoice / email -> source bank or payer pays Mercury
      -> signed webhook notice (records a verification request)
      -> settled Mercury deposit -> Injector (sole ledger credit)
      -> double-entry journal + ledger -> receipt
      -> existing worker, only with existing caps and approvals

This module is the bookkeeping and proof layer only. It writes no
ledger entry, has no manual cash entry, reads no email, enables no gate, rule or rail, and moves no money. The one
provider call it can reach is the already-gated Mercury invoice read
in mercury_services.get_invoice, used to verify an invoice exists
before linking it to a deposit intent; invoices are off by default.

Journal truth: entries are generated from ledger_entries for the
Mercury production ledger, so a deposit appears only after the
Injector credited a settled Mercury transaction, a reversal appears
as its compensating entry, and a queued/approved hold appears as a
reservation (not as cash that left). Every journal entry balances by
construction and the totals are checked, not assumed. References are
the Injector's stored references; accounts in receipts are masked.
"""

from __future__ import annotations

import csv
import hashlib
import io
import re
from datetime import datetime, timezone

import db
import mercury
import mercury_services
import plaid_readonly
import movements

CHART_OF_ACCOUNTS = {
    "1010": "Mercury cash available (Injector pool)",
    "1020": "Reserved for queued/approved Blaze movements",
    "1030": "Internal transfer clearing",
    "1090": "Own-leg correction clearing",
    "4000": "Settled Mercury deposits clearing",
    "5000": "External Mercury outflows",
}

# kind -> (account debited when the ledger amount is positive,
#          account credited). Negative entries swap the sides, which
# is exactly how reversals and reservations read in double entry.
_KIND_ACCOUNTS = {
    "MERCURY_INJECTION": ("1010", "4000"),
    "MERCURY_INJECTION_REVERSAL": ("1010", "4000"),
    "MERCURY_EXTERNAL_OUTFLOW": ("1010", "5000"),
    "MERCURY_EXTERNAL_OUTFLOW_REVERSAL": ("1010", "5000"),
    "MERCURY_INTERNAL_CREDIT": ("1010", "1030"),
    "MERCURY_INTERNAL_CREDIT_REVERSAL": ("1010", "1030"),
    "MERCURY_OWN_LEG_CORRECTION": ("1010", "1090"),
    "MERCURY_PRODUCTION_QUEUED": ("1010", "1020"),
    "MERCURY_MOVEMENT_APPROVED": ("1010", "1020"),
}


class StructureError(Exception):
    pass


def _require_production() -> None:
    if mercury.validate_environment() != "production":
        raise mercury.MercuryConfigError(
            "The journal, receipts and structure report are production "
            "only: sandbox balances are dummy money.")


def _mask_reference(reference) -> str | None:
    """injection:...1234 -- full Mercury IDs never leave in journal/CSV."""
    text = str(reference or "")
    if not text:
        return None
    prefix, sep, rest = text.partition(":")
    return f"{prefix}:{mercury.mask(rest)}" if sep else mercury.mask(text)


def receipt_ref(transaction_id: str) -> str:
    """Opaque receipt selector; not the Mercury transaction ID."""
    return hashlib.sha256(
        f"blaze-receipt:{transaction_id}".encode()).hexdigest()[:32]


def pending_notice_count() -> int:
    """SQL COUNT, not a capped 500-row list."""
    _require_production(); mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute("SELECT COUNT(*) FROM injector_verification_requests "
                    "WHERE status = 'PENDING'")
        return int(cur.fetchone()[0])
    finally:
        conn.close()


def journal(limit: int = 500) -> dict:
    """Balanced double-entry journal from existing ledger entries."""
    _require_production()
    mercury.init_mercury_db()
    limit = max(1, min(int(limit), 2000))
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q(
            "SELECT entry_id, amount_cents, kind, reference, created_at "
            "FROM ledger_entries WHERE account_id = ? "
            "ORDER BY created_at, reference LIMIT ?"),
            ("mercury_production", limit))
        rows = cur.fetchall()
        # Aggregates over ALL entries, not just the returned slice.
        cur.execute(db.q(
            "SELECT COUNT(*), COALESCE(SUM(ABS(amount_cents)), 0) "
            "FROM ledger_entries WHERE account_id = ?"),
            ("mercury_production",))
        total, all_cents = (int(x) for x in cur.fetchone())
        cur.execute(db.q(
            "SELECT DISTINCT kind FROM ledger_entries "
            "WHERE account_id = ?"), ("mercury_production",))
        for (kind,) in cur.fetchall():
            if kind not in _KIND_ACCOUNTS:
                raise StructureError(
                    f"Ledger kind {kind!r} has no journal mapping; "
                    "refusing to guess its bookkeeping meaning.")
    finally:
        conn.close()
    entries, debits, credits = [], 0, 0
    for entry_id, amount, kind, reference, created_at in rows:
        amount = int(amount)
        pair = _KIND_ACCOUNTS.get(kind)
        if pair is None:
            raise StructureError(
                f"Ledger kind {kind!r} has no journal mapping; refusing "
                "to guess its bookkeeping meaning.")
        debit, credit = pair if amount > 0 else (pair[1], pair[0])
        cents = abs(amount)
        lines = [
            {"account_code": debit,
             "account": CHART_OF_ACCOUNTS[debit],
             "debit_cents": cents, "credit_cents": 0},
            {"account_code": credit,
             "account": CHART_OF_ACCOUNTS[credit],
             "debit_cents": 0, "credit_cents": cents}]
        debits += cents
        credits += cents
        entries.append({
            "journal_entry_id": entry_id, "date": created_at,
            "event": kind, "reference": _mask_reference(reference),
            "ledger_amount_cents": amount, "currency": db.CURRENCY,
            "lines": lines, "balanced": True})
    return {
        "journal": "blaze_double_entry", "environment": "production",
        "currency": db.CURRENCY, "read_only": True, "money_moved": False,
        "source": "ledger_entries written by the Injector and the "
                  "existing hold writers; no manual cash entry exists",
        "chart_of_accounts": CHART_OF_ACCOUNTS,
        "entries": entries, "entries_returned": len(entries),
        "entries_total": total, "truncated": total > len(entries),
        # All-entry totals. Debit equals credit by construction (each
        # ledger entry makes one equal pair); that proves bookkeeping
        # shape, NOT that the journal matches the bank -- only the
        # Injector drift check against Mercury can say that.
        "total_debit_cents": all_cents, "total_credit_cents": all_cents,
        "slice_debit_cents": debits, "slice_credit_cents": credits,
        "balanced": debits == credits,
        "balanced_by_construction": True,
        "matches_bank": None}


def journal_csv(limit: int = 500) -> str:
    out = io.StringIO()
    writer = csv.writer(out)
    writer.writerow(["date", "journal_entry_id", "event", "reference",
                     "account_code", "account", "debit_cents",
                     "credit_cents", "currency"])
    for e in journal(limit)["entries"]:
        for line in e["lines"]:
            writer.writerow([e["date"], e["journal_entry_id"], e["event"],
                             e["reference"], line["account_code"],
                             line["account"], line["debit_cents"],
                             line["credit_cents"], e["currency"]])
    return out.getvalue()


def _masked_account(account_id: str) -> dict:
    for row in mercury.enrolled_accounts():
        if row["account_id"] == account_id:
            return mercury.public_enrolled(row)
    return {"account": mercury.mask(account_id), "enrolled": False}


def receipt(transaction_id: str) -> dict | None:
    """Receipt only for a settled, Injector-credited Mercury deposit.

    Pending, reversed, own-leg and unknown records are refused: a
    receipt is evidence after Mercury received the money, never a
    promise that it will.
    """
    _require_production()
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        # Exact operator-known ID, or the opaque receipt_ref the loop
        # hands out (authenticated endpoint; no schema change).
        cur.execute("SELECT transaction_id FROM mercury_injections "
                    "WHERE environment = 'production'")
        ids = [r[0] for r in cur.fetchall()]
        if transaction_id not in ids:
            transaction_id = next(
                (i for i in ids if receipt_ref(i) == transaction_id),
                transaction_id)
        cur.execute(db.q(
            "SELECT transaction_id, source_account_id, amount_cents, "
            "status, mercury_status, kind, provider_posted_at, "
            "credited_at FROM mercury_injections "
            "WHERE transaction_id = ? AND environment = 'production'"),
            (transaction_id,))
        row = cur.fetchone()
        if row is None:
            return None
        (txn, account_id, amount, status, mercury_status, kind,
         posted_at, credited_at) = row
        if status != "CREDITED" or mercury_status != "sent":
            raise StructureError(
                f"No receipt: this deposit is {status} at Blaze and "
                f"{mercury_status} at Mercury, not a settled credit.")
        cur.execute(db.q(
            "SELECT i.idempotency_key, l.invoice_id, l.invoice_number "
            "FROM deposit_intents i LEFT JOIN "
            "mercury_invoice_deposit_links l "
            "ON l.deposit_intent_key = i.idempotency_key "
            "WHERE i.settled_transaction_id = ? AND i.status = 'SETTLED'"),
            (txn,))
        link = cur.fetchone()
    finally:
        conn.close()
    return {
        "receipt": "settled_mercury_deposit",
        "transaction_id": mercury.mask(txn),
        "receipt_ref": receipt_ref(txn),
        "amount_cents": int(amount),
        "currency": db.CURRENCY, "account": _masked_account(account_id),
        "mercury_status": mercury_status, "blaze_status": status,
        "kind": kind, "provider_posted_at": posted_at,
        "credited_at": credited_at,
        "deposit_intent_key": link[0] if link else None,
        "invoice_id": link[1] if link else None,
        "invoice_number": link[2] if link else None,
        "credited_by": "Injector, after Mercury showed the deposit sent",
        "money_moved_by_this_receipt": False}


def link_invoice(invoice_id: str, deposit_intent_key: str) -> dict:
    """Link a verified Mercury invoice to one existing deposit intent.

    The invoice read goes through the existing INVOICES_ENABLED gate
    (off by default, zero Mercury calls while off). Linking credits
    nothing: the receipt names the invoice only if that intent is
    later settled by a real Injector credit.
    """
    _require_production()
    if (not isinstance(invoice_id, str)
            or not re.fullmatch(r"[A-Za-z0-9_\-]{1,128}", invoice_id)):
        raise StructureError("invoice_id is not a bounded Mercury ID.")
    invoice = mercury_services.get_invoice(invoice_id)
    if str(invoice.get("id") or "") != invoice_id:
        raise StructureError(
            "Mercury returned a different invoice; refusing the link.")
    status = str(invoice.get("status") or "").strip()
    if not status or status.lower() in ("cancelled", "canceled",
                                         "unknown", "void"):
        raise StructureError(
            f"Invoice status {status or 'empty'!r} cannot be linked.")
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        db._begin(conn)
        if db.database_url():  # serialize links; SQLite BEGIN IMMEDIATE
            cur.execute("SELECT pg_advisory_xact_lock(727279)")
        cur.execute(db.q(
            "SELECT status, provider, expires_at FROM deposit_intents "
            "WHERE idempotency_key = ? AND environment = 'production'"),
            (deposit_intent_key,))
        intent = cur.fetchone()
        if intent is None:
            conn.rollback()
            raise StructureError("No such deposit intent.")
        i_status, provider, expires_at = intent
        expired = i_status == "EXPIRED"
        if i_status in ("CREATED", "AWAITING_SETTLEMENT"):
            try:
                when = datetime.fromisoformat(str(expires_at))
                if when.tzinfo is None:
                    when = when.replace(tzinfo=timezone.utc)
                expired = when <= datetime.now(timezone.utc)
            except (TypeError, ValueError):
                expired = True
        if (provider != "mercury_detection" or expired
                or i_status in ("CANCELLED", "FAILED")):
            conn.rollback()
            raise StructureError(
                "That deposit intent is not an open Mercury-detection "
                f"intent (status {i_status}, provider {provider}).")
        cur.execute(db.q(
            "SELECT invoice_id, deposit_intent_key FROM "
            "mercury_invoice_deposit_links WHERE invoice_id = ? "
            "OR deposit_intent_key = ?"),
            (invoice_id, deposit_intent_key))
        existing = cur.fetchone()
        if existing is not None:
            conn.commit()
            if tuple(existing) != (invoice_id, deposit_intent_key):
                raise StructureError(
                    "That invoice or deposit intent is already linked "
                    "to something else.")
            created = False
        else:
            cur.execute(db.q(
                "INSERT INTO mercury_invoice_deposit_links (invoice_id, "
                "invoice_number, deposit_intent_key, created_at) "
                "VALUES (?, ?, ?, ?)"),
                (invoice_id, invoice.get("invoiceNumber"),
                 deposit_intent_key, db._now()))
            conn.commit()
            created = True
    finally:
        conn.close()
    return {"invoice_id": invoice_id,
            "invoice_number": invoice.get("invoiceNumber"),
            "invoice_status": invoice.get("status"),
            "deposit_intent_key": deposit_intent_key,
            "created": created,
            "ledger_credit": "none: only a settled deposit the "
                             "Injector sees credits"}


def verification_requests(limit: int = 100) -> list[dict]:
    _require_production()
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q(
            "SELECT event_id, event_type, resource_id_masked, status, "
            "requested_at, verified_at FROM "
            "injector_verification_requests "
            "ORDER BY requested_at DESC LIMIT ?"),
            (max(1, min(int(limit), 500)),))
        keys = ("event_id", "event_type", "resource_id_masked", "status",
                "requested_at", "verified_at")
        return [dict(zip(keys, r)) for r in cur.fetchall()]
    finally:
        conn.close()


def structure() -> dict:
    """The four doors with exact missing pieces. No provider call."""
    _require_production()
    gates = movements.gates()
    pending = pending_notice_count()
    return {
        "structure": "ryan_mercury_structure",
        "environment": "production", "read_only": True,
        "money_moved": False, "provider_calls": 0,
        "flow": ["real source or payer",
                 "Plaid read-only eyes (masked account and balance)",
                 "Mercury invoice or email",
                 "source bank or payer pays Mercury",
                 "signed webhook notice",
                 "settled Mercury deposit",
                 "Injector sole ledger credit",
                 "double-entry journal and ledger",
                 "receipt",
                 "existing worker with existing caps and approvals"],
        "doors": {
            "plaid_readonly": {
                "built": True, "role": "eyes only",
                "enabled": plaid_readonly.enabled(),
                "plaid_environment": plaid_readonly.plaid_env(),
                "configured": plaid_readonly.status()["configured"],
                "endpoints": ["/v1/mercury/plaid-readonly/status",
                              "/v1/mercury/plaid-readonly/accounts",
                              "/v1/mercury/plaid-readonly/balances",
                              "/v1/mercury/plaid-readonly/source-check"],
                "transfer_code": False, "auth_numbers_requested": False,
                "credits_ledger": False, "creates_external_hold": False,
                "detail": "No Plaid Transfer approval is needed to "
                          "look. A masked balance check can support "
                          "invoice preparation; dollars move only "
                          "when the source bank or payer pays Mercury.",
                "missing_pieces": [
                    "Gelgem's Plaid read-only credentials and a Link "
                    "item/access token in the host secret store "
                    "(PLAID_READONLY_* names in README)",
                    "whatever read-only products Plaid allows on the "
                    "plan: on 2026-12-11 the dashboard showed "
                    "Auth/Balance Trial, Transfer Not eligible, "
                    "production under review and a Credit "
                    "Questionnaire required",
                    "Gelgem's specific approval to turn "
                    "PLAID_READONLY_ENABLED on",
                    "a real funded source account and payer"]},
            "journal_and_ledger": {
                "built": True,
                "endpoints": ["/v1/mercury/journal",
                              "/v1/mercury/journal.csv"],
                "manual_cash_entry": False},
            "invoice_and_receipt": {
                "invoices_enabled": gates["INVOICES_ENABLED"],
                "send_default": "DontSend",
                "receipt": "only for a settled Injector credit",
                "missing_pieces": [
                    "a real payer and genuine amount owed",
                    "Ryan's written plan, invoice API, ACH-debit and "
                    "fee confirmation",
                    "Gelgem's specific approval before any invoice "
                    "is enabled or sent"]},
            "email_and_webhook_notice": {
                "webhooks_enabled": gates["WEBHOOKS_ENABLED"],
                "notice_credits_ledger": False,
                "pending_verification_requests": pending,
                "detail": "A signed webhook records and dedupes a "
                          "verification request; the next successful "
                          "Injector cycle checks Mercury itself and "
                          "credits only settled deposits. Email is "
                          "never read or trusted as money."}},
        "waiting_on": ["Gelgem's Plaid read-only credentials and "
                       "Link item, within Plaid's plan",
                       "Ryan's written confirmation",
                       "a real payer or funded source"]}
