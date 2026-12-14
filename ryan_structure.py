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

Journal truth: lines are persisted in journal_lines by the single
ledger writer, in the same transaction as each ledger entry
(journal_chart.py; pre-existing entries are backfilled from
ledger_entries only). A deposit appears only after the Injector
credited a settled Mercury transaction, a reversal as its
compensating entry, and a queued/approved hold as a reservation (not
as cash that left). Totals are SQL aggregates over the persisted
lines, checked, not assumed; an unknown kind is reported with no
guessed lines. References are masked; accounts are opaque refs.
"""

from __future__ import annotations

import csv
import hashlib
import io
import re
from datetime import datetime, timezone

import db
import journal_chart
import mercury
import mercury_services
import plaid_readonly
import movements

CHART_OF_ACCOUNTS = journal_chart.CHART_OF_ACCOUNTS
_KIND_ACCOUNTS = journal_chart.KIND_ACCOUNTS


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


def journal_totals() -> dict:
    """All-entry SQL totals over persisted lines; loads no rows.

    Backfills first (idempotent, existing entries only), so the loop
    never truncates at any entry count and a retained old deploy's
    entries are journaled. Balanced means: no entry missing lines, no
    unknown kind, every entry's debit equals its credit, and the
    totals match. That is bookkeeping shape, NOT bank proof.
    """
    _require_production()
    mercury.init_mercury_db()
    backfill = db.backfill_journal_lines()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q(
            "SELECT COUNT(*), COALESCE(SUM(ABS(amount_cents)), 0) "
            "FROM ledger_entries WHERE account_id = ?"),
            ("mercury_production",))
        total, ledger_cents = (int(x) for x in cur.fetchone())
        cur.execute(db.q(
            "SELECT COUNT(DISTINCT ledger_entry_id), COUNT(*), "
            "COALESCE(SUM(debit_cents), 0), "
            "COALESCE(SUM(credit_cents), 0) FROM journal_lines "
            "WHERE ledger_account_id = ?"), ("mercury_production",))
        journaled, lines, debits, credits = (int(x) for x in cur.fetchone())
        # Per entry, not just aggregates: swapped journal pairs or a
        # pair for the wrong amount must not read as balanced.
        cur.execute(db.q(
            "SELECT COUNT(*) FROM ledger_entries e JOIN ("
            "SELECT ledger_entry_id, COUNT(*) n, SUM(debit_cents) d, "
            "SUM(credit_cents) c FROM journal_lines "
            "WHERE ledger_account_id = ? GROUP BY ledger_entry_id) j "
            "ON j.ledger_entry_id = e.entry_id "
            "WHERE e.account_id = ? AND (j.n <> 2 OR j.d <> j.c "
            "OR j.d <> ABS(e.amount_cents))"),
            ("mercury_production", "mercury_production"))
        unbalanced = int(cur.fetchone()[0])
        cur.execute(db.q(
            "SELECT COUNT(DISTINCT ledger_entry_id) FROM journal_lines "
            "WHERE ledger_account_id = ? AND ledger_entry_id NOT IN "
            "(SELECT entry_id FROM ledger_entries WHERE account_id = ?)"),
            ("mercury_production", "mercury_production"))
        orphans = int(cur.fetchone()[0])
        cur.execute(db.q(
            "SELECT kind, COUNT(*) FROM ledger_entries WHERE "
            "account_id = ? GROUP BY kind"), ("mercury_production",))
        unknown = {k: int(n) for k, n in cur.fetchall()
                   if k not in _KIND_ACCOUNTS}
    finally:
        conn.close()
    missing = total - journaled
    return {"entries_total": total, "entries_journaled": journaled,
            "entries_missing_lines": missing, "lines_total": lines,
            "total_debit_cents": debits, "total_credit_cents": credits,
            "ledger_abs_cents": ledger_cents,
            "unbalanced_entries": unbalanced, "orphan_journal_entries": orphans,
            "unknown_kinds": unknown,
            "unknown_kind_entries": sum(unknown.values()),
            "balanced": bool(not missing and not unknown
                             and not unbalanced and not orphans and debits == credits
                             and debits == ledger_cents),
            "balanced_by_construction": True, "matches_bank": None,
            "truncated": False, "totals_source": "SQL aggregates over "
            "persisted journal_lines", "backfill": backfill}


def journal(limit: int = 500, offset: int = 0) -> dict:
    """One bounded page of the persisted double-entry journal."""
    totals = journal_totals()
    limit = max(1, min(int(limit), 2000))
    offset = max(0, min(int(offset), 2**63 - 1))
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q(
            "SELECT entry_id, amount_cents, kind, reference, created_at "
            "FROM ledger_entries WHERE account_id = ? "
            "ORDER BY created_at, reference LIMIT ? OFFSET ?"),
            ("mercury_production", limit, offset))
        rows = cur.fetchall()
        by_entry = {}
        if rows:
            ph = ",".join("?" for _ in rows)
            cur.execute(db.q(
                "SELECT ledger_entry_id, account_code, "
                "mercury_account_ref, debit_cents, credit_cents FROM "
                f"journal_lines WHERE ledger_entry_id IN ({ph}) "
                "ORDER BY ledger_entry_id, line_no"),
                tuple(r[0] for r in rows))
            for entry_id, code, ref, debit, credit in cur.fetchall():
                by_entry.setdefault(entry_id, []).append({
                    "account_code": code,
                    "account": CHART_OF_ACCOUNTS.get(code, code),
                    "sub_account": (f"{code}:{ref}" if ref and code in
                                    journal_chart.SUB_ACCOUNT_CODES
                                    else None),
                    "mercury_account_ref": ref,
                    "debit_cents": int(debit),
                    "credit_cents": int(credit)})
    finally:
        conn.close()
    entries, debits, credits = [], 0, 0
    for entry_id, amount, kind, reference, created_at in rows:
        lines = by_entry.get(entry_id, [])
        d = sum(x["debit_cents"] for x in lines)
        c = sum(x["credit_cents"] for x in lines)
        debits += d; credits += c
        entries.append({
            "journal_entry_id": entry_id, "date": created_at,
            "event": kind, "reference": _mask_reference(reference),
            "ledger_amount_cents": int(amount), "currency": db.CURRENCY,
            "lines": lines,
            "balanced": bool(len(lines) == 2 and d == c == abs(int(amount))),
            "unknown_kind": kind not in _KIND_ACCOUNTS})
    total = totals["entries_total"]
    return {
        "journal": "blaze_double_entry", "environment": "production",
        "currency": db.CURRENCY, "read_only": True, "money_moved": False,
        "source": "persisted journal_lines, written in the same "
                  "transaction as each ledger entry by the single "
                  "ledger writer (Injector and hold writers); "
                  "pre-existing entries backfilled from ledger_entries "
                  "only; no manual cash entry exists",
        "chart_of_accounts": CHART_OF_ACCOUNTS,
        "entries": entries, "entries_returned": len(entries),
        "entries_total": total, "limit": limit, "offset": offset,
        "next_offset": (offset + len(entries)
                        if offset + len(entries) < total else None),
        "truncated": offset + len(entries) < total,
        "total_debit_cents": totals["total_debit_cents"],
        "total_credit_cents": totals["total_credit_cents"],
        "slice_debit_cents": debits, "slice_credit_cents": credits,
        "balanced": totals["balanced"],
        "balanced_by_construction": True,
        "entries_missing_lines": totals["entries_missing_lines"],
        "unknown_kinds": totals["unknown_kinds"],
        "matches_bank": None}


def journal_csv(limit: int = 500, offset: int = 0) -> str:
    out = io.StringIO()
    writer = csv.writer(out)
    writer.writerow(["date", "journal_entry_id", "event", "reference",
                     "account_code", "account", "debit_cents",
                     "credit_cents", "currency"])
    for e in journal(limit, offset)["entries"]:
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
