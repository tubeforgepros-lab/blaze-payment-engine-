"""Blaze Injector: real deposits in, ledger credits out. Read-only.

The honest limit first: no code creates dollars. This module does not
mint, seed or invent a balance (the original fake $100,000 seed stays
deleted). It watches the confirmed Mercury source account behind the
scenes and, when real money actually arrives there -- an ACH push, a
wire, an instant payment, a check, customer revenue -- injects exactly
that amount into the Blaze ledger, once.

One cycle (production only, transfers may stay off the whole time):
1. GET /account/{source}/transactions over an explicit lookback window
   (Mercury defaults start to 30 days back), paginated. Read-only: this
   module contains no Mercury write call at all.
2. Positive amounts only. Blaze's own transfer legs are excluded by
   transaction ID, so Blaze can never re-inject its own money.
3. status "pending" is recorded but NOT credited (pending amounts can
   change or vanish). status "sent" is credited: the mercury_injections
   row and the ledger entry commit in ONE database transaction, and
   transaction_id is the primary key, so re-polling never double-credits.
4. A credited deposit Mercury later reports reversed/failed/cancelled/
   blocked gets one compensating negative ledger entry (never a delete).
5. Reconcile: Mercury available balance vs injected-minus-spent. Any
   difference is flagged as drift, never silently "fixed" -- manual
   withdrawals, fees, a separate return transaction or a deposit older
   than the lookback all show up here for a human.

Spend rule (enforced by mercury_worker in production): a transfer needs
BOTH enough real Mercury balance AND enough injected ledger balance.
Money Blaze never saw arrive is money Blaze will not spend.

INJECTOR_ENABLED defaults to true because reading is safe; it gates
only this poller, never transfers (MERCURY_TRANSFERS_ENABLED stays off
by default and unchanged). Set INJECTOR_ENABLED=false to stop polling.

Run one cycle:   python injector.py --once      (Render cron command)
Run forever:     python injector.py [--interval 300]
The worker also runs one injector cycle first, so a deposit that landed
minutes ago is in the ledger before any spend check. A cron service is
a paid Render resource: not created here, owner approves any purchase.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import time
import uuid
from datetime import datetime, timedelta, timezone

import db
import mercury

logger = logging.getLogger("blaze.injector")

PENDING = "PENDING"    # seen at Mercury, not credited
CREDITED = "CREDITED"  # sent at Mercury, in the ledger exactly once
REVERSED = "REVERSED"  # was credited, compensating entry written
_DEAD = ("reversed", "failed", "cancelled", "blocked")
# Jobs whose money is spent or reserved. FAILED/REVERSED jobs release
# their reservation: a job that never moved money consumes no injection.
_ACTIVE = (mercury.SUBMITTING, mercury.SUBMITTED, mercury.SETTLED,
           mercury.UNKNOWN)
_SPENT = (mercury.SUBMITTED, mercury.SETTLED, mercury.UNKNOWN)
_PAGE = 1000
_MAX_PAGES = 20


def injector_enabled() -> bool:
    raw = (os.getenv("INJECTOR_ENABLED") or "true").strip().lower()
    if raw in ("true", "1", "yes"):
        return True
    if raw in ("false", "0", "no"):
        return False
    raise mercury.MercuryConfigError("INJECTOR_ENABLED must be true or false.")


def lookback_days() -> int:
    return mercury._positive_env("INJECTOR_LOOKBACK_DAYS", 365)


def _ledger_account() -> str:
    return f"mercury_{mercury.mercury_env()}"


_COLS = ("transaction_id, environment, source_account_id, amount_cents, "
         "status, mercury_status, kind, provider_created_at, "
         "provider_posted_at, first_seen_at, updated_at, credited_at")


def _public(row) -> dict:
    """Masked: no full transaction or account IDs, no counterparty."""
    d = dict(zip([c.strip() for c in _COLS.split(",")], row))
    d["transaction_id"] = mercury.mask(d["transaction_id"])
    d["source_account"] = mercury.mask(d.pop("source_account_id"))
    return d


def _own_leg_ids(cur) -> set:
    cur.execute("SELECT debit_transaction_id, credit_transaction_id "
                "FROM mercury_transfer_jobs")
    return {x for row in cur.fetchall() for x in row if x}


def _ledger(cur, amount_cents, kind, reference, now) -> None:
    cur.execute(db.q(
        "INSERT INTO ledger_entries (entry_id, account_id, amount_cents, "
        "kind, reference, created_at) VALUES (?, ?, ?, ?, ?, ?)"),
        (str(uuid.uuid4()), _ledger_account(), amount_cents, kind,
         reference, now))


def _apply(txn: dict, source_id: str) -> str:
    """One deposit, one DB transaction. Returns what happened."""
    txn_id, status = txn["id"], str(txn.get("status") or "")
    amount = mercury.dollars_to_cents(txn.get("amount", 0))
    now = db._now()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        db._begin(conn)
        if db.database_url():
            cur.execute("SELECT pg_advisory_xact_lock(727272)")
        cur.execute(db.q(f"SELECT {_COLS} FROM mercury_injections "
                         "WHERE transaction_id = ?"), (txn_id,))
        row = cur.fetchone()
        outcome = "unchanged"
        if row is None:
            if status not in ("pending", "sent"):
                conn.commit()
                return "ignored"  # dead on arrival: never was our money
            credited = status == "sent"
            cur.execute(db.q(
                f"INSERT INTO mercury_injections ({_COLS}) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"),
                (txn_id, mercury.mercury_env(), source_id, amount,
                 CREDITED if credited else PENDING, status,
                 txn.get("kind"), txn.get("createdAt"), txn.get("postedAt"),
                 now, now, now if credited else None))
            if credited:
                _ledger(cur, amount, "MERCURY_INJECTION",
                        f"injection:{txn_id}", now)
            outcome = "credited" if credited else "pending"
        else:
            stored_amount, stored_status = int(row[3]), row[4]
            if stored_status == PENDING and status == "sent":
                # Credit the FINAL sent amount; pending amounts can move.
                cur.execute(db.q(
                    "UPDATE mercury_injections SET amount_cents = ?, "
                    "status = ?, mercury_status = ?, provider_posted_at = ?, "
                    "updated_at = ?, credited_at = ? WHERE transaction_id = ? "
                    "AND status = ?"),
                    (amount, CREDITED, status, txn.get("postedAt"), now, now,
                     txn_id, PENDING))
                if cur.rowcount == 1:
                    _ledger(cur, amount, "MERCURY_INJECTION",
                            f"injection:{txn_id}", now)
                    outcome = "credited"
            elif stored_status == PENDING and status == "pending":
                cur.execute(db.q(
                    "UPDATE mercury_injections SET amount_cents = ?, "
                    "updated_at = ? WHERE transaction_id = ? AND status = ?"),
                    (amount, now, txn_id, PENDING))
            elif stored_status == PENDING and status in _DEAD:
                cur.execute(db.q(
                    "UPDATE mercury_injections SET status = ?, "
                    "mercury_status = ?, updated_at = ? "
                    "WHERE transaction_id = ? AND status = ?"),
                    (REVERSED, status, now, txn_id, PENDING))
                outcome = "dropped"  # never credited, so no ledger entry
            elif stored_status == CREDITED and status in _DEAD:
                cur.execute(db.q(
                    "UPDATE mercury_injections SET status = ?, "
                    "mercury_status = ?, updated_at = ? "
                    "WHERE transaction_id = ? AND status = ?"),
                    (REVERSED, status, now, txn_id, CREDITED))
                if cur.rowcount == 1:
                    _ledger(cur, -stored_amount, "MERCURY_INJECTION_REVERSAL",
                            f"injection-reversal:{txn_id}", now)
                    outcome = "reversed"
            elif stored_status == CREDITED and amount != stored_amount:
                # Never silently rewrite credited money; drift flags it.
                outcome = "amount_mismatch"
                logger.warning("Injector: credited deposit %s amount changed",
                               mercury.mask(txn_id))
        conn.commit()
        return outcome
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    finally:
        conn.close()


def injected_net_cents() -> int:
    """Credited deposits only; pending and reversed money is not spendable."""
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q("SELECT COALESCE(SUM(amount_cents),0) FROM "
                         "mercury_injections WHERE environment = ? "
                         "AND status = ?"),
                    (mercury.mercury_env(), CREDITED))
        return int(cur.fetchone()[0])
    finally:
        conn.close()


def _jobs() -> list[dict]:
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute("SELECT idempotency_key, amount_cents, status, "
                    "created_at FROM mercury_transfer_jobs")
        return [{"idempotency_key": r[0], "amount_cents": int(r[1]),
                 "status": r[2], "created_at": r[3]} for r in cur.fetchall()]
    finally:
        conn.close()


def available_for_job(job: dict) -> int:
    """Injected cents this job may spend.

    Other active jobs reserve first, and so do QUEUED jobs created
    earlier (oldest first, so one big queue cannot deadlock the head).
    FAILED/REVERSED jobs reserve nothing. The job's own QUEUED ledger
    debit is deliberately not subtracted again here.
    """
    reserved = 0
    for other in _jobs():
        if other["idempotency_key"] == job["idempotency_key"]:
            continue
        if other["status"] in _ACTIVE or (
                other["status"] == mercury.QUEUED
                and (other["created_at"], other["idempotency_key"])
                < (job["created_at"], job["idempotency_key"])):
            reserved += other["amount_cents"]
    return injected_net_cents() - reserved


def reconciliation(mercury_available_cents: int | None = None) -> dict:
    """Injected vs spent vs Mercury. Drift is a flag, never an auto-fix."""
    injected = injected_net_cents()
    spent = sum(j["amount_cents"] for j in _jobs() if j["status"] in _SPENT)
    expected = injected - spent
    out = {"injected_net_cents": injected, "spent_cents": spent,
           "expected_source_balance_cents": expected,
           "mercury_available_cents": mercury_available_cents,
           "drift_cents": None, "drift": None}
    if mercury_available_cents is not None:
        out["drift_cents"] = mercury_available_cents - expected
        out["drift"] = out["drift_cents"] != 0
    return out


def list_injections(limit=100) -> list[dict]:
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q(f"SELECT {_COLS} FROM mercury_injections "
                         "WHERE environment = ? ORDER BY first_seen_at DESC "
                         "LIMIT ?"),
                    (mercury.mercury_env(), min(int(limit), 500)))
        return [_public(r) for r in cur.fetchall()]
    finally:
        conn.close()


def run_once() -> dict:
    """One read-only injector cycle. No secrets, no Mercury writes."""
    if mercury.validate_environment() != "production":
        raise mercury.MercuryConfigError(
            "The Injector is production only: sandbox balances are dummy "
            "money and must never enter the real ledger.")
    if not injector_enabled():
        return {"injector_enabled": False, "configured": None,
                "detail": "INJECTOR_ENABLED=false; nothing polled."}
    config = mercury.configured_accounts()
    if config is None:
        return {"injector_enabled": True, "configured": False,
                "detail": "No confirmed Mercury source account yet; "
                          "nothing polled, nothing credited."}
    mercury.init_mercury_db()
    source_id = config["source_account_id"]
    today = datetime.now(timezone.utc).date()
    start = (today - timedelta(days=lookback_days())).isoformat()
    end = (today + timedelta(days=1)).isoformat()
    transactions = []
    for page in range(_MAX_PAGES):
        batch = mercury.list_transactions(
            source_id, start=start, end=end, limit=_PAGE,
            offset=page * _PAGE)
        transactions += batch
        if len(batch) < _PAGE:
            break
    conn = db.get_conn()
    try:
        own = _own_leg_ids(conn.cursor())
    finally:
        conn.close()
    counts = {}
    for txn in transactions:
        if not txn.get("id") or mercury.dollars_to_cents(
                txn.get("amount", 0)) <= 0:
            outcome = "skipped_non_deposit"
        elif txn["id"] in own:
            outcome = "skipped_own_transfer_leg"
        else:
            outcome = _apply(txn, source_id)
        counts[outcome] = counts.get(outcome, 0) + 1
    available = None
    for account in mercury.get_accounts():
        if account.get("id") == source_id:
            available = mercury.dollars_to_cents(
                account.get("availableBalance", 0))
    summary = {"injector_enabled": True, "configured": True,
               "environment": "production",
               "source_account": mercury.mask(source_id),
               "window": {"start": start, "end": end},
               "transactions_seen": len(transactions), "outcomes": counts,
               "transfers_enabled": mercury.transfers_enabled(),
               **reconciliation(available)}
    mercury.audit("injector_run_once",
                  {"credited": counts.get("credited", 0),
                   "reversed": counts.get("reversed", 0),
                   "injected_net_cents": summary["injected_net_cents"],
                   "drift_cents": summary["drift_cents"]})
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true",
                        help="one cycle, then exit (Render cron)")
    parser.add_argument("--interval", type=int, default=300)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    while True:
        print(json.dumps(run_once(), default=str))
        if args.once:
            return
        time.sleep(max(args.interval, 30))


if __name__ == "__main__":
    main()
