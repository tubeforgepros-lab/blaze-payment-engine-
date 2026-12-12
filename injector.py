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
2. Blaze's own transfer legs are excluded by transaction ID, in either
   direction, so Blaze can never re-inject or double-count its own money.
   Positive amounts are deposits; negative amounts are EXTERNAL
   OUTFLOWS (manual withdrawals, fees, payments Blaze never made).
   Counting only deposits would lie: an account that received $26 and
   spent $26 before Blaze first looked has $0, not $26 spendable.
3. status "pending" is recorded but NOT counted either way (pending
   amounts can change or vanish). status "sent" is applied: the
   mercury_injections / mercury_external_outflows row and the ledger
   entry commit in ONE database transaction, and transaction_id is the
   primary key, so re-polling never double-counts. Injected net is
   credited deposits PLUS recorded outflows (negative cents).
4. An applied deposit or outflow Mercury later reports reversed/failed/
   cancelled/blocked gets one compensating ledger entry of the opposite
   sign (never a delete, never a rewrite of history).
5. Reconcile: Mercury available balance vs injected-net-minus-Blaze-
   spent. Any remaining difference is flagged as drift, never silently
   "fixed" -- money older than the lookback, unseen movements or an
   amount Mercury changed after applying show up here for a human.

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
CREDITED = "CREDITED"  # sent deposit, in the ledger exactly once
RECORDED = "RECORDED"  # sent external outflow, in the ledger exactly once
REVERSED = "REVERSED"  # was applied, compensating entry written
OWN_TRANSFER = "OWN_TRANSFER"  # later learned to be a Blaze leg; corrected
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


_OUT_COLS = _COLS.replace("credited_at", "recorded_at")


def _public(row, cols=_COLS) -> dict:
    """Masked: no full transaction or account IDs, no counterparty."""
    d = dict(zip([c.strip() for c in cols.split(",")], row))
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


# One state machine, two directions. Table/column/kind names below are
# fixed code constants, never caller input.
_DIRECTIONS = {
    "deposit": {"table": "mercury_injections",
                "other": "mercury_external_outflows", "cols": _COLS,
                "stamp": "credited_at", "applied": CREDITED,
                "outcome": "credited", "pending": "pending",
                "kind": "MERCURY_INJECTION",
                "reversal_kind": "MERCURY_INJECTION_REVERSAL",
                "ref": "injection", "reversal_ref": "injection-reversal"},
    "outflow": {"table": "mercury_external_outflows",
                "other": "mercury_injections", "cols": _OUT_COLS,
                "stamp": "recorded_at", "applied": RECORDED,
                "outcome": "outflow_recorded", "pending": "pending_outflow",
                "kind": "MERCURY_EXTERNAL_OUTFLOW",
                "reversal_kind": "MERCURY_EXTERNAL_OUTFLOW_REVERSAL",
                "ref": "external-outflow",
                "reversal_ref": "external-outflow-reversal"},
}


def _apply(txn: dict, source_id: str) -> str:
    """One deposit or external outflow, one DB transaction.

    Amount keeps Mercury's sign: deposits positive, outflows negative,
    so the ledger entry and the compensating reversal (-stored) are
    correct in both directions. History is append-only.
    """
    txn_id, status = txn["id"], str(txn.get("status") or "")
    amount = mercury.dollars_to_cents(txn.get("amount", 0))
    d = _DIRECTIONS["deposit" if amount > 0 else "outflow"]
    table, cols = d["table"], d["cols"]
    now = db._now()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        db._begin(conn)
        if db.database_url():
            cur.execute("SELECT pg_advisory_xact_lock(727272)")
        cur.execute(db.q(f"SELECT 1 FROM {d['other']} "
                         "WHERE transaction_id = ?"), (txn_id,))
        if cur.fetchone() is not None:
            # Same Mercury ID already applied in the other direction.
            # A sign flip is never guessed at; drift flags it.
            conn.commit()
            logger.warning("Injector: transaction %s changed direction",
                           mercury.mask(txn_id))
            return "direction_mismatch"
        cur.execute(db.q(f"SELECT {cols} FROM {table} "
                         "WHERE transaction_id = ?"), (txn_id,))
        row = cur.fetchone()
        outcome = "unchanged"
        if row is None:
            if status not in ("pending", "sent"):
                conn.commit()
                return "ignored"  # dead on arrival: never moved money
            applied = status == "sent"
            cur.execute(db.q(
                f"INSERT INTO {table} ({cols}) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"),
                (txn_id, mercury.mercury_env(), source_id, amount,
                 d["applied"] if applied else PENDING, status,
                 txn.get("kind"), txn.get("createdAt"), txn.get("postedAt"),
                 now, now, now if applied else None))
            if applied:
                _ledger(cur, amount, d["kind"], f"{d['ref']}:{txn_id}", now)
            outcome = d["outcome"] if applied else d["pending"]
        else:
            stored_amount, stored_status = int(row[3]), row[4]
            if stored_status == PENDING and status == "sent":
                # Apply the FINAL sent amount; pending amounts can move.
                cur.execute(db.q(
                    f"UPDATE {table} SET amount_cents = ?, "
                    f"status = ?, mercury_status = ?, provider_posted_at = ?, "
                    f"updated_at = ?, {d['stamp']} = ? "
                    "WHERE transaction_id = ? AND status = ?"),
                    (amount, d["applied"], status, txn.get("postedAt"),
                     now, now, txn_id, PENDING))
                if cur.rowcount == 1:
                    _ledger(cur, amount, d["kind"],
                            f"{d['ref']}:{txn_id}", now)
                    outcome = d["outcome"]
            elif stored_status == PENDING and status == "pending":
                cur.execute(db.q(
                    f"UPDATE {table} SET amount_cents = ?, "
                    "updated_at = ? WHERE transaction_id = ? AND status = ?"),
                    (amount, now, txn_id, PENDING))
            elif stored_status == PENDING and status in _DEAD:
                cur.execute(db.q(
                    f"UPDATE {table} SET status = ?, "
                    "mercury_status = ?, updated_at = ? "
                    "WHERE transaction_id = ? AND status = ?"),
                    (REVERSED, status, now, txn_id, PENDING))
                outcome = "dropped"  # never counted, so no ledger entry
            elif stored_status == d["applied"] and status in _DEAD:
                cur.execute(db.q(
                    f"UPDATE {table} SET status = ?, "
                    "mercury_status = ?, updated_at = ? "
                    "WHERE transaction_id = ? AND status = ?"),
                    (REVERSED, status, now, txn_id, d["applied"]))
                if cur.rowcount == 1:
                    # Opposite sign either way: deposit reversal debits,
                    # outflow reversal credits the money back.
                    _ledger(cur, -stored_amount, d["reversal_kind"],
                            f"{d['reversal_ref']}:{txn_id}", now)
                    outcome = "reversed"
            elif stored_status == d["applied"] and amount != stored_amount:
                # Never silently rewrite applied money; drift flags it.
                outcome = "amount_mismatch"
                logger.warning("Injector: applied transaction %s amount changed",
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

def _exclude_own_leg(txn_id: str) -> str:
    """A leg can be seen before its ID is known (crash/UNKNOWN, resolved
    later). Jobs already count Blaze spending, so an earlier injection
    or outflow for that ID gets one compensating entry, never a delete."""
    now, conn = db._now(), db.get_conn()
    try:
        cur = conn.cursor(); db._begin(conn)
        if db.database_url():
            cur.execute("SELECT pg_advisory_xact_lock(727272)")
        outcome = "skipped_own_transfer_leg"
        for d in _DIRECTIONS.values():
            cur.execute(db.q(f"SELECT amount_cents, status FROM {d['table']} "
                             "WHERE transaction_id = ?"), (txn_id,))
            row = cur.fetchone()
            if row is None or row[1] not in (PENDING, d["applied"]):
                continue
            cur.execute(db.q(f"UPDATE {d['table']} SET status = ?, "
                             "updated_at = ? WHERE transaction_id = ? "
                             "AND status = ?"),
                        (OWN_TRANSFER, now, txn_id, row[1]))
            if cur.rowcount == 1 and row[1] == d["applied"]:
                _ledger(cur, -int(row[0]), "MERCURY_OWN_LEG_CORRECTION",
                        f"own-leg-correction:{txn_id}", now)
                outcome = "own_leg_corrected"
        conn.commit(); return outcome
    except Exception:
        try: conn.rollback()
        except Exception: pass
        raise
    finally:
        conn.close()


def _sum(table: str, status: str) -> int:
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q(f"SELECT COALESCE(SUM(amount_cents),0) FROM {table} "
                         "WHERE environment = ? AND status = ?"),
                    (mercury.mercury_env(), status))
        return int(cur.fetchone()[0])
    finally:
        conn.close()


def injected_deposits_cents() -> int:
    """Credited deposits only; pending/reversed money is not spendable."""
    return _sum("mercury_injections", CREDITED)


def external_outflows_cents() -> int:
    """Recorded non-Blaze outflows, as NEGATIVE cents (0 if none)."""
    return _sum("mercury_external_outflows", RECORDED)


def injected_net_cents() -> int:
    """Truthful spendable base: deposits that arrived, minus money that
    left outside Blaze. $26 in and $26 out is 0, however old it is.
    Can be negative if outflows are seen without their (pre-lookback)
    deposits; that blocks spending and surfaces as drift, by design."""
    return injected_deposits_cents() + external_outflows_cents()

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
    """Deposits + outflows - Blaze spent vs Mercury. Remaining drift
    is a flag for a human, never an auto-fix."""
    deposits, outflows = injected_deposits_cents(), external_outflows_cents()
    injected = deposits + outflows
    spent = sum(j["amount_cents"] for j in _jobs() if j["status"] in _SPENT)
    expected = injected - spent
    out = {"injected_net_cents": injected,
           "injected_deposits_cents": deposits,
           "external_outflows_cents": outflows, "spent_cents": spent,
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


def list_external_outflows(limit=100) -> list[dict]:
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q(f"SELECT {_OUT_COLS} FROM mercury_external_outflows "
                         "WHERE environment = ? ORDER BY first_seen_at DESC "
                         "LIMIT ?"),
                    (mercury.mercury_env(), min(int(limit), 500)))
        return [_public(r, _OUT_COLS) for r in cur.fetchall()]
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
                txn.get("amount", 0)) == 0:
            outcome = "skipped_zero_or_unidentified"
        elif txn["id"] in own:
            # Both legs: Blaze spending is already counted as jobs, so
            # its debit must not also reduce injected net.
            outcome = _exclude_own_leg(txn["id"])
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
                   "outflow_recorded": counts.get("outflow_recorded", 0),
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
