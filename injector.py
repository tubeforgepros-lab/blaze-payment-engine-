"""Blaze Injector: the authoritative depositor. Read-only.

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

Authoritative depositor, at scale: this module is the ONLY production
ledger credit path (enforced in db.insert_ledger_entry, audit there),
deposit orders live in deposit_intents.py (orders, never money),
providers in deposit_providers.py (Mercury detection real and
read-only; external pull an honest disabled stub), and pool_balance()
is the vault view -- held/available/reserved/pending/spent, BIGINT
cents, no holding limit, dollars in the owner's Mercury account.
Cycles take a cross-process lock, stream pages, retry bounded
transient read failures, and record metrics (injector_cycles).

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
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

import db
import deposit_intents
import deposit_providers
import mercury

logger = logging.getLogger("blaze.injector")

# The one named funding source for all production Blaze money
# (money_sources.py registry). Arrival rails -- Stripe, direct
# deposit, invoice -- credit nothing; transfers and movements draw
# only on this pool.
SOURCE = "mercury_injector_pool"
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
# Mercury documents limit 1-1000; pages are processed as they arrive,
# so memory is one page however large the account history grows.
_DEFAULT_PAGE = 1000
_DEFAULT_MAX_PAGES = 20
_CYCLE_LOCK = 727273  # Postgres advisory lock key, one cycle at a time


def injector_enabled() -> bool:
    raw = (os.getenv("INJECTOR_ENABLED") or "true").strip().lower()
    if raw in ("true", "1", "yes"):
        return True
    if raw in ("false", "0", "no"):
        return False
    raise mercury.MercuryConfigError("INJECTOR_ENABLED must be true or false.")


def lookback_days() -> int:
    return mercury._positive_env("INJECTOR_LOOKBACK_DAYS", 365)


def page_size() -> int:
    size = mercury._positive_env("INJECTOR_PAGE_SIZE", _DEFAULT_PAGE)
    if size > 1000:
        raise mercury.MercuryConfigError(
            "INJECTOR_PAGE_SIZE must be 1-1000 (Mercury's documented limit).")
    return size


def max_pages() -> int:
    return mercury._positive_env("INJECTOR_MAX_PAGES", _DEFAULT_MAX_PAGES)


def _nonnegative_env(name, default):
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        value = int(raw)
    except ValueError:
        raise mercury.MercuryConfigError(f"{name} is not an integer.")
    if value < 0:
        raise mercury.MercuryConfigError(f"{name} must not be negative.")
    return value


def read_attempts() -> int:
    return mercury._positive_env("INJECTOR_READ_MAX_ATTEMPTS", 3)


def _with_retries(read, *, sleep=time.sleep, jitter=random.uniform):
    """Bounded retry for idempotent provider READS only.

    MercuryUnknown (network, 409, 429, 5xx) is transient for a read;
    MercuryRejected (400/401/403/404/422) and config errors will not
    heal by asking again, so they surface at once. Exponential backoff
    with jitter, capped. Transfers are never retried anywhere.
    """
    base = _nonnegative_env("INJECTOR_READ_BACKOFF_BASE_MS", 500) / 1000
    cap = _nonnegative_env("INJECTOR_READ_BACKOFF_MAX_MS", 8000) / 1000
    attempts = read_attempts()
    for attempt in range(1, attempts + 1):
        try:
            return read()
        except mercury.MercuryUnknown:
            if attempt == attempts:
                raise
            delay = min(base * 2 ** (attempt - 1), cap)
            sleep(delay + jitter(0, delay / 4))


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
    # Internal transfer legs AND movement transactions (plus a movement
    # fee transaction when Mercury names one, e.g. the $15 international
    # wire 'ours' fee): a sent ACH Blaze made must not be counted as an
    # external outflow on top of its spent hold. IDs learned late (an
    # approval matched by requestId after the injector saw it) go
    # through _exclude_own_leg exactly like a late transfer leg.
    ids = set()
    cur.execute("SELECT debit_transaction_id, credit_transaction_id "
                "FROM mercury_transfer_jobs")
    ids |= {x for row in cur.fetchall() for x in row if x}
    cur.execute("SELECT provider_transaction_id, "
                "provider_fee_transaction_id FROM movement_orders")
    ids |= {x for row in cur.fetchall() for x in row if x}
    return ids


def _ledger(cur, amount_cents, kind, reference, now) -> None:
    # The only via_injector=True caller in the repo: production credits
    # exist only here (db.insert_ledger_entry authority note).
    db.insert_ledger_entry(cur, _ledger_account(), amount_cents, kind,
                           reference, now, via_injector=True)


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


def _apply(txn: dict, source_id: str) -> tuple[str, bool]:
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
            return "direction_mismatch", False
        cur.execute(db.q(f"SELECT {cols} FROM {table} "
                         "WHERE transaction_id = ?"), (txn_id,))
        row = cur.fetchone()
        outcome, settled = "unchanged", False
        if row is None:
            if status not in ("pending", "sent"):
                conn.commit()
                return "ignored", False  # dead on arrival: no money moved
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
                if amount > 0:  # same txn: order settles iff credit does
                    settled = deposit_intents.settle_for_deposit(
                        cur, txn_id, amount, now)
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
                    if amount > 0:
                        settled = deposit_intents.settle_for_deposit(
                            cur, txn_id, amount, now)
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
                    if stored_amount > 0:
                        deposit_intents.fail_for_transaction(
                            cur, txn_id, "Settling deposit was reversed "
                            "or failed at Mercury.", now)
                    outcome = "reversed"
            elif stored_status == d["applied"] and amount != stored_amount:
                # Never silently rewrite applied money; drift flags it.
                outcome = "amount_mismatch"
                logger.warning("Injector: applied transaction %s amount changed",
                               mercury.mask(txn_id))
        conn.commit()
        return outcome, settled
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
                deposit_intents.fail_for_transaction(
                    cur, txn_id, "Settling transaction was a Blaze own "
                    "transfer leg, not a deposit.", now)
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


def _hold_cents(statuses, *, movements_only=False, exclude_key=None) -> int:
    """Shared-pool holds (mercury_holds). movements_only joins
    movement_orders; keys are one namespace, so a hold is never both."""
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        ph = ",".join("?" for _ in statuses)
        sql = ("SELECT COALESCE(SUM(h.amount_cents),0) FROM mercury_holds h "
               + ("JOIN movement_orders m ON m.idempotency_key = "
                  "h.idempotency_key " if movements_only else "")
               + f"WHERE h.environment = ? AND h.status IN ({ph})")
        args = [mercury.mercury_env(), *statuses]
        if exclude_key is not None:
            sql += " AND h.idempotency_key != ?"; args.append(exclude_key)
        cur.execute(db.q(sql), tuple(args))
        return int(cur.fetchone()[0])
    finally:
        conn.close()


def available_for_movement(key: str) -> int:
    """Injected cents this movement may spend: injected net minus EVERY
    other ACTIVE/SPENT hold in the shared pool, internal transfer jobs
    (QUEUED included -- conservatively, whatever their age) and other
    movements alike. The movement's own hold is not subtracted."""
    return injected_net_cents() - _hold_cents(
        (mercury.HOLD_ACTIVE, mercury.HOLD_SPENT), exclude_key=key)


def available_for_job(job: dict) -> int:
    """Injected cents this job may spend.

    Other active jobs reserve first, and so do QUEUED jobs created
    earlier (oldest first, so one big queue cannot deadlock the head).
    FAILED/REVERSED jobs reserve nothing. The job's own QUEUED ledger
    debit is deliberately not subtracted again here. Movement holds
    (ACTIVE/SPENT, amount+fee) always reserve too, so an approved ACH
    and an internal transfer can never spend the same injected dollar
    in either direction (available_for_movement is the mirror).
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
    reserved += _hold_cents((mercury.HOLD_ACTIVE, mercury.HOLD_SPENT),
                            movements_only=True)
    return injected_net_cents() - reserved


def reconciliation(mercury_available_cents: int | None = None) -> dict:
    """Deposits + outflows - Blaze spent vs Mercury. Remaining drift
    is a flag for a human, never an auto-fix."""
    deposits, outflows = injected_deposits_cents(), external_outflows_cents()
    injected = deposits + outflows
    # Transfer jobs as before (semantics/tests unchanged) PLUS spent
    # movement holds (SUBMITTED/SETTLED/UNKNOWN/AWAITING_TRANSACTION,
    # amount+fee). UNKNOWN counts spent until proven otherwise.
    spent = (sum(j["amount_cents"] for j in _jobs() if j["status"] in _SPENT)
             + _hold_cents((mercury.HOLD_SPENT,), movements_only=True))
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


def pool_balance() -> dict:
    """The pool/vault view. Accounting, honestly labelled.

    "Held" dollars sit in the owner's confirmed Mercury account; Blaze
    is not a bank and holds no dollars itself. What Blaze owns is the
    authoritative ledger of them: every credited cent came from a real
    settled deposit this module saw, and there is NO holding limit --
    money columns are BIGINT cents (signed 64-bit in Postgres and
    SQLite alike), and the $1 production defaults are configurable
    per-transfer/daily TRANSFER caps, separate from deposit-order caps
    and from holding. Capacity to account for a large balance is not
    money present, and holding other people's money would need a
    provider and compliance this code does not claim.

    held = credited deposits + external outflows (negative) - spent
    (SUBMITTED/SETTLED/UNKNOWN holds; UNKNOWN counts spent until proven
    otherwise). available = held - reserved (QUEUED/SUBMITTING holds),
    and can go negative if jobs were queued ahead of deposits -- shown,
    not clamped. Pending deposits/outflows are visible, never spendable.
    """
    if mercury.validate_environment() != "production":
        raise mercury.MercuryConfigError(
            "The pool is production only: sandbox balances are dummy money.")
    deposits = injected_deposits_cents()
    outflows = external_outflows_cents()
    totals = mercury.hold_totals()
    cents = lambda status: totals.get(status, {}).get("amount_cents", 0)
    reserved, spent = cents(mercury.HOLD_ACTIVE), cents(mercury.HOLD_SPENT)
    held = deposits + outflows - spent
    return {"source": SOURCE, "sole_funding_source": True,
            "currency": db.CURRENCY, "environment": "production",
            "holding_limit_cents": None,
            "held_cents": held,
            "available_cents": held - reserved,
            "reserved_cents": reserved,
            "pending_deposits_cents": _sum("mercury_injections", PENDING),
            "pending_outflows_cents": _sum("mercury_external_outflows",
                                           PENDING),
            "pending_spendable": False,
            "spent_cents": spent,
            "released_holds_cents": cents(mercury.HOLD_RELEASED),
            "credited_deposits_cents": deposits,
            "external_outflows_cents": outflows,
            "injected_net_cents": deposits + outflows,
            "holds_by_status": totals,
            # Separate knobs, shown together so nobody conflates them:
            "transfer_caps": {
                "max_transfer_cents": mercury.max_transfer_cents(),
                "daily_max_cents": mercury.daily_max_cents(),
                "transfers_enabled": mercury.transfers_enabled()},
            "deposit_order_caps": {
                "max_intent_cents": deposit_intents.max_intent_cents(),
                "daily_intent_max_cents":
                    deposit_intents.daily_intent_cents()}}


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


class _CycleLock:
    """One Injector cycle at a time, across processes.

    Postgres: nonblocking session advisory lock on a dedicated
    connection held for the whole cycle. SQLite (local dev): a
    nonblocking flock beside the database file -- a write lock would
    block the cycle's own per-transaction writes. Losing callers skip;
    idempotent credits make a skipped cycle harmless.
    """

    def __init__(self, conn=None, handle=None):
        self.conn, self.handle = conn, handle

    def release(self) -> None:
        try:
            if self.conn is not None:
                self.conn.cursor().execute(
                    db.q("SELECT pg_advisory_unlock(?)"), (_CYCLE_LOCK,))
                self.conn.commit()
                self.conn.close()
            if self.handle is not None:
                self.handle.close()  # closing drops the flock
        except Exception:
            pass


def _acquire_cycle_lock() -> _CycleLock | None:
    if db.database_url():
        conn = db.get_conn()
        cur = conn.cursor()
        cur.execute(db.q("SELECT pg_try_advisory_lock(?)"), (_CYCLE_LOCK,))
        if not cur.fetchone()[0]:
            conn.close()
            return None
        conn.commit()  # session lock survives; do not idle in a txn
        return _CycleLock(conn=conn)
    import fcntl
    path = db.sqlite_path()
    handle = open("/tmp/blaze-injector.lock" if path == ":memory:"
                  else path + ".injector.lock", "a+")
    try:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        handle.close()
        return None
    return _CycleLock(handle=handle)


def _record_cycle(status, started, t0, *, seen=0, settled=0, drift=None,
                  outcomes=None, error=None) -> None:
    """Metrics row: counts/timings/error class only, never secrets."""
    try:
        conn = db.get_conn()
        try:
            conn.cursor().execute(db.q(
                "INSERT INTO injector_cycles (cycle_id, environment, "
                "status, started_at, finished_at, duration_ms, "
                "transactions_seen, intents_settled, drift_cents, "
                "outcomes, error_class) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"),
                (str(uuid.uuid4()), mercury.mercury_env(), status, started,
                 db._now(), int((time.monotonic() - t0) * 1000), seen,
                 settled, drift, json.dumps(outcomes or {}, sort_keys=True),
                 type(error).__name__ if error else None))
            conn.commit()
        finally:
            conn.close()
    except Exception:  # metrics must never break or mask a cycle
        logger.exception("Injector cycle metrics write failed")


def recent_cycles(limit=10) -> list[dict]:
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q(
            "SELECT status, started_at, finished_at, duration_ms, "
            "transactions_seen, intents_settled, drift_cents, outcomes, "
            "error_class FROM injector_cycles WHERE environment = ? "
            "ORDER BY started_at DESC, cycle_id DESC LIMIT ?"),
            (mercury.mercury_env(), min(int(limit), 100)))
        keys = ("status", "started_at", "finished_at", "duration_ms",
                "transactions_seen", "intents_settled", "drift_cents",
                "outcomes", "error_class")
        out = []
        for row in cur.fetchall():
            d = dict(zip(keys, row))
            d["outcomes"] = json.loads(d["outcomes"] or "{}")
            out.append(d)
        return out
    finally:
        conn.close()


def health() -> dict:
    """Operator health/metrics. No provider call, no secrets."""
    if mercury.validate_environment() != "production":
        raise mercury.MercuryConfigError(
            "The Injector is production only: sandbox balances are "
            "dummy money.")
    cycles = recent_cycles()
    pull = deposit_providers.ExternalPullProvider
    return {"injector_enabled": injector_enabled(),
            "transfers_enabled": mercury.transfers_enabled(),
            "environment": "production",
            "provider": deposit_providers.MercuryDetectionProvider.name,
            "external_pull": {"enabled": pull.enabled(),
                              "credentials_configured":
                                  pull.credentials_configured(),
                              "implemented": False},
            "page_size": page_size(), "max_pages": max_pages(),
            "lookback_days": lookback_days(),
            "last_cycle": cycles[0] if cycles else None,
            "recent_cycles": cycles,
            "deposit_intents_by_status": deposit_intents.counts_by_status(),
            "pool": pool_balance(),
            **reconciliation()}


def run_once(provider=None) -> dict:
    """One read-only injector cycle. No secrets, no Mercury writes.

    Pages are streamed (processed, then dropped), reads retry bounded
    transient failures, and a second concurrent cycle skips on the
    cycle lock instead of racing credits.
    """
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
    started, t0 = db._now(), time.monotonic()
    lock = _acquire_cycle_lock()
    if lock is None:
        _record_cycle("SKIPPED", started, t0)
        return {"injector_enabled": True, "configured": True,
                "environment": "production", "skipped": True,
                "transfers_enabled": mercury.transfers_enabled(),
                "detail": "Another Injector cycle is in progress; "
                          "skipped, nothing credited twice."}
    try:
        summary = _cycle(provider or
                         deposit_providers.MercuryDetectionProvider(),
                         config)
    except Exception as exc:
        _record_cycle("FAILED", started, t0, error=exc)
        raise
    finally:
        lock.release()
    _record_cycle("OK", started, t0, seen=summary["transactions_seen"],
                  settled=summary["intents_settled"],
                  drift=summary["drift_cents"],
                  outcomes=summary["outcomes"])
    return summary


def _cycle(provider, config) -> dict:
    source_id = config["source_account_id"]
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        deposit_intents.sweep(cur, promote=True)  # expire, then watch
        own = _own_leg_ids(cur)
        conn.commit()
    finally:
        conn.close()
    today = datetime.now(timezone.utc).date()
    start = (today - timedelta(days=lookback_days())).isoformat()
    end = (today + timedelta(days=1)).isoformat()
    size, pages = page_size(), max_pages()
    counts, seen, settled, pages_read, truncated = {}, 0, 0, 0, False
    for page in range(pages):
        batch = _with_retries(lambda page=page: provider.list_settlement_page(
            account_id=source_id, start=start, end=end, limit=size,
            offset=page * size))
        pages_read += 1
        seen += len(batch)
        for txn in batch:  # one page in memory, however big the history
            if not txn.get("id") or mercury.dollars_to_cents(
                    txn.get("amount", 0)) == 0:
                outcome = "skipped_zero_or_unidentified"
            elif txn["id"] in own:
                # Both legs: Blaze spending is already counted as jobs, so
                # its debit must not also reduce injected net.
                outcome = _exclude_own_leg(txn["id"])
            else:
                outcome, did_settle = _apply(txn, source_id)
                settled += bool(did_settle)
            counts[outcome] = counts.get(outcome, 0) + 1
        if len(batch) < size:
            break
        truncated = page == pages - 1  # full last page: more may exist
    if truncated:
        logger.warning("Injector: INJECTOR_MAX_PAGES reached; raise it "
                       "or shorten INJECTOR_LOOKBACK_DAYS")
    available = _with_retries(
        lambda: provider.available_balance_cents(source_id))
    summary = {"injector_enabled": True, "configured": True,
               "environment": "production", "provider": provider.name,
               "source_account": mercury.mask(source_id),
               "window": {"start": start, "end": end},
               "transactions_seen": seen, "pages_read": pages_read,
               "truncated": truncated, "outcomes": counts,
               "intents_settled": settled,
               "transfers_enabled": mercury.transfers_enabled(),
               **reconciliation(available)}
    mercury.audit("injector_run_once",
                  {"credited": counts.get("credited", 0),
                   "outflow_recorded": counts.get("outflow_recorded", 0),
                   "reversed": counts.get("reversed", 0),
                   "intents_settled": settled,
                   "injected_net_cents": summary["injected_net_cents"],
                   "drift_cents": summary["drift_cents"]})
    return summary


def run_forever(interval=300, *, max_cycles=None, sleep=time.sleep,
                cycle=None) -> None:
    """Interval loop that survives cycle errors, backing off (capped)
    on consecutive failures and resetting on success. A dead poller
    that looks alive is worse than a loud one, so errors are logged
    and recorded as FAILED cycles by run_once itself."""
    cycle = cycle or run_once
    failures, done = 0, 0
    while max_cycles is None or done < max_cycles:
        try:
            print(json.dumps(cycle(), default=str))
            failures = 0
            delay = interval
        except Exception:
            logger.exception("Injector cycle failed; loop continues")
            failures += 1
            delay = min(interval * 2 ** failures, 3600)
        done += 1
        if max_cycles is None or done < max_cycles:
            sleep(delay)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true",
                        help="one cycle, then exit (Render cron)")
    parser.add_argument("--interval", type=int, default=300)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    if args.once:
        print(json.dumps(run_once(), default=str))
        return
    run_forever(max(args.interval, 30))


if __name__ == "__main__":
    main()
