"""Ledger storage for Blaze.

Money is stored only as integer cents. The database is the source of truth
for payout idempotency: a payout is claimed by inserting its idempotency key
and reserving funds in the same transaction.

These tables intentionally do not reuse the old float-based
``native_ledger`` / ``track_ledger`` tables. An existing deployment must be
migrated explicitly; nothing here guesses at the meaning of old balances.
A fresh database starts with a zero balance.
"""

from __future__ import annotations

import os
import sqlite3
import uuid
from datetime import datetime, timezone

POOL_ACCOUNT_ID = "pool_01"
CURRENCY = "USD"

# Finite payout states. SUBMITTED means Plaid accepted a transfer; it is
# NOT proof of final ACH settlement. Reconciliation is a later tranche.
RESERVED = "RESERVED"
SUBMITTING = "SUBMITTING"
SUBMITTED = "SUBMITTED"
FAILED = "FAILED"
UNKNOWN = "UNKNOWN"


class InsufficientFunds(Exception):
    pass


class IdempotencyConflict(Exception):
    pass


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def database_url() -> str | None:
    return os.getenv("DATABASE_URL") or None


def get_conn():
    url = database_url()
    if url:
        import psycopg

        return psycopg.connect(url)
    path = os.getenv(
        "BLAZE_DB_PATH",
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "blaze_ledgers.db"),
    )
    conn = sqlite3.connect(path, timeout=30, isolation_level=None)
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def q(sql: str) -> str:
    return sql.replace("?", "%s") if database_url() else sql


def _begin(conn) -> None:
    # SQLite: take the write lock up front so claim checks cannot race.
    # Postgres transactions begin implicitly; callers lock the account row.
    if not database_url():
        conn.execute("BEGIN IMMEDIATE")


def _lock_pool(cur) -> None:
    if database_url():
        cur.execute(
            q("SELECT account_id FROM ledger_accounts WHERE account_id = ? FOR UPDATE"),
            (POOL_ACCOUNT_ID,),
        )
        cur.fetchone()


def init_db() -> None:
    """Create tables if absent and a zero-balance pool. Never seeds money."""
    conn = get_conn()
    try:
        cur = conn.cursor()
        cur.execute(
            """CREATE TABLE IF NOT EXISTS ledger_accounts (
                   account_id TEXT PRIMARY KEY,
                   currency TEXT NOT NULL,
                   balance_cents BIGINT NOT NULL CHECK (balance_cents >= 0),
                   updated_at TEXT NOT NULL)"""
        )
        cur.execute(
            """CREATE TABLE IF NOT EXISTS payout_jobs (
                   idempotency_key TEXT PRIMARY KEY,
                   request_hash TEXT NOT NULL,
                   amount_cents BIGINT NOT NULL CHECK (amount_cents > 0),
                   currency TEXT NOT NULL,
                   status TEXT NOT NULL,
                   provider_authorization_id TEXT,
                   provider_transfer_id TEXT UNIQUE,
                   failure_reason TEXT,
                   created_at TEXT NOT NULL,
                   updated_at TEXT NOT NULL)"""
        )
        cur.execute(
            """CREATE TABLE IF NOT EXISTS ledger_entries (
                   entry_id TEXT PRIMARY KEY,
                   account_id TEXT NOT NULL,
                   amount_cents BIGINT NOT NULL,
                   kind TEXT NOT NULL,
                   reference TEXT NOT NULL UNIQUE,
                   created_at TEXT NOT NULL)"""
        )
        cur.execute(
            q(
                "INSERT INTO ledger_accounts (account_id, currency, balance_cents, updated_at) "
                "VALUES (?, ?, 0, ?) ON CONFLICT (account_id) DO NOTHING"
            ),
            (POOL_ACCOUNT_ID, CURRENCY, _now()),
        )
        conn.commit()
    finally:
        conn.close()


_JOB_COLS = (
    "idempotency_key, request_hash, amount_cents, currency, status, "
    "provider_authorization_id, provider_transfer_id, failure_reason, "
    "created_at, updated_at"
)


def _job_dict(row) -> dict:
    keys = [c.strip() for c in _JOB_COLS.split(",")]
    job = dict(zip(keys, row))
    job.pop("request_hash", None)
    return job


def _fetch_job(cur, key: str):
    cur.execute(
        q(f"SELECT {_JOB_COLS} FROM payout_jobs WHERE idempotency_key = ?"), (key,)
    )
    return cur.fetchone()


def get_job(key: str) -> dict | None:
    conn = get_conn()
    try:
        row = _fetch_job(conn.cursor(), key)
        return _job_dict(row) if row else None
    finally:
        conn.close()


def claim_payout(key: str, amount_cents: int, request_hash: str) -> tuple[dict, bool]:
    """Atomically claim ``key`` and reserve funds.

    Returns ``(job, created)``. Same key + same request returns the original
    job with ``created=False`` and reserves nothing further. Same key with a
    different request raises :class:`IdempotencyConflict`.
    """
    init_db()
    conn = get_conn()
    try:
        cur = conn.cursor()
        _begin(conn)
        _lock_pool(cur)
        row = _fetch_job(cur, key)
        if row is not None:
            stored_hash = row[1]
            conn.commit()
            if stored_hash != request_hash:
                raise IdempotencyConflict(key)
            return _job_dict(row), False

        cur.execute(
            q(
                "UPDATE ledger_accounts SET balance_cents = balance_cents - ?, updated_at = ? "
                "WHERE account_id = ? AND balance_cents >= ?"
            ),
            (amount_cents, _now(), POOL_ACCOUNT_ID, amount_cents),
        )
        if cur.rowcount != 1:
            conn.rollback()
            raise InsufficientFunds(key)

        now = _now()
        cur.execute(
            q(
                "INSERT INTO payout_jobs (idempotency_key, request_hash, amount_cents, "
                "currency, status, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)"
            ),
            (key, request_hash, amount_cents, CURRENCY, RESERVED, now, now),
        )
        cur.execute(
            q(
                "INSERT INTO ledger_entries (entry_id, account_id, amount_cents, kind, reference, created_at) "
                "VALUES (?, ?, ?, 'PAYOUT_RESERVATION', ?, ?)"
            ),
            (str(uuid.uuid4()), POOL_ACCOUNT_ID, -amount_cents, f"reserve:{key}", now),
        )
        row = _fetch_job(cur, key)
        conn.commit()
        return _job_dict(row), True
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    finally:
        conn.close()


def transition_job(
    key: str,
    from_statuses: tuple[str, ...],
    to_status: str,
    *,
    authorization_id: str | None = None,
    transfer_id: str | None = None,
    failure_reason: str | None = None,
    release_reservation: bool = False,
) -> dict | None:
    """Move a job only from an allowed state; optionally release funds once.

    The reservation is credited back in the same transaction and only when
    this call wins the state transition, so a replay cannot credit twice.
    """
    conn = get_conn()
    try:
        cur = conn.cursor()
        _begin(conn)
        _lock_pool(cur)
        placeholders = ",".join("?" for _ in from_statuses)
        cur.execute(
            q(
                f"UPDATE payout_jobs SET status = ?, updated_at = ?, "
                f"provider_authorization_id = COALESCE(?, provider_authorization_id), "
                f"provider_transfer_id = COALESCE(?, provider_transfer_id), "
                f"failure_reason = COALESCE(?, failure_reason) "
                f"WHERE idempotency_key = ? AND status IN ({placeholders})"
            ),
            (to_status, _now(), authorization_id, transfer_id,
             (failure_reason or None) and failure_reason[:300], key, *from_statuses),
        )
        won = cur.rowcount == 1
        row = _fetch_job(cur, key)
        if won and release_reservation and row is not None:
            amount = row[2]
            cur.execute(
                q(
                    "UPDATE ledger_accounts SET balance_cents = balance_cents + ?, updated_at = ? "
                    "WHERE account_id = ?"
                ),
                (amount, _now(), POOL_ACCOUNT_ID),
            )
            cur.execute(
                q(
                    "INSERT INTO ledger_entries (entry_id, account_id, amount_cents, kind, reference, created_at) "
                    "VALUES (?, ?, ?, 'PAYOUT_RELEASE', ?, ?)"
                ),
                (str(uuid.uuid4()), POOL_ACCOUNT_ID, amount, f"release:{key}", _now()),
            )
        conn.commit()
        return _job_dict(row) if row else None
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    finally:
        conn.close()


def fund_pool(amount_cents: int, reference: str, kind: str = "SANDBOX_FUNDING") -> bool:
    """Explicit, audited, idempotent-by-reference funding. Returns False on replay."""
    if amount_cents <= 0:
        raise ValueError("amount_cents must be positive")
    init_db()
    conn = get_conn()
    try:
        cur = conn.cursor()
        _begin(conn)
        _lock_pool(cur)
        cur.execute(q("SELECT entry_id FROM ledger_entries WHERE reference = ?"), (reference,))
        if cur.fetchone() is not None:
            conn.commit()
            return False
        cur.execute(
            q(
                "INSERT INTO ledger_entries (entry_id, account_id, amount_cents, kind, reference, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?)"
            ),
            (str(uuid.uuid4()), POOL_ACCOUNT_ID, amount_cents, kind, reference, _now()),
        )
        cur.execute(
            q(
                "UPDATE ledger_accounts SET balance_cents = balance_cents + ?, updated_at = ? "
                "WHERE account_id = ?"
            ),
            (amount_cents, _now(), POOL_ACCOUNT_ID),
        )
        conn.commit()
        return True
    finally:
        conn.close()


def balances() -> dict:
    init_db()
    conn = get_conn()
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT account_id, currency, balance_cents, updated_at FROM ledger_accounts"
        )
        accounts = [
            {"account_id": r[0], "currency": r[1], "balance_cents": r[2], "updated_at": r[3]}
            for r in cur.fetchall()
        ]
        cur.execute(f"SELECT {_JOB_COLS} FROM payout_jobs ORDER BY created_at DESC LIMIT 20")
        return {"accounts": accounts, "recent_payouts": [_job_dict(r) for r in cur.fetchall()]}
    finally:
        conn.close()
