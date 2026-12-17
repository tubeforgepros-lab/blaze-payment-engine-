"""Ledger storage for Blaze.

Money is stored only as integer cents. The database is the source of truth
for payout idempotency: a payout is claimed by inserting its idempotency key
and reserving funds in the same transaction.

These tables intentionally do not reuse the old float-based
``native_ledger`` / ``track_ledger`` tables. An existing deployment must be
migrated explicitly; nothing here guesses at the meaning of old balances.
A fresh database starts with a zero balance.

Gelgem's dual design, clean: Layer 1 (native / balance) is
``ledger_accounts`` + ``ledger_entries`` + persisted double-entry
``journal_lines`` (same transaction, journal_chart.py); Layer 2
(track / tracking) is the payout/Mercury job, movement and injection
records (dual_ledger.py); orchestration is the integration loop and
the existing worker. The journal records entries that already exist;
it credits nothing and is never a source of money.
"""

from __future__ import annotations

import hashlib
import os
import sqlite3
import uuid
from datetime import datetime, timezone

import journal_chart

POOL_ACCOUNT_ID = "pool_01"
CURRENCY = "USD"

# Finite payout states. SUBMITTED means Plaid accepted a transfer; it is
# NOT proof of final ACH settlement (see reconciliation.py).
RESERVED = "RESERVED"
SUBMITTING = "SUBMITTING"
SUBMITTED = "SUBMITTED"  # Plaid: pending
POSTED = "POSTED"        # Plaid: posted to the ACH network
SETTLED = "SETTLED"      # Plaid: settled (a credit can still be returned)
RETURNED = "RETURNED"    # Plaid: returned; reservation released exactly once
FAILED = "FAILED"        # definite rejection / Plaid failed or cancelled
UNKNOWN = "UNKNOWN"

# Jobs reconciliation may still move. SETTLED is included only so a later
# ACH return is caught; it can never move backwards.
RECONCILABLE = (SUBMITTED, POSTED, SETTLED, UNKNOWN)


class InsufficientFunds(Exception):
    pass


class IdempotencyConflict(Exception):
    pass


class LedgerCreditRefused(Exception):
    """A production ledger credit was attempted outside the Injector."""


class DatabaseConfigError(RuntimeError):
    """Production has no DATABASE_URL; SQLite is refused, not used."""


# --- ledger credit authority ---------------------------------------------
# Audited ledger_entries writers (2026-12-11, every .py in this repo):
#   db.claim_payout      PAYOUT_RESERVATION  negative, Plaid sandbox pool
#   db.transition_job    PAYOUT_RELEASE      POSITIVE, Plaid sandbox only
#   db.fund_pool         SANDBOX_FUNDING     POSITIVE, fake sandbox money
#   mercury.create_job   MERCURY_*_QUEUED    negative (a job that fails is
#                        released by STATUS in injector.available_for_job,
#                        never by a compensating positive entry)
#   injector._ledger     deposits/outflows/reversals/own-leg corrections
#   movements.approve_order  MERCURY_MOVEMENT_APPROVED  negative only
#                        (amount+fee hold; releases are by hold status,
#                        never a positive entry). mercury_services
#                        (recipients/invoices/webhooks) writes no entries:
#                        an invoice or webhook never credits the ledger.
# test_pipeline is a disabled stub (the other legacy scripts were
# deleted 2026-12-11); tasks, reconciliation,
# server and mercury_worker write no entries themselves (reconciliation
# and server only reach db.transition_job / db.fund_pool above, and all
# Plaid/sandbox routes are refused in production anyway).
#
# So in production the Injector is the ONLY credit authority, enforced
# here rather than trusted to routes: every writer goes through
# insert_ledger_entry, and a positive production entry needs both an
# Injector kind and via_injector=True, which only injector.py passes.
# That stops accidents and stray call paths (including fund_pool spoofing
# an Injector kind); it is not a security boundary against code already
# running in this process, and is not claimed to be.
_INJECTOR_SIGNS = {  # kind -> required sign of amount_cents (0 = either)
    "MERCURY_INJECTION": 1,                     # sent real deposit
    "MERCURY_EXTERNAL_OUTFLOW": -1,             # sent non-Blaze outflow
    "MERCURY_INJECTION_REVERSAL": -1,           # deposit later reversed
    "MERCURY_EXTERNAL_OUTFLOW_REVERSAL": 1,     # outflow money came back
    "MERCURY_OWN_LEG_CORRECTION": 0,            # late-learned Blaze leg
    # Settled Blaze internal transfer between enrolled accounts: the
    # source hold is already SPENT, so this moves held, creates none.
    "MERCURY_INTERNAL_CREDIT": 1,
    "MERCURY_INTERNAL_CREDIT_REVERSAL": -1,
}
PRODUCTION_CREDIT_KINDS = frozenset(
    k for k, sign in _INJECTOR_SIGNS.items() if sign >= 0)


def production_deployment() -> bool:
    """Env only (db must not import mercury): MERCURY_ENV or
    ENVIRONMENT saying production, case-insensitively."""
    return any((os.getenv(name) or "").strip().lower() == "production"
               for name in ("MERCURY_ENV", "ENVIRONMENT"))


def production_ledger() -> bool:
    """A production deployment, or any non-sandbox Plaid setting,
    makes this a real-money ledger."""
    return (production_deployment()
            or (os.getenv("PLAID_ENV") or "sandbox").strip().lower() != "sandbox")


def _mercury_account_ref(account_id) -> str | None:
    """Same opaque ref as mercury.account_ref (db must not import
    mercury); the full Mercury account ID is never stored here."""
    if not account_id:
        return None
    return hashlib.sha256(
        f"blaze-mercury:{account_id}".encode()).hexdigest()[:16]


def _insert_journal_lines(cur, entry_id, account_id, amount_cents, kind,
                          created_at, mercury_account_ref=None) -> int:
    lines = journal_chart.lines_for(kind, amount_cents)
    if lines is None:
        raise LedgerCreditRefused(
            f"Ledger kind {kind!r} has no journal mapping; refusing "
            "to guess its bookkeeping meaning.")
    inserted = 0
    for line_no, code, debit, credit in lines:
        cur.execute(
            q("INSERT INTO journal_lines (line_id, ledger_entry_id, "
              "ledger_account_id, line_no, account_code, "
              "mercury_account_ref, debit_cents, credit_cents, "
              "created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) "
              "ON CONFLICT (ledger_entry_id, line_no) DO NOTHING"),
            (str(uuid.uuid4()), entry_id, account_id, line_no, code,
             mercury_account_ref, debit, credit, created_at))
        inserted += max(cur.rowcount, 0)
    return inserted


def insert_ledger_entry(cur, account_id, amount_cents, kind, reference,
                        now=None, *, via_injector: bool = False,
                        mercury_account_id=None) -> None:
    """The single ledger_entries writer. See the authority note above.

    Layer 1, written together: the entry and its balanced journal
    lines commit or roll back in the caller's one transaction. An
    unknown kind is refused before anything is written (every kind
    this repo writes is mapped in journal_chart.py, so no legitimate
    write breaks; a custom fund_pool kind is no longer accepted).
    ``mercury_account_id`` is stored only as its opaque ref.
    """
    amount_cents = int(amount_cents)
    if amount_cents == 0:
        raise LedgerCreditRefused("Zero-cent ledger entries are refused.")
    if via_injector:
        sign = _INJECTOR_SIGNS.get(kind)
        if sign is None or (sign and (amount_cents > 0) != (sign > 0)):
            raise LedgerCreditRefused(
                f"{kind} is not an Injector entry of this sign.")
    elif amount_cents > 0 and production_ledger():
        raise LedgerCreditRefused(
            "Production ledger credits come only from the Injector "
            f"(real settled deposits); {kind} is refused.")
    if kind not in journal_chart.KIND_ACCOUNTS:
        raise LedgerCreditRefused(
            f"Ledger kind {kind!r} has no journal mapping; refusing "
            "to guess its bookkeeping meaning.")
    entry_id, created_at = str(uuid.uuid4()), now or _now()
    cur.execute(
        q("INSERT INTO ledger_entries (entry_id, account_id, amount_cents, "
          "kind, reference, created_at) VALUES (?, ?, ?, ?, ?, ?)"),
        (entry_id, account_id, amount_cents, kind, reference, created_at))
    _insert_journal_lines(cur, entry_id, account_id, amount_cents, kind,
                          created_at,
                          _mercury_account_ref(mercury_account_id))


# Reference prefix -> (table, id column, Mercury account column), for
# backfilling the per-account ref of entries written before journal
# lines existed. ledger_entries itself has no Mercury account column;
# these tracking rows are the honest linkage, and an unmatched entry
# keeps a null ref rather than a guess.
_BACKFILL_REFS = {
    "injection": ("mercury_injections", "transaction_id", "source_account_id"),
    "injection-reversal": ("mercury_injections", "transaction_id", "source_account_id"),
    "external-outflow": ("mercury_external_outflows", "transaction_id", "source_account_id"),
    "external-outflow-reversal": ("mercury_external_outflows", "transaction_id", "source_account_id"),
    "mercury": ("mercury_transfer_jobs", "idempotency_key", "source_account_id"),
    "movement": ("movement_orders", "idempotency_key", "source_account_id"),
    "payer": ("payer_payouts", "action_key", "source_account_id"),
    "internal-credit": ("injector_internal_credits", "idempotency_key", "destination_account_id"),
    "internal-credit-reversal": ("injector_internal_credits", "idempotency_key", "destination_account_id"),
}


def _existing_tables(cur) -> set:
    if database_url():
        cur.execute("SELECT tablename FROM pg_tables "
                    "WHERE schemaname = current_schema()")
    else:
        cur.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
    return {r[0] for r in cur.fetchall()}


def backfill_journal_lines() -> dict:
    """Journal lines for existing entries that lack them, idempotent.

    Derived only from existing ledger_entries: $0 stays $0 (no entry,
    no line), no balance changes, unknown kinds are skipped and
    reported, and a second run inserts nothing. Safe to call on every
    journal read, so entries a retained old deploy wrote without
    lines are picked up too.
    """
    init_db()
    conn = get_conn()
    try:
        cur = conn.cursor()
        _begin(conn)
        if database_url():
            cur.execute("SELECT pg_advisory_xact_lock(727280)")
        tables = _existing_tables(cur)
        cur.execute(
            "SELECT entry_id, account_id, amount_cents, kind, reference, "
            "created_at FROM ledger_entries e WHERE (SELECT COUNT(*) "
            "FROM journal_lines j WHERE j.ledger_entry_id = e.entry_id) < 2 "
            "ORDER BY created_at, reference")
        rows = cur.fetchall()
        backfilled = lines_inserted = 0
        unknown = {}
        for entry_id, account_id, amount, kind, reference, created in rows:
            if kind not in journal_chart.KIND_ACCOUNTS or not int(amount):
                unknown[kind] = unknown.get(kind, 0) + 1
                continue
            prefix, sep, rest = str(reference or "").partition(":")
            lookups = []
            if prefix == "own-leg-correction":
                lookups = [_BACKFILL_REFS["injection"],
                           _BACKFILL_REFS["external-outflow"]]
            elif sep and prefix in _BACKFILL_REFS:
                lookups = [_BACKFILL_REFS[prefix]]
            ref = None
            for table, id_col, acct_col in lookups:
                if table not in tables:
                    continue
                cur.execute(q(f"SELECT {acct_col} FROM {table} "
                              f"WHERE {id_col} = ?"), (rest,))
                found = cur.fetchone()
                if found and found[0]:
                    ref = _mercury_account_ref(found[0])
                    break
            inserted = _insert_journal_lines(
                cur, entry_id, account_id, int(amount), kind, created, ref)
            if inserted:
                backfilled += 1
                lines_inserted += inserted
        conn.commit()
        return {"entries_backfilled": backfilled,
                "lines_inserted": lines_inserted,
                "unknown_kind_entries": sum(unknown.values()),
                "unknown_kinds": unknown}
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    finally:
        conn.close()


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def database_url() -> str | None:
    return (os.getenv("DATABASE_URL") or "").strip() or None


def sqlite_in_production_allowed() -> bool:
    """Test-only escape, never a deployment setting: the mock suite
    exercises production code paths against a tmp SQLite file (see
    tests/conftest.py). Only exactly "true" counts."""
    return ((os.getenv("BLAZE_ALLOW_SQLITE_IN_PRODUCTION") or "")
            .strip().lower() == "true")


def sqlite_path() -> str:
    return os.getenv(
        "BLAZE_DB_PATH",
        os.path.join(os.path.dirname(os.path.abspath(__file__)),
                     "blaze_ledgers.db"))


def get_conn():
    url = database_url()
    if url:
        import psycopg

        return psycopg.connect(url, connect_timeout=10)
    if production_deployment() and not sqlite_in_production_allowed():
        # Fail closed, here in the one connection path every table
        # goes through: a production process that lost its
        # DATABASE_URL must stop, not quietly start a fresh, empty,
        # ephemeral SQLite ledger that has forgotten every credit,
        # hold and idempotency key.
        raise DatabaseConfigError(
            "DATABASE_URL is required in production (MERCURY_ENV or "
            "ENVIRONMENT is production); refusing to fall back to "
            "SQLite. BLAZE_ALLOW_SQLITE_IN_PRODUCTION=true exists "
            "for the mock test suite only and must never be set in "
            "a deployment.")
    conn = sqlite3.connect(sqlite_path(), timeout=30, isolation_level=None)
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def q(sql: str) -> str:
    return sql.replace("?", "%s") if database_url() else sql


def _begin(conn) -> None:
    # SQLite: take the write lock up front so claim checks cannot race.
    # Postgres transactions begin implicitly; callers lock the account row.
    if not database_url():
        conn.execute("BEGIN IMMEDIATE")


def _lock_init(conn, cur) -> None:
    # One initializer at a time: concurrent first boots otherwise race
    # CREATE/ALTER migrations on Postgres (and DDL on SQLite).
    if database_url():
        cur.execute("SELECT pg_advisory_xact_lock(727281)")
    else:
        _begin(conn)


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
        _lock_init(conn, cur)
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
        # Migration 15 (mercury.py records it; created here too so the
        # sandbox writers, which never init Mercury, journal in the
        # same transaction). One debit and one credit line per entry,
        # enforced by CHECK + UNIQUE; opaque account ref only.
        cur.execute(
            """CREATE TABLE IF NOT EXISTS journal_lines (
                   line_id TEXT PRIMARY KEY,
                   ledger_entry_id TEXT NOT NULL,
                   ledger_account_id TEXT NOT NULL,
                   line_no INTEGER NOT NULL,
                   account_code TEXT NOT NULL,
                   mercury_account_ref TEXT,
                   debit_cents BIGINT NOT NULL CHECK (debit_cents >= 0),
                   credit_cents BIGINT NOT NULL CHECK (credit_cents >= 0),
                   created_at TEXT NOT NULL,
                   CHECK ((debit_cents > 0) <> (credit_cents > 0)),
                   UNIQUE (ledger_entry_id, line_no))"""
        )
        cur.execute(
            """CREATE INDEX IF NOT EXISTS journal_lines_account
               ON journal_lines (ledger_account_id, account_code)""")
        cur.execute(
            """CREATE TABLE IF NOT EXISTS sandbox_destination (
                   destination_id TEXT PRIMARY KEY,
                   access_token TEXT NOT NULL,
                   account_id TEXT NOT NULL,
                   item_id TEXT,
                   institution_id TEXT NOT NULL,
                   account_mask TEXT,
                   account_type TEXT,
                   account_subtype TEXT,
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
    if production_ledger():
        raise LedgerCreditRefused(
            "The Plaid pool is sandbox only; production money is Mercury "
            "plus the Injector.")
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
        insert_ledger_entry(cur, POOL_ACCOUNT_ID, -amount_cents,
                            "PAYOUT_RESERVATION", f"reserve:{key}", now)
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
    A release is a credit, so production refuses it before touching the
    job: Plaid is sandbox-only and the Injector owns production credits.
    (Mercury jobs need no release entry; see the authority note above.)
    """
    if release_reservation and production_ledger():
        raise LedgerCreditRefused(
            "Production ledger credits come only from the Injector; "
            "PAYOUT_RELEASE is sandbox only.")
    init_db()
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
            insert_ledger_entry(cur, POOL_ACCOUNT_ID, amount,
                                "PAYOUT_RELEASE", f"release:{key}")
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
    if production_ledger():
        raise LedgerCreditRefused(
            "fund_pool is fake sandbox money; production ledger credits "
            "come only from the Injector.")
    init_db()
    conn = get_conn()
    try:
        cur = conn.cursor()
        _begin(conn)
        _lock_pool(cur)
        cur.execute(
            q("SELECT amount_cents, kind FROM ledger_entries WHERE reference = ?"),
            (reference,),
        )
        existing = cur.fetchone()
        if existing is not None:
            conn.commit()
            if existing[0] != amount_cents or existing[1] != kind:
                raise IdempotencyConflict(reference)
            return False
        insert_ledger_entry(cur, POOL_ACCOUNT_ID, amount_cents, kind, reference)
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


def record_provider_ids(key: str, *, authorization_id=None, transfer_id=None):
    """Persist provider IDs as soon as known, without changing status.

    Recording the authorization ID before transfer creation is what makes an
    UNKNOWN outcome resolvable later via Plaid /transfer/get.
    """
    conn = get_conn()
    try:
        cur = conn.cursor()
        cur.execute(
            q("UPDATE payout_jobs SET provider_authorization_id = "
              "COALESCE(?, provider_authorization_id), provider_transfer_id = "
              "COALESCE(?, provider_transfer_id), updated_at = ? "
              "WHERE idempotency_key = ?"),
            (authorization_id, transfer_id, _now(), key),
        )
        conn.commit()
        return _job_dict(_fetch_job(cur, key))
    finally:
        conn.close()


def list_jobs(statuses: tuple[str, ...], limit: int = 200) -> list[dict]:
    init_db()
    conn = get_conn()
    try:
        cur = conn.cursor()
        placeholders = ",".join("?" for _ in statuses)
        cur.execute(
            q(f"SELECT {_JOB_COLS} FROM payout_jobs WHERE status IN ({placeholders}) "
              f"ORDER BY created_at LIMIT ?"),
            (*statuses, int(limit)),
        )
        return [_job_dict(row) for row in cur.fetchall()]
    finally:
        conn.close()


def reconciliation_summary() -> dict:
    init_db()
    conn = get_conn()
    try:
        cur = conn.cursor()
        cur.execute("SELECT status, COUNT(*), COALESCE(SUM(amount_cents),0) "
                    "FROM payout_jobs GROUP BY status")
        by_status = {r[0]: {"jobs": r[1], "amount_cents": int(r[2])}
                     for r in cur.fetchall()}
        cur.execute("SELECT balance_cents FROM ledger_accounts WHERE account_id = ?"
                    if not database_url() else
                    "SELECT balance_cents FROM ledger_accounts WHERE account_id = %s",
                    (POOL_ACCOUNT_ID,))
        row = cur.fetchone()
        return {"pool_balance_cents": row[0] if row else 0,
                "by_status": by_status,
                "needs_attention": [j["idempotency_key"] for j in list_jobs((UNKNOWN, SUBMITTING))]}
    finally:
        conn.close()


def get_sandbox_destination() -> dict | None:
    """Internal only: includes the sandbox access token. Never return/log it.

    The token is stored in plaintext. That is an accepted SANDBOX-ONLY
    limitation (fake test item, no real bank); production onboarding must
    use encrypted token storage before any real token exists.
    """
    init_db()
    conn = get_conn()
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT access_token, account_id, item_id, institution_id, "
            "account_mask, account_type, account_subtype, created_at "
            "FROM sandbox_destination WHERE destination_id = 'default'"
        )
        row = cur.fetchone()
        if not row:
            return None
        keys = ("access_token", "account_id", "item_id", "institution_id",
                "account_mask", "account_type", "account_subtype", "created_at")
        return dict(zip(keys, row))
    finally:
        conn.close()


def store_sandbox_destination(destination: dict) -> dict:
    """Store the singleton sandbox destination if absent; return the winner."""
    init_db()
    conn = get_conn()
    try:
        cur = conn.cursor()
        cur.execute(
            q("INSERT INTO sandbox_destination (destination_id, access_token, "
              "account_id, item_id, institution_id, account_mask, account_type, "
              "account_subtype, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) "
              "ON CONFLICT (destination_id) DO NOTHING"),
            ("default", destination["access_token"], destination["account_id"],
             destination.get("item_id"), destination["institution_id"],
             destination.get("account_mask"), destination.get("account_type"),
             destination.get("account_subtype"), _now()),
        )
        conn.commit()
    finally:
        conn.close()
    return get_sandbox_destination()
