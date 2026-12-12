"""Deposit intents: orders the Injector watches for. Never money.

An intent says "expect $X into the confirmed Mercury source account".
Creating one credits NOTHING, reserves nothing and makes nothing
spendable; caps below are order hygiene, not a holding limit (a real
settled deposit of any size is credited whether an intent exists or
not). Only the Injector seeing a real ``sent`` Mercury deposit can
settle an intent, in the same database transaction as the ledger
credit, and ``settled_transaction_id`` is UNIQUE so one deposit can
never settle two orders.

Matching is deliberately simple and its limits are stated plainly:
exact amount, oldest open intent first, only at the moment a deposit
is first credited. Mercury transaction fields Blaze can rely on carry
no operator reference we control, so no reference matching is
invented. Consequences: two same-amount orders settle in creation
order whatever the payer intended; a deposit of a different amount,
one credited before its intent existed, or one arriving after expiry
credits the ledger unmatched (real money is real money) and the intent
stays open until it expires or is cancelled.

Lifecycle: CREATED -> AWAITING_SETTLEMENT (first Injector cycle that
watches it) -> SETTLED | EXPIRED | CANCELLED; SETTLED -> FAILED if the
settling deposit is later reversed or learned to be a Blaze own leg.
"""

from __future__ import annotations

import hashlib
import json
import os
from datetime import datetime, timedelta, timezone

import db
import deposit_providers
import mercury

CREATED = "CREATED"
AWAITING_SETTLEMENT = "AWAITING_SETTLEMENT"
SETTLED = "SETTLED"
EXPIRED = "EXPIRED"
CANCELLED = "CANCELLED"
FAILED = "FAILED"
OPEN = (CREATED, AWAITING_SETTLEMENT)

DEFAULT_MAX_INTENT_CENTS = 10_000    # $100 per order, configurable
DEFAULT_DAILY_INTENT_CENTS = 50_000  # $500 of orders per UTC day


class IntentCapExceeded(Exception):
    pass


class IntentStateError(Exception):
    pass


def max_intent_cents() -> int:
    return mercury._positive_env("INJECTOR_MAX_INTENT_CENTS",
                                 DEFAULT_MAX_INTENT_CENTS)


def daily_intent_cents() -> int:
    return mercury._positive_env("INJECTOR_DAILY_INTENT_MAX_CENTS",
                                 DEFAULT_DAILY_INTENT_CENTS)


def ttl_days() -> int:
    return mercury._positive_env("INJECTOR_INTENT_TTL_DAYS", 7)


def _require_production() -> None:
    if mercury.validate_environment() != "production":
        raise mercury.MercuryConfigError(
            "Deposit intents are production only: sandbox balances are "
            "dummy money.")


_COLS = ("idempotency_key, request_hash, environment, amount_cents, "
         "currency, status, provider, destination_account, "
         "settled_transaction_id, failure_reason, expires_at, created_at, "
         "updated_at, settled_at")


def _public(row) -> dict:
    d = dict(zip([c.strip() for c in _COLS.split(",")], row))
    d.pop("request_hash", None)
    d["settled_transaction"] = mercury.mask(d.pop("settled_transaction_id"))
    d["credits_ledger"] = False  # the settled deposit does, not the order
    return d


def _fetch(cur, key):
    cur.execute(db.q(f"SELECT {_COLS} FROM deposit_intents "
                     "WHERE idempotency_key = ?"), (key,))
    return cur.fetchone()


def sweep(cur, now=None, *, promote=False) -> None:
    """Expire past-due open intents; a watching cycle also promotes
    CREATED to AWAITING_SETTLEMENT. Caller owns the transaction."""
    now = now or db._now()
    cur.execute(db.q(
        "UPDATE deposit_intents SET status = ?, updated_at = ? "
        "WHERE environment = ? AND status IN (?, ?) AND expires_at <= ?"),
        (EXPIRED, now, mercury.mercury_env(), *OPEN, now))
    if promote:
        cur.execute(db.q(
            "UPDATE deposit_intents SET status = ?, updated_at = ? "
            "WHERE environment = ? AND status = ?"),
            (AWAITING_SETTLEMENT, now, mercury.mercury_env(), CREATED))


def _sweep_own_txn() -> None:
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        sweep(conn.cursor())
        conn.commit()
    finally:
        conn.close()


def create_intent(key: str, amount_cents: int,
                  provider: str = "mercury_detection",
                  ttl_days_override: int | None = None,
                  destination_account_ref: str | None = None
                  ) -> tuple[dict, bool]:
    """Record one deposit order. Credits nothing, moves nothing."""
    _require_production()
    amount_cents = int(amount_cents)
    if amount_cents <= 0:
        raise IntentCapExceeded("amount_cents must be positive.")
    adapter = deposit_providers.PROVIDERS.get(provider)
    if provider == "stripe":
        # stripe_depositor.py owns the rail (it imports this module, so
        # no adapter here). The intent is the GROSS charge; Mercury
        # receives payout net, so settle_for_deposit skips these and
        # only payout reconciliation may settle one, after a credit.
        if (os.getenv("STRIPE_DEPOSITOR_ENABLED") or "").strip().lower() != "true":
            raise IntentStateError("Stripe depositor is disabled.")
    elif adapter is None:
        raise IntentStateError(f"Unknown deposit provider {provider!r}.")
    if provider not in ("mercury_detection", "stripe"):
        # Raises disabled / not implemented; no row, no credit, no fake
        # success. An order nobody can execute must not look open.
        adapter.initiate_deposit(idempotency_key=key,
                                 amount_cents=amount_cents)
    config = mercury.configured_accounts()
    if config is None:
        raise mercury.MercuryConfigError(
            "No confirmed Mercury source account yet; a deposit order "
            "needs a destination.")
    # Enrolled destination only (default primary), so a deposit into
    # account B can never settle an order that named account A.
    destination = mercury.resolve_enrolled(destination_account_ref)
    request = {"amount_cents": amount_cents, "currency": db.CURRENCY,
               "provider": provider}
    if destination_account_ref:
        request["destination_account_ref"] = destination_account_ref
    request_hash = hashlib.sha256(json.dumps(
        request, sort_keys=True).encode()).hexdigest()
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        db._begin(conn)
        if db.database_url():
            cur.execute("SELECT pg_advisory_xact_lock(727274)")
        sweep(cur)
        row = _fetch(cur, key)
        if row is not None:  # replay first: caps never reject a replay
            conn.commit()
            if row[1] != request_hash:
                raise db.IdempotencyConflict(key)
            return _public(row), False
        if amount_cents > max_intent_cents():
            raise IntentCapExceeded(
                "Amount exceeds INJECTOR_MAX_INTENT_CENTS (an order cap, "
                "not a holding limit).")
        today = datetime.now(timezone.utc).date().isoformat()
        cur.execute(db.q(
            "SELECT COALESCE(SUM(amount_cents),0) FROM deposit_intents "
            "WHERE environment = ? AND substr(created_at,1,10) = ? "
            "AND status NOT IN ('CANCELLED','EXPIRED','FAILED')"),
            (mercury.mercury_env(), today))
        if int(cur.fetchone()[0]) + amount_cents > daily_intent_cents():
            raise IntentCapExceeded(
                "Amount exceeds INJECTOR_DAILY_INTENT_MAX_CENTS for "
                "today (UTC).")
        now = datetime.now(timezone.utc)
        cur.execute(db.q(
            f"INSERT INTO deposit_intents ({_COLS}, destination_account_id) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, ?, ?, ?, NULL, ?)"),
            (key, request_hash, mercury.mercury_env(), amount_cents,
             db.CURRENCY, CREATED, provider,
             mercury.mask(destination["account_id"]),
             (now + timedelta(days=ttl_days_override or ttl_days())).isoformat(),
             now.isoformat(), now.isoformat(),
             destination["account_id"]))
        row = _fetch(cur, key)
        conn.commit()
        return _public(row), True
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    finally:
        conn.close()


def get_intent(key: str) -> dict | None:
    _require_production()
    _sweep_own_txn()
    conn = db.get_conn()
    try:
        row = _fetch(conn.cursor(), key)
        return _public(row) if row else None
    finally:
        conn.close()


def list_intents(limit=100) -> list[dict]:
    _require_production()
    _sweep_own_txn()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q(f"SELECT {_COLS} FROM deposit_intents "
                         "WHERE environment = ? ORDER BY created_at DESC "
                         "LIMIT ?"),
                    (mercury.mercury_env(), min(int(limit), 500)))
        return [_public(r) for r in cur.fetchall()]
    finally:
        conn.close()


def cancel_intent(key: str) -> dict | None:
    """Cancel an open order. Settled money cannot be un-ordered."""
    _require_production()
    _sweep_own_txn()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        db._begin(conn)
        row = _fetch(cur, key)
        if row is None:
            conn.commit()
            return None
        status = row[5]
        if status == CANCELLED:  # idempotent
            conn.commit()
            return _public(row)
        if status not in OPEN:
            conn.rollback()
            raise IntentStateError(
                f"A {status} deposit intent cannot be cancelled.")
        cur.execute(db.q(
            "UPDATE deposit_intents SET status = ?, updated_at = ? "
            "WHERE idempotency_key = ? AND status IN (?, ?)"),
            (CANCELLED, db._now(), key, *OPEN))
        row = _fetch(cur, key)
        conn.commit()
        return _public(row)
    finally:
        conn.close()


def settle_for_deposit(cur, transaction_id: str, amount_cents: int,
                       now: str, *, account_id: str | None = None) -> bool:
    """Settle the oldest open exact-amount intent, in the caller's
    credit transaction. Returns False for an unmatched real deposit."""
    lock = " FOR UPDATE SKIP LOCKED" if db.database_url() else ""
    cur.execute(db.q(
        "SELECT idempotency_key FROM deposit_intents "
        "WHERE environment = ? AND provider = 'mercury_detection' "
        "AND status IN (?, ?) AND amount_cents = ? AND expires_at > ? "
        "AND (? IS NULL OR destination_account_id = ? OR "
        "destination_account_id IS NULL) "
        f"ORDER BY created_at, idempotency_key LIMIT 1{lock}"),
        (mercury.mercury_env(), *OPEN, int(amount_cents), now,
         account_id, account_id))
    row = cur.fetchone()
    if row is None:
        return False
    cur.execute(db.q(
        "UPDATE deposit_intents SET status = ?, settled_transaction_id = ?, "
        "settled_at = ?, updated_at = ? "
        "WHERE idempotency_key = ? AND status IN (?, ?)"),
        (SETTLED, transaction_id, now, now, row[0], *OPEN))
    return cur.rowcount == 1


def settle_stripe_intent(cur, key: str, transaction_id: str,
                         now: str) -> bool:
    """Settle ONE stripe intent against an injection the Injector has
    ALREADY credited (caller verified the CREDITED row and a unique
    payout-net match). Gross intent != net deposit by design; the
    UNIQUE settled_transaction_id still stops double-settling."""
    cur.execute(db.q(
        "UPDATE deposit_intents SET status = ?, settled_transaction_id = ?, "
        "settled_at = ?, updated_at = ? WHERE idempotency_key = ? AND "
        "provider = 'stripe' AND status IN (?, ?)"),
        (SETTLED, transaction_id, now, now, key, *OPEN))
    return cur.rowcount == 1


def fail_for_transaction(cur, transaction_id: str, reason: str,
                         now: str) -> None:
    """The settling deposit reversed / was a Blaze leg: the order did
    not in fact get paid. Ledger correction is the Injector's job."""
    cur.execute(db.q(
        "UPDATE deposit_intents SET status = ?, failure_reason = ?, "
        "updated_at = ? WHERE settled_transaction_id = ? AND status = ?"),
        (FAILED, reason[:300], now, transaction_id, SETTLED))


def counts_by_status() -> dict:
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q(
            "SELECT status, COUNT(*), COALESCE(SUM(amount_cents),0) "
            "FROM deposit_intents WHERE environment = ? GROUP BY status"),
            (mercury.mercury_env(),))
        return {r[0]: {"intents": r[1], "amount_cents": int(r[2])}
                for r in cur.fetchall()}
    finally:
        conn.close()
