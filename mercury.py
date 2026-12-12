"""Mercury internal transfers (own-money structure).

Sandbox is the default. Production requires BOTH MERCURY_ENV=production
and MERCURY_PRODUCTION_ENABLED=true, a distinct production token whose
type is checked, no sandbox/Plaid secrets, a separately confirmed and
frozen account pair, and MERCURY_TRANSFERS_ENABLED=true for a transfer
window. Base URLs are fixed by environment, never free-form.

Verified against official Mercury docs 2026-12-11:
- Sandbox base https://api-sandbox.mercury.com/api/v1/ , sandbox tokens
  only, pre-loaded dummy accounts
  https://docs.mercury.com/docs/using-mercury-sandbox.md
- Bearer token; read-write / SendMoney scope requires an IP whitelist
  (sandbox guide is silent on whether sandbox waives it -- test it)
  https://docs.mercury.com/docs/getting-started.md
- GET /accounts: id, name, status, kind, type, availableBalance
  (dollars), plus required accountNumber/routingNumber. There is no
  partner-bank name/ID field, so routingNumber is the documented
  same-underlying-bank key; use it internally only and NEVER return
  or log it in full (setup may show its last four). Re-checked
  2026-12-11 after Mercury rejected a cross-bank internal transfer
  https://docs.mercury.com/reference/getaccounts.md
- POST /transfer {sourceAccountId, destinationAccountId, amount
  (dollars, number, >=0.01), idempotencyKey (body), note?} -> 200
  {creditTransaction, debitTransaction}; replay behaviour and error
  JSON are undocumented, so 409/5xx/network = UNKNOWN, never retried
  https://docs.mercury.com/reference/createinternaltransfer.md
- GET /account/{accountId}/transaction/{transactionId}; statuses
  pending, sent, cancelled, failed, reversed, blocked
  https://docs.mercury.com/reference/gettransaction.md

Separate tables from the Plaid pool on purpose: the Plaid pool is fake
funded numbers, while Mercury's own sandbox balance is the real (dummy)
balance checked before every transfer. Mixing them would corrupt both.
Durable idempotency, finite states and no-retry-on-ambiguous mirror db.py.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timezone

import db

logger = logging.getLogger("blaze.mercury")

SANDBOX_BASE = "https://api-sandbox.mercury.com/api/v1"
PRODUCTION_BASE = "https://api.mercury.com/api/v1"
BASES = {"sandbox": SANDBOX_BASE, "production": PRODUCTION_BASE}
TOKEN_VARS = {"sandbox": "MERCURY_SANDBOX_TOKEN",
              "production": "MERCURY_PRODUCTION_TOKEN"}
DEFAULT_MAX_CENTS = 1_000  # sandbox; production defaults to $1 below

QUEUED = "QUEUED"
SUBMITTING = "SUBMITTING"
SUBMITTED = "SUBMITTED"   # Mercury: pending
SETTLED = "SETTLED"       # Mercury: both legs sent
FAILED = "FAILED"         # definite rejection / failed|cancelled|blocked
REVERSED = "REVERSED"
UNKNOWN = "UNKNOWN"

# Pool holds (one durable row per job, mercury_holds): ACTIVE while
# QUEUED/SUBMITTING, SPENT once money may have moved
# (SUBMITTED/SETTLED/UNKNOWN -- UNKNOWN is spent until proven otherwise),
# RELEASED on FAILED/REVERSED. A hold is accounting, not a bank hold.
HOLD_ACTIVE = "ACTIVE"
HOLD_SPENT = "SPENT"
HOLD_RELEASED = "RELEASED"
_HOLD_FOR = {QUEUED: HOLD_ACTIVE, SUBMITTING: HOLD_ACTIVE,
             SUBMITTED: HOLD_SPENT, SETTLED: HOLD_SPENT,
             UNKNOWN: HOLD_SPENT, FAILED: HOLD_RELEASED,
             REVERSED: HOLD_RELEASED}


class MercuryConfigError(Exception):
    pass


class MercuryRejected(Exception):
    """Definite non-execution (documented 400, auth/scope 401/403/404/422)."""


class MercuryUnknown(Exception):
    """A transfer may exist (network, 409, 429, 5xx). Never auto-retry."""


class DailyCapExceeded(Exception):
    pass


def mercury_env() -> str:
    return (os.getenv("MERCURY_ENV") or "sandbox").strip().lower()


def transfers_enabled() -> bool:
    return (os.getenv("MERCURY_TRANSFERS_ENABLED") or "").strip().lower() == "true"


def _positive_env(name, default):
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        value = int(raw)
    except ValueError:
        raise MercuryConfigError(f"{name} is not an integer.")
    if value <= 0:
        raise MercuryConfigError(f"{name} must be positive.")
    return value


def max_transfer_cents() -> int:
    return _positive_env("MERCURY_MAX_TRANSFER_CENTS",
                         100 if mercury_env() == "production" else DEFAULT_MAX_CENTS)


def daily_max_cents() -> int:
    return _positive_env("MERCURY_DAILY_MAX_CENTS",
                         100 if mercury_env() == "production" else 10_000)


def is_production() -> bool:
    return mercury_env() == "production"


def validate_environment() -> str:
    env = mercury_env()
    if env not in BASES:
        raise MercuryConfigError("MERCURY_ENV must be sandbox or production.")
    if env == "production":
        if (os.getenv("MERCURY_PRODUCTION_ENABLED") or "").strip().lower() != "true":
            raise MercuryConfigError(
                "Production refused: MERCURY_PRODUCTION_ENABLED=true is required.")
        forbidden = [n for n in ("MERCURY_SANDBOX_TOKEN", "PLAID_SECRET",
                     "PLAID_SANBOX_SECRET", "PLAID_SANDBOX_SECRET",
                     "PLAID_PRODUCTION_SECRET", "PLAID_ACCESS_TOKEN")
                     if os.getenv(n)]
        if forbidden:
            raise MercuryConfigError(
                "Production refused: sandbox/Plaid secrets must not be present "
                f"({', '.join(forbidden)}).")
        if (os.getenv("PAYOUTS_ENABLED") or "").strip().lower() == "true":
            raise MercuryConfigError("Production refused: PAYOUTS_ENABLED must be false.")
    return env


def ensure_environment() -> str:
    return validate_environment()


def ensure_sandbox() -> None:
    if validate_environment() != "sandbox":
        raise MercuryConfigError("This endpoint is disabled in Mercury production.")


def base_url() -> str:
    return BASES[validate_environment()]


def token_var() -> str:
    return TOKEN_VARS[validate_environment()]


def token_configured() -> bool:
    return bool(os.getenv(token_var()))


def _type_of(value: str) -> str:
    t = (value or "").lower()
    if "mercury_sandbox_" in t:
        return "sandbox"
    if "mercury_production_" in t:
        return "production"
    return "unknown" if t else "missing"


def _token() -> str:
    env = validate_environment()
    token = os.getenv(TOKEN_VARS[env]) or ""
    if not token:
        raise MercuryConfigError(f"{TOKEN_VARS[env]} is not configured.")
    if _type_of(token) != env:
        raise MercuryConfigError(
            f"{TOKEN_VARS[env]} is not a Mercury {env} token; refusing.")
    return token


def mask(value: str | None) -> str | None:
    return f"...{value[-4:]}" if value else None


def cents_to_dollars(cents: int) -> float:
    # Mercury amount is a JSON number in dollars, cent precision.
    return round(cents / 100, 2)


def dollars_to_cents(value) -> int:
    # Decimal, not float * 100: cent-exact well past 32-bit cents, so a
    # very large balance is held exactly (all money columns are BIGINT;
    # SQLite gives BIGINT integer affinity, i.e. signed 64-bit).
    from decimal import Decimal, ROUND_HALF_UP
    return int((Decimal(str(value)) * 100).quantize(
        Decimal("1"), rounding=ROUND_HALF_UP))


def _redact(text: str) -> str:
    text = re.sub(r"secret-token:\S+", "[redacted]", text, flags=re.I)
    text = re.sub(r"(?i)\b(?:bearer)\s+\S+", "Bearer [redacted]", text)
    text = re.sub(r"\b[0-9a-f]{8}-[0-9a-f-]{27,}\b", "[id]", text, flags=re.I)
    text = re.sub(r"\b\d{8,}\b", "[number]", text)  # account/routing-like
    text = re.sub(r"\b[A-Za-z0-9_\-]{32,}\b", "[redacted]", text)
    return " ".join(text.split())[:300]


def _error_detail(raw: str) -> str:
    """Mercury error JSON is not universally documented; read common shapes."""
    try:
        data = json.loads(raw or "{}")
    except Exception:
        return _redact(raw) if raw and "<html" not in raw.lower() else ""
    parts = []
    def add(v):
        if isinstance(v, (str, int)) and str(v).strip():
            parts.append(str(v).strip())
        elif isinstance(v, dict):
            for k in ("code", "message", "detail", "title", "error", "reason"):
                add(v.get(k))
        elif isinstance(v, list):
            for item in v[:3]:
                add(item)
    if isinstance(data, dict):
        for k in ("code", "message", "detail", "title", "error", "errors", "reason"):
            add(data.get(k))
    else:
        add(data)
    seen = []
    for x in parts:
        if x not in seen:
            seen.append(x)
    return _redact("; ".join(seen))


def token_type() -> str:
    return _type_of(os.getenv(token_var()) or "")


def _request(method: str, path: str, body: dict | None = None) -> dict:
    """One HTTPS call. Token only from env; never logged or returned."""
    req = urllib.request.Request(
        base_url() + path, method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Authorization": f"Bearer {_token()}",
                 "Content-Type": "application/json",
                 "Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            return json.loads(resp.read().decode() or "{}")
    except urllib.error.HTTPError as exc:
        try:
            detail = _error_detail(exc.read().decode(errors="replace"))
        except Exception:
            detail = ""
        message = f"Mercury HTTP {exc.code}" + (f": {detail}" if detail else "")
        if exc.code in (400, 401, 403, 404, 422):
            raise MercuryRejected(message)
        raise MercuryUnknown(message)
    except Exception as exc:
        raise MercuryUnknown(f"Mercury request outcome unknown: {type(exc).__name__}")


def get_accounts() -> list[dict]:
    return _request("GET", "/accounts").get("accounts", [])


def create_transfer(source_id, destination_id, amount_cents, key) -> dict:
    return _request("POST", "/transfer", {
        "sourceAccountId": source_id,
        "destinationAccountId": destination_id,
        "amount": cents_to_dollars(amount_cents),
        "idempotencyKey": key,
        "note": f"Blaze {mercury_env()} {key}"[:280],
    })


def get_transaction(account_id, transaction_id) -> dict:
    return _request("GET", f"/account/{account_id}/transaction/{transaction_id}")


def list_transactions(account_id, *, start, end, limit=1000, offset=0) -> list[dict]:
    """Read-only. GET /account/{accountId}/transactions (official docs,
    checked 2026-12-11): limit 1-1000, offset, start/end YYYY-MM-DD;
    start defaults to only 30 days back, so callers must pass it.
    https://docs.mercury.com/reference/listaccounttransactions"""
    from urllib.parse import urlencode
    query = urlencode({"limit": int(limit), "offset": int(offset),
                       "start": start, "end": end, "order": "asc"})
    return _request("GET", f"/account/{account_id}/transactions?{query}"
                    ).get("transactions", [])


def account_ref(account_id: str) -> str:
    """Stable opaque selector; not the Mercury account ID."""
    return hashlib.sha256(f"blaze-mercury:{account_id}".encode()).hexdigest()[:16]


def public_account(a: dict) -> dict:
    """Masked account: no full account/routing numbers or full ID."""
    routing = "".join(c for c in str(a.get("routingNumber") or "") if c.isdigit())
    return {"id": mask(a.get("id")),
            "account_ref": account_ref(a["id"]) if a.get("id") else None,
            "name": a.get("name"), "kind": a.get("kind"),
            "status": a.get("status"), "type": a.get("type"),
            "account_last4": mask(str(a.get("accountNumber") or "")) or None,
            "routing_last4": mask(routing),
            "can_receive_transactions": a.get("canReceiveTransactions"),
            "available_balance_cents": dollars_to_cents(a.get("availableBalance", 0)),
            "current_balance_cents": dollars_to_cents(a.get("currentBalance", 0))}


# --- storage -------------------------------------------------------------

def init_mercury_db() -> None:
    db.init_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(
            """CREATE TABLE IF NOT EXISTS mercury_sandbox_config (
                   config_id TEXT PRIMARY KEY,
                   source_account_id TEXT NOT NULL,
                   destination_account_id TEXT NOT NULL,
                   created_at TEXT NOT NULL)""")
        cur.execute(
            """CREATE TABLE IF NOT EXISTS mercury_transfer_jobs (
                   idempotency_key TEXT PRIMARY KEY,
                   request_hash TEXT NOT NULL,
                   amount_cents BIGINT NOT NULL CHECK (amount_cents > 0),
                   currency TEXT NOT NULL,
                   status TEXT NOT NULL,
                   debit_transaction_id TEXT,
                   credit_transaction_id TEXT,
                   failure_reason TEXT,
                   created_at TEXT NOT NULL,
                   updated_at TEXT NOT NULL)""")
        # Versioned, backward-safe migrations. CREATE IF NOT EXISTS keeps
        # a retained old deploy able to run against the newer database.
        cur.execute("""CREATE TABLE IF NOT EXISTS schema_migrations (
                   version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL)""")
        cur.execute("SELECT version FROM schema_migrations")
        applied = {r[0] for r in cur.fetchall()}
        migrations = {
            1: [],
            2: ["""CREATE TABLE IF NOT EXISTS mercury_account_config (
                   environment TEXT PRIMARY KEY,
                   source_account_id TEXT NOT NULL,
                   destination_account_id TEXT NOT NULL,
                   confirmed_at TEXT NOT NULL)"""],
            3: ["""CREATE TABLE IF NOT EXISTS mercury_audit_log (
                   audit_id TEXT PRIMARY KEY, environment TEXT NOT NULL,
                   event TEXT NOT NULL, detail TEXT NOT NULL,
                   created_at TEXT NOT NULL)"""],
            # Injector (injector.py): one row per Mercury deposit, ever.
            # transaction_id is the primary key, so a deposit can be
            # credited to the ledger at most once however often we poll.
            4: ["""CREATE TABLE IF NOT EXISTS mercury_injections (
                   transaction_id TEXT PRIMARY KEY,
                   environment TEXT NOT NULL,
                   source_account_id TEXT NOT NULL,
                   amount_cents BIGINT NOT NULL CHECK (amount_cents > 0),
                   status TEXT NOT NULL,
                   mercury_status TEXT NOT NULL,
                   kind TEXT,
                   provider_created_at TEXT,
                   provider_posted_at TEXT,
                   first_seen_at TEXT NOT NULL,
                   updated_at TEXT NOT NULL,
                   credited_at TEXT)"""],
            # External outflows (injector.py): sent negative transactions
            # Blaze never made. Separate table because injections are
            # CHECK (amount_cents > 0); existing rows/history untouched.
            # Amount keeps Mercury's sign, so injected net is a plain sum.
            5: ["""CREATE TABLE IF NOT EXISTS mercury_external_outflows (
                   transaction_id TEXT PRIMARY KEY,
                   environment TEXT NOT NULL,
                   source_account_id TEXT NOT NULL,
                   amount_cents BIGINT NOT NULL CHECK (amount_cents < 0),
                   status TEXT NOT NULL,
                   mercury_status TEXT NOT NULL,
                   kind TEXT,
                   provider_created_at TEXT,
                   provider_posted_at TEXT,
                   first_seen_at TEXT NOT NULL,
                   updated_at TEXT NOT NULL,
                   recorded_at TEXT)"""],
            # Deposit intents (deposit_intents.py): ORDERS, never money.
            # An intent credits nothing; only a real settled deposit the
            # Injector sees at Mercury can settle one, exactly once
            # (settled_transaction_id is UNIQUE). Full transaction ID is
            # internal only; API responses mask it.
            6: ["""CREATE TABLE IF NOT EXISTS deposit_intents (
                   idempotency_key TEXT PRIMARY KEY,
                   request_hash TEXT NOT NULL,
                   environment TEXT NOT NULL,
                   amount_cents BIGINT NOT NULL CHECK (amount_cents > 0),
                   currency TEXT NOT NULL,
                   status TEXT NOT NULL,
                   provider TEXT NOT NULL,
                   destination_account TEXT,
                   settled_transaction_id TEXT UNIQUE,
                   failure_reason TEXT,
                   expires_at TEXT NOT NULL,
                   created_at TEXT NOT NULL,
                   updated_at TEXT NOT NULL,
                   settled_at TEXT)""",
                """CREATE INDEX IF NOT EXISTS deposit_intents_open
                   ON deposit_intents (environment, status, amount_cents,
                                       created_at)"""],
            # Injector cycle metrics: one row per attempted cycle.
            # Counts, timings and an error CLASS only -- no secrets, no
            # account/transaction IDs, no provider error text.
            7: ["""CREATE TABLE IF NOT EXISTS injector_cycles (
                   cycle_id TEXT PRIMARY KEY,
                   environment TEXT NOT NULL,
                   status TEXT NOT NULL,
                   started_at TEXT NOT NULL,
                   finished_at TEXT NOT NULL,
                   duration_ms BIGINT NOT NULL,
                   transactions_seen BIGINT NOT NULL DEFAULT 0,
                   intents_settled BIGINT NOT NULL DEFAULT 0,
                   drift_cents BIGINT,
                   outcomes TEXT NOT NULL DEFAULT '{}',
                   error_class TEXT)""",
                """CREATE INDEX IF NOT EXISTS injector_cycles_recent
                   ON injector_cycles (environment, started_at)"""],
            # Durable pool holds: one per transfer job, written in the
            # same transaction as the queue/transition that changes it.
            # BIGINT cents like every money column here -- there is no
            # holding limit in the schema; $1 defaults are transfer caps.
            8: ["""CREATE TABLE IF NOT EXISTS mercury_holds (
                   idempotency_key TEXT PRIMARY KEY,
                   environment TEXT NOT NULL,
                   amount_cents BIGINT NOT NULL CHECK (amount_cents > 0),
                   status TEXT NOT NULL,
                   job_status TEXT NOT NULL,
                   created_at TEXT NOT NULL,
                   updated_at TEXT NOT NULL,
                   released_at TEXT)""",
                """CREATE INDEX IF NOT EXISTS mercury_holds_status
                   ON mercury_holds (environment, status)"""],
            # Movement orders (movements.py): every non-delegated rail.
            # Holds REUSE mercury_holds (same pool, key is the PK of
            # both, collisions with transfer jobs refused in code), so
            # pool_balance needs no second accounting system. Amount
            # and fee are separate BIGINT cents; the hold is their sum.
            # recipient_id / provider IDs are internal; APIs mask the
            # provider IDs and never store bank numbers at all.
            9: ["""CREATE TABLE IF NOT EXISTS movement_orders (
                   idempotency_key TEXT PRIMARY KEY,
                   request_hash TEXT NOT NULL,
                   environment TEXT NOT NULL,
                   rail TEXT NOT NULL,
                   amount_cents BIGINT NOT NULL CHECK (amount_cents > 0),
                   fee_cents BIGINT NOT NULL DEFAULT 0 CHECK (fee_cents >= 0),
                   currency TEXT NOT NULL,
                   recipient_id TEXT,
                   purpose_category TEXT,
                   purpose_additional_info TEXT,
                   charge_type TEXT,
                   note TEXT,
                   external_memo TEXT,
                   status TEXT NOT NULL,
                   provider_transaction_id TEXT,
                   provider_fee_transaction_id TEXT,
                   provider_request_id TEXT,
                   failure_reason TEXT,
                   approved_at TEXT,
                   created_at TEXT NOT NULL,
                   updated_at TEXT NOT NULL)""",
                """CREATE INDEX IF NOT EXISTS movement_orders_status
                   ON movement_orders (environment, status, created_at)"""],
            # Webhook deliveries: dedupe ID, type and MASKED resource
            # only. No payload, no amounts, no counterparty is stored,
            # and a webhook never credits the ledger (injector only).
            10: ["""CREATE TABLE IF NOT EXISTS mercury_webhook_events (
                   event_id TEXT PRIMARY KEY,
                   event_type TEXT NOT NULL,
                   resource_id_masked TEXT,
                   received_at TEXT NOT NULL)"""],
            # Stripe depositor (stripe_depositor.py): collection and
            # payout TRACKING only -- no row here credits the ledger.
            # Gross/fee/net are BIGINT cents; payout amount is net and
            # mercury_transaction_id is UNIQUE so one Injector credit
            # can never match two payouts. Bank/card details are never
            # stored (Checkout + Dashboard hold them); provider IDs
            # are internal and masked in APIs, checkout_url is the
            # operator's pay link and single-record only.
            11: ["""CREATE TABLE IF NOT EXISTS stripe_deposits (
                   idempotency_key TEXT PRIMARY KEY,
                   request_hash TEXT NOT NULL,
                   stripe_env TEXT NOT NULL,
                   amount_cents BIGINT NOT NULL CHECK (amount_cents > 0),
                   currency TEXT NOT NULL,
                   payment_method_types TEXT NOT NULL,
                   status TEXT NOT NULL,
                   checkout_session_id TEXT UNIQUE,
                   checkout_url TEXT,
                   payment_intent_id TEXT,
                   fee_cents BIGINT,
                   net_cents BIGINT,
                   failure_reason TEXT,
                   created_at TEXT NOT NULL,
                   updated_at TEXT NOT NULL)""",
                 """CREATE TABLE IF NOT EXISTS stripe_payouts (
                   payout_id TEXT PRIMARY KEY,
                   idempotency_key TEXT UNIQUE,
                   stripe_env TEXT NOT NULL,
                   amount_cents BIGINT NOT NULL,
                   currency TEXT NOT NULL,
                   status TEXT NOT NULL,
                   automatic INTEGER,
                   provider_created_at TEXT,
                   arrival_date TEXT,
                   mercury_transaction_id TEXT UNIQUE,
                   matched_at TEXT,
                   created_at TEXT NOT NULL,
                   updated_at TEXT NOT NULL)""",
                 """CREATE TABLE IF NOT EXISTS stripe_webhook_events (
                   event_id TEXT PRIMARY KEY,
                   event_type TEXT NOT NULL,
                   resource_id_masked TEXT,
                   received_at TEXT NOT NULL)"""],
        }
        for version in sorted(migrations):
            if version not in applied:
                for sql in migrations[version]:
                    cur.execute(sql)
                cur.execute(db.q("INSERT INTO schema_migrations (version, applied_at) "
                                 "VALUES (?, ?) ON CONFLICT (version) DO NOTHING"),
                            (version, db._now()))
        cur.execute(db.q(
            "INSERT INTO mercury_holds (idempotency_key, environment, "
            "amount_cents, status, job_status, created_at, updated_at, "
            "released_at) SELECT idempotency_key, ?, amount_cents, "
            "CASE WHEN status IN ('FAILED','REVERSED') THEN 'RELEASED' "
            "WHEN status IN ('SUBMITTED','SETTLED','UNKNOWN') THEN 'SPENT' "
            "ELSE 'ACTIVE' END, status, created_at, updated_at, "
            "CASE WHEN status IN ('FAILED','REVERSED') THEN updated_at END "
            "FROM mercury_transfer_jobs WHERE 1 = 1 "
            "ON CONFLICT (idempotency_key) DO NOTHING"), (mercury_env(),))
        conn.commit()
    finally:
        conn.close()


def audit(event: str, detail: dict | None = None) -> None:
    """Append-only audit. Callers pass masked data; redact defensively."""
    init_mercury_db()
    safe = {k: _redact(str(v)) if isinstance(v, str) else v
            for k, v in (detail or {}).items()
            if not any(x in k.lower() for x in ("token", "secret", "routing_number", "account_number"))}
    conn = db.get_conn()
    try:
        conn.cursor().execute(
            db.q("INSERT INTO mercury_audit_log (audit_id, environment, event, "
                 "detail, created_at) VALUES (?, ?, ?, ?, ?)"),
            (str(uuid.uuid4()), mercury_env(), event,
             json.dumps(safe, sort_keys=True), db._now()))
        conn.commit()
    finally:
        conn.close()


def list_audit(limit=100) -> list[dict]:
    init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q("SELECT environment, event, detail, created_at FROM "
                         "mercury_audit_log ORDER BY created_at DESC LIMIT ?"),
                    (min(int(limit), 500),))
        return [{"environment": r[0], "event": r[1], "detail": json.loads(r[2]),
                 "created_at": r[3]} for r in cur.fetchall()]
    finally:
        conn.close()


_COLS = ("idempotency_key, request_hash, amount_cents, currency, status, "
         "debit_transaction_id, credit_transaction_id, failure_reason, "
         "created_at, updated_at")


def _job(row) -> dict:
    job = dict(zip([c.strip() for c in _COLS.split(",")], row))
    job.pop("request_hash", None)
    return job


def _fetch(cur, key):
    cur.execute(db.q(f"SELECT {_COLS} FROM mercury_transfer_jobs "
                     "WHERE idempotency_key = ?"), (key,))
    return cur.fetchone()


def get_job(key: str) -> dict | None:
    init_mercury_db()
    conn = db.get_conn()
    try:
        row = _fetch(conn.cursor(), key)
        return _job(row) if row else None
    finally:
        conn.close()


def configured_accounts() -> dict | None:
    """Env IDs win (both required); else the sandbox setup singleton."""
    if is_production():
        validate_environment()
        if os.getenv("MERCURY_SOURCE_ACCOUNT_ID") or os.getenv("MERCURY_DESTINATION_ACCOUNT_ID"):
            raise MercuryConfigError(
                "Production accounts must use the masked confirmation flow, not env IDs.")
        init_mercury_db()
        conn = db.get_conn()
        try:
            cur = conn.cursor()
            cur.execute("SELECT source_account_id, destination_account_id, confirmed_at "
                        "FROM mercury_account_config WHERE environment = 'production'")
            row = cur.fetchone()
            return ({"source_account_id": row[0], "destination_account_id": row[1],
                     "source": "confirmed", "confirmed_at": row[2]} if row else None)
        finally:
            conn.close()
    source = os.getenv("MERCURY_SOURCE_ACCOUNT_ID")
    destination = os.getenv("MERCURY_DESTINATION_ACCOUNT_ID")
    if source or destination:
        if not (source and destination) or source == destination:
            raise MercuryConfigError(
                "Set both MERCURY_SOURCE_ACCOUNT_ID and "
                "MERCURY_DESTINATION_ACCOUNT_ID, and they must differ.")
        return {"source_account_id": source,
                "destination_account_id": destination, "source": "environment"}
    init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute("SELECT source_account_id, destination_account_id "
                    "FROM mercury_sandbox_config WHERE config_id = 'default'")
        row = cur.fetchone()
        return ({"source_account_id": row[0], "destination_account_id": row[1],
                 "source": "database"} if row else None)
    finally:
        conn.close()


def _compatible_pair(accounts: list[dict]) -> tuple[dict, dict]:
    """Deterministic same-bank pair from active Mercury accounts.

    Mercury documents no partner-bank identifier on GET /accounts;
    required routingNumber identifies the underlying bank. Full
    routing/account numbers stay inside this function. Prefer a
    funded checking source (largest balance), then a savings
    destination; account IDs break every remaining tie.
    """
    eligible = []
    for a in accounts:
        routing = "".join(ch for ch in str(a.get("routingNumber") or "")
                          if ch.isdigit())
        if (a.get("status") == "active" and a.get("id") and routing
                and a.get("type") in (None, "mercury")):
            eligible.append({**a, "_routing": routing})
    pairs = [(src, dst) for src in eligible for dst in eligible
             if src["id"] != dst["id"]
             and src["_routing"] == dst["_routing"]
             and dst.get("canReceiveTransactions") is not False]
    if not pairs:
        raise MercuryConfigError(
            "No compatible Mercury sandbox account pair: need two "
            "active Mercury accounts at the same underlying bank "
            "(same routing number).")
    def rank(pair):
        src, dst = pair
        balance = dollars_to_cents(src.get("availableBalance", 0))
        return (balance < 100, src.get("kind") != "checking", -balance,
                dst.get("kind") != "savings", src["id"], dst["id"])
    return min(pairs, key=rank)


def setup_sandbox() -> dict:
    """(Re)pick a same-bank dummy pair; store IDs internally.

    Replaces the database config only while transfers are disabled,
    so a bad cross-bank pick can be fixed; transfer job history is
    untouched. Creates no transfer.
    """
    ensure_sandbox()
    if transfers_enabled():
        raise MercuryConfigError(
            "Mercury transfers are enabled; disable "
            "MERCURY_TRANSFERS_ENABLED before re-running sandbox setup.")
    if os.getenv("MERCURY_SOURCE_ACCOUNT_ID") or os.getenv(
            "MERCURY_DESTINATION_ACCOUNT_ID"):
        raise MercuryConfigError(
            "Mercury account IDs are set in the environment; remove "
            "them before automatic sandbox setup.")
    source, destination = _compatible_pair(get_accounts())
    init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(
            db.q("INSERT INTO mercury_sandbox_config (config_id, "
                 "source_account_id, destination_account_id, created_at) "
                 "VALUES (?, ?, ?, ?) ON CONFLICT (config_id) DO UPDATE SET "
                 "source_account_id = excluded.source_account_id, "
                 "destination_account_id = excluded.destination_account_id, "
                 "created_at = excluded.created_at"),
            ("default", source["id"], destination["id"], db._now()))
        conn.commit()
    finally:
        conn.close()
    return {
        "configured": True, "environment": "sandbox",
        "config_source": "database",
        "same_underlying_bank": True,
        "routing_last4": mask(source["_routing"]),
        "source": public_account(source),
        "destination": public_account(destination),
        "transfers_enabled": transfers_enabled(),
    }

def confirm_production_accounts(source_ref, destination_ref, confirm=False) -> dict:
    """Freeze a human-confirmed real pair. Never auto-picks, never transfers."""
    if validate_environment() != "production":
        raise MercuryConfigError("Production account confirmation requires production.")
    if confirm is not True:
        raise MercuryConfigError("Explicit confirm=true is required.")
    if transfers_enabled():
        raise MercuryConfigError("Disable MERCURY_TRANSFERS_ENABLED before changing accounts.")
    accounts = get_accounts()
    by_ref = {}
    for a in accounts:
        if a.get("id"):
            by_ref.setdefault(account_ref(a["id"]), []).append(a)
    def one(ref, label):
        found = by_ref.get(ref) or []
        if len(found) != 1:
            raise MercuryConfigError(f"{label} account_ref was not found uniquely.")
        return found[0]
    source, destination = one(source_ref, "Source"), one(destination_ref, "Destination")
    def routing(a):
        return "".join(c for c in str(a.get("routingNumber") or "") if c.isdigit())
    if source["id"] == destination["id"]:
        raise MercuryConfigError("Source and destination must differ.")
    for label, a in (("Source", source), ("Destination", destination)):
        if a.get("status") != "active" or a.get("type") not in (None, "mercury") or not routing(a):
            raise MercuryConfigError(f"{label} must be an active Mercury account.")
    if routing(source) != routing(destination):
        raise MercuryConfigError("Accounts are not at the same underlying bank.")
    if destination.get("canReceiveTransactions") is False:
        raise MercuryConfigError("Destination cannot receive transactions.")
    init_mercury_db(); conn = db.get_conn()
    try:
        conn.cursor().execute(db.q(
            "INSERT INTO mercury_account_config (environment, source_account_id, "
            "destination_account_id, confirmed_at) VALUES (?, ?, ?, ?) "
            "ON CONFLICT (environment) DO UPDATE SET "
            "source_account_id=excluded.source_account_id, "
            "destination_account_id=excluded.destination_account_id, "
            "confirmed_at=excluded.confirmed_at"),
            ("production", source["id"], destination["id"], db._now()))
        conn.commit()
    finally:
        conn.close()
    out = {"configured": True, "environment": "production", "config_source": "confirmed",
           "same_underlying_bank": True, "routing_last4": mask(routing(source)),
           "source": public_account(source), "destination": public_account(destination),
           "transfers_enabled": False}
    audit("production_accounts_confirmed",
          {"source": out["source"]["id"], "destination": out["destination"]["id"]})
    return out


def create_job(key: str, amount_cents: int) -> tuple[dict, bool]:
    """Queue one job durably. This alone moves nothing; the worker does."""
    request_hash = hashlib.sha256(json.dumps(
        {"amount_cents": amount_cents, "currency": db.CURRENCY,
         "provider": f"mercury-{mercury_env()}"}, sort_keys=True).encode()).hexdigest()
    init_mercury_db()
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
            return _job(row), False
        # One pool, one hold table, one key namespace: a movement order
        # (or stray hold) with this key is a clean conflict, not a crash
        # on the mercury_holds primary key.
        cur.execute(db.q("SELECT 1 FROM movement_orders WHERE "
                         "idempotency_key = ? UNION SELECT 1 FROM "
                         "mercury_holds WHERE idempotency_key = ?"),
                    (key, key))
        if cur.fetchone() is not None:
            raise db.IdempotencyConflict(key)
        today = datetime.now(timezone.utc).date().isoformat()
        cur.execute(db.q(
            "SELECT COALESCE(SUM(amount_cents),0) FROM mercury_transfer_jobs "
            "WHERE substr(created_at,1,10) = ? AND status NOT IN ('FAILED','REVERSED')"),
            (today,))
        if int(cur.fetchone()[0]) + amount_cents > daily_max_cents():
            raise DailyCapExceeded("Amount exceeds MERCURY_DAILY_MAX_CENTS for today (UTC).")
        now = db._now()
        cur.execute(
            db.q("INSERT INTO mercury_transfer_jobs (idempotency_key, "
                 "request_hash, amount_cents, currency, status, created_at, "
                 "updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)"),
            (key, request_hash, amount_cents, db.CURRENCY, QUEUED, now, now))
        # Negative only, through the single ledger writer: queueing can
        # never credit production (db.insert_ledger_entry authority).
        db.insert_ledger_entry(
            cur, f"mercury_{mercury_env()}", -amount_cents,
             f"MERCURY_{mercury_env().upper()}_QUEUED", f"mercury:{key}", now)
        cur.execute(db.q(
            "INSERT INTO mercury_holds (idempotency_key, environment, "
            "amount_cents, status, job_status, created_at, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)"),
            (key, mercury_env(), amount_cents, HOLD_ACTIVE, QUEUED, now, now))
        row = _fetch(cur, key)
        conn.commit()
        return _job(row), True
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    finally:
        conn.close()


def transition(key, from_statuses, to_status, *, debit_id=None,
               credit_id=None, failure_reason=None) -> dict | None:
    init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        db._begin(conn)
        placeholders = ",".join("?" for _ in from_statuses)
        cur.execute(
            db.q(f"UPDATE mercury_transfer_jobs SET status = ?, updated_at = ?, "
                 f"debit_transaction_id = COALESCE(?, debit_transaction_id), "
                 f"credit_transaction_id = COALESCE(?, credit_transaction_id), "
                 f"failure_reason = COALESCE(?, failure_reason) "
                 f"WHERE idempotency_key = ? AND status IN ({placeholders})"),
            (to_status, db._now(), debit_id, credit_id,
             (failure_reason or None) and failure_reason[:300],
             key, *from_statuses))
        won = cur.rowcount == 1
        row = _fetch(cur, key)
        if won and row is not None:
            # Hold follows the job in the SAME transaction, only for the
            # caller that won the transition: FAILED/REVERSED releases
            # exactly once, and no positive ledger entry is needed.
            hold, now = _HOLD_FOR[to_status], db._now()
            cur.execute(db.q(
                "UPDATE mercury_holds SET status = ?, job_status = ?, "
                "updated_at = ?, released_at = ? WHERE idempotency_key = ?"),
                (hold, to_status, now,
                 now if hold == HOLD_RELEASED else None, key))
        conn.commit()
        return _job(row) if row else None
    finally:
        conn.close()


def list_holds(limit=100) -> list[dict]:
    init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q(
            "SELECT idempotency_key, amount_cents, status, job_status, "
            "created_at, updated_at, released_at FROM mercury_holds "
            "WHERE environment = ? ORDER BY created_at DESC LIMIT ?"),
            (mercury_env(), min(int(limit), 500)))
        keys = ("idempotency_key", "amount_cents", "status", "job_status",
                "created_at", "updated_at", "released_at")
        return [dict(zip(keys, r)) for r in cur.fetchall()]
    finally:
        conn.close()


def hold_totals() -> dict:
    init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q(
            "SELECT status, COALESCE(SUM(amount_cents),0), COUNT(*) "
            "FROM mercury_holds WHERE environment = ? GROUP BY status"),
            (mercury_env(),))
        return {r[0]: {"amount_cents": int(r[1]), "holds": r[2]}
                for r in cur.fetchall()}
    finally:
        conn.close()


def claim_next_queued() -> dict | None:
    """Atomically claim the oldest QUEUED job (QUEUED -> SUBMITTING)."""
    init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        db._begin(conn)
        lock = " FOR UPDATE SKIP LOCKED" if db.database_url() else ""
        cur.execute(db.q(f"SELECT {_COLS} FROM mercury_transfer_jobs "
                         f"WHERE status = ? ORDER BY created_at LIMIT 1{lock}"),
                    (QUEUED,))
        row = cur.fetchone()
        if row is None:
            conn.commit()
            return None
        cur.execute(db.q("UPDATE mercury_transfer_jobs SET status = ?, "
                         "updated_at = ? WHERE idempotency_key = ? AND status = ?"),
                    (SUBMITTING, db._now(), row[0], QUEUED))
        won = cur.rowcount == 1
        if won:  # hold stays ACTIVE; keep its job_status truthful
            cur.execute(db.q("UPDATE mercury_holds SET job_status = ?, "
                             "updated_at = ? WHERE idempotency_key = ?"),
                        (SUBMITTING, db._now(), row[0]))
        row = _fetch(cur, row[0])
        conn.commit()
        return _job(row) if won else None
    finally:
        conn.close()


def list_jobs(statuses, limit=200) -> list[dict]:
    init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        placeholders = ",".join("?" for _ in statuses)
        cur.execute(db.q(f"SELECT {_COLS} FROM mercury_transfer_jobs "
                         f"WHERE status IN ({placeholders}) "
                         f"ORDER BY created_at LIMIT ?"),
                    (*statuses, int(limit)))
        return [_job(r) for r in cur.fetchall()]
    finally:
        conn.close()


def resolve_unknown(key, resolution, *, confirm=False, debit_id=None,
                    credit_id=None, note="") -> dict | None:
    """Human drill only: dashboard checked first, transfers off.

    not_executed -> FAILED; executed requires both Mercury transaction
    IDs and returns to SUBMITTED so sync, not a human guess, settles it.
    """
    validate_environment()
    if confirm is not True:
        raise MercuryConfigError("Explicit confirm=true is required.")
    if transfers_enabled():
        raise MercuryConfigError("Disable transfers before resolving UNKNOWN.")
    job = get_job(key)
    if job is None:
        return None
    if job["status"] != UNKNOWN:
        raise MercuryConfigError("Only UNKNOWN jobs can be manually resolved.")
    if resolution == "not_executed":
        out = transition(key, (UNKNOWN,), FAILED,
                         failure_reason="Manually verified not executed in Mercury.")
    elif resolution == "executed" and debit_id and credit_id:
        out = transition(key, (UNKNOWN,), SUBMITTED, debit_id=debit_id,
                         credit_id=credit_id)
    else:
        raise MercuryConfigError(
            "Use not_executed, or executed with both transaction IDs.")
    audit("unknown_manually_resolved",
          {"idempotency_key": key, "resolution": resolution, "note": note[:200]})
    return out


def reconciliation_summary() -> dict:
    init_mercury_db(); conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute("SELECT status, COUNT(*), COALESCE(SUM(amount_cents),0) "
                    "FROM mercury_transfer_jobs GROUP BY status")
        by = {r[0]: {"jobs": r[1], "amount_cents": int(r[2])} for r in cur.fetchall()}
        today = datetime.now(timezone.utc).date().isoformat()
        cur.execute(db.q("SELECT COALESCE(SUM(amount_cents),0) FROM mercury_transfer_jobs "
                         "WHERE substr(created_at,1,10)=? AND status NOT IN ('FAILED','REVERSED')"),
                    (today,))
        daily = int(cur.fetchone()[0])
    finally:
        conn.close()
    return {"environment": mercury_env(), "by_status": by,
            "daily_total_cents": daily, "daily_max_cents": daily_max_cents(),
            "needs_attention": list_jobs((UNKNOWN, FAILED), 50)}
