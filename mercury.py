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
    if value <= 0 or value > 2**63 - 1:
        raise MercuryConfigError(f"{name} must be positive BIGINT.")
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
        # Legacy sandbox/Transfer Plaid secrets stay forbidden. The
        # separate PLAID_READONLY_* names are the one narrow exception:
        # plaid_readonly.py can only read masked accounts/balance, is
        # off by default, and contains no Transfer or Auth-number code.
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
    return f"...{value[-4:]}" if isinstance(value, str) and value else None


def cents_to_dollars(cents: int) -> float:
    # Mercury amount is a JSON number in dollars, cent precision.
    return round(cents / 100, 2)


def dollars_to_cents(value) -> int:
    """Strict dollars -> cents. Parsing means reading correctly:
    bool, missing, non-finite, sub-cent (0.999 is not 100c) and
    out-of-BIGINT amounts are refused as unknown, never rounded or
    defaulted to $0. Exact trailing zeros (1.100) are fine."""
    from decimal import Decimal, InvalidOperation
    if value is None or isinstance(value, bool) or not isinstance(
            value, (int, float, str, Decimal)):
        raise MercuryUnknown("Mercury amount is missing or malformed; "
                             "balance unknown, not $0.")
    try:
        amount = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, ValueError):
        raise MercuryUnknown("Mercury amount is malformed; unknown, not $0.")
    cents = amount * 100
    if (not amount.is_finite() or cents != cents.to_integral_value()
            or abs(cents) > 2**63 - 1):
        raise MercuryUnknown("Mercury amount is not exact BIGINT cents; "
                             "unknown, not rounded.")
    return int(cents)


def _cents_or_none(value):
    try:
        return dollars_to_cents(value)
    except MercuryUnknown:
        return None


def _list_field(data, name: str) -> list[dict]:
    """A present empty list is a real answer; a missing/malformed
    envelope is unknown, never an empty account/transaction list."""
    rows = data.get(name) if isinstance(data, dict) else None
    if not isinstance(rows, list) or not all(
            isinstance(r, dict) for r in rows):
        raise MercuryUnknown(f"Mercury returned no usable {name} list; "
                             "unknown, not empty.")
    return rows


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
            data = json.loads(resp.read().decode() or "{}")
        if not isinstance(data, dict):
            raise MercuryUnknown("Mercury response is not a JSON object; "
                                 "outcome unknown, never guessed.")
        return data
    except urllib.error.HTTPError as exc:
        try:
            detail = _error_detail(exc.read().decode(errors="replace"))
        except Exception:
            detail = ""
        message = f"Mercury HTTP {exc.code}" + (f": {detail}" if detail else "")
        if exc.code in (400, 401, 403, 404, 422):
            raise MercuryRejected(message)
        raise MercuryUnknown(message)
    except MercuryUnknown:
        raise
    except Exception as exc:
        raise MercuryUnknown(f"Mercury request outcome unknown: {type(exc).__name__}")


def get_accounts() -> list[dict]:
    return _list_field(_request("GET", "/accounts"), "accounts")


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
    return _list_field(_request(
        "GET", f"/account/{account_id}/transactions?{query}"),
        "transactions")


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
            # Capability booleans exactly as Mercury returns them;
            # absent/non-boolean is null (unknown), never guessed.
            "can_receive_transactions": (a.get("canReceiveTransactions")
                if isinstance(a.get("canReceiveTransactions"), bool)
                else None),
            "can_send_real_time_payments": (
                a.get("canSendRealTimePayments")
                if isinstance(a.get("canSendRealTimePayments"), bool)
                else None),
            # Missing/malformed balance is null (unknown), never $0.
            "available_balance_cents": _cents_or_none(a.get("availableBalance")),
            "current_balance_cents": _cents_or_none(a.get("currentBalance"))}


# --- storage -------------------------------------------------------------

def init_mercury_db() -> None:
    db.init_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        db._lock_init(conn, cur)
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
            # Multi-account Injector (injector.py). Registry of the
            # operator-enrolled production accounts: seeded ONLY with
            # the already-confirmed pair (below), every other active
            # account needs an explicit confirm=true enrollment while
            # all movement gates are off. Full account ID is internal;
            # name/kind/last4/routing hash are the only metadata kept
            # (never a full account or routing number). Disenrollment
            # is a status, never a delete, so history survives.
            # injector_internal_credits is the Injector's once-only
            # destination credit for a SETTLED Blaze internal transfer
            # between enrolled accounts (the source hold stays SPENT,
            # so consolidated held is unchanged). New account columns
            # are nullable and backfilled from the confirmed pair --
            # truthful, because every pre-existing job/order/hold was
            # that pair -- so a retained old deploy still runs and the
            # $26 in / $26 out injection history is untouched.
            12: ["""CREATE TABLE IF NOT EXISTS mercury_enrolled_accounts (
                   environment TEXT NOT NULL,
                   account_id TEXT NOT NULL,
                   role TEXT NOT NULL,
                   name TEXT,
                   kind TEXT,
                   account_last4 TEXT,
                   routing_last4 TEXT,
                   routing_ref TEXT,
                   status TEXT NOT NULL,
                   enrolled_at TEXT NOT NULL,
                   updated_at TEXT NOT NULL,
                   disenrolled_at TEXT,
                   PRIMARY KEY (environment, account_id))""",
                 """CREATE TABLE IF NOT EXISTS injector_internal_credits (
                   idempotency_key TEXT PRIMARY KEY,
                   environment TEXT NOT NULL,
                   source_account_id TEXT NOT NULL,
                   destination_account_id TEXT NOT NULL,
                   amount_cents BIGINT NOT NULL CHECK (amount_cents > 0),
                   status TEXT NOT NULL,
                   created_at TEXT NOT NULL,
                   updated_at TEXT NOT NULL)""",
                 "ALTER TABLE mercury_transfer_jobs ADD COLUMN source_account_id TEXT",
                 "ALTER TABLE mercury_transfer_jobs ADD COLUMN destination_account_id TEXT",
                 "ALTER TABLE mercury_holds ADD COLUMN source_account_id TEXT",
                 "ALTER TABLE movement_orders ADD COLUMN source_account_id TEXT",
                 "ALTER TABLE movement_orders ADD COLUMN destination_account_id TEXT",
                 "ALTER TABLE deposit_intents ADD COLUMN destination_account_id TEXT",
                 "ALTER TABLE injector_cycles ADD COLUMN account_metrics TEXT",
                 # Seed the confirmed pair only; timestamps reuse the
                 # confirmation time, metadata fills in on re-enroll.
                 """INSERT INTO mercury_enrolled_accounts (environment,
                    account_id, role, status, enrolled_at, updated_at)
                    SELECT environment, source_account_id, 'primary_source',
                    'ENROLLED', confirmed_at, confirmed_at
                    FROM mercury_account_config
                    WHERE environment = 'production'
                    ON CONFLICT (environment, account_id) DO NOTHING""",
                 """INSERT INTO mercury_enrolled_accounts (environment,
                    account_id, role, status, enrolled_at, updated_at)
                    SELECT environment, destination_account_id,
                    'confirmed_destination', 'ENROLLED', confirmed_at,
                    confirmed_at FROM mercury_account_config
                    WHERE environment = 'production'
                    ON CONFLICT (environment, account_id) DO NOTHING""",
                 """UPDATE mercury_transfer_jobs SET
                    source_account_id = (SELECT source_account_id FROM
                      mercury_account_config WHERE environment='production'),
                    destination_account_id = (SELECT destination_account_id
                      FROM mercury_account_config WHERE environment='production')
                    WHERE source_account_id IS NULL AND EXISTS (SELECT 1 FROM
                      mercury_account_config WHERE environment='production')""",
                 """UPDATE mercury_holds SET source_account_id = (SELECT
                    source_account_id FROM mercury_account_config
                    WHERE environment='production')
                    WHERE source_account_id IS NULL AND environment='production'""",
                 """UPDATE movement_orders SET source_account_id = (SELECT
                    source_account_id FROM mercury_account_config
                    WHERE environment='production')
                    WHERE source_account_id IS NULL AND environment='production'""",
                 """UPDATE movement_orders SET destination_account_id =
                    (SELECT destination_account_id FROM mercury_account_config
                     WHERE environment='production')
                    WHERE destination_account_id IS NULL
                      AND rail='internal_transfer_approval'""",
                 """UPDATE deposit_intents SET destination_account_id =
                    (SELECT source_account_id FROM mercury_account_config
                     WHERE environment='production')
                    WHERE destination_account_id IS NULL
                      AND environment='production'"""],
            # Injector Automation (injector_automation.py): durable
            # operator rules (disabled on creation, immutable) and
            # exactly-once claims. UNIQUE(rule_id, trigger_key) is the
            # database guarantee that one injection / threshold
            # crossing fires a rule at most once; action_key is the
            # deterministic job/order idempotency key, so a crash
            # between claim and queue resumes the same action, never a
            # second one. No money is stored or created here: amounts
            # are instructions against the Injector pool only.
            13: ["""CREATE TABLE IF NOT EXISTS injector_automation_rules (
                   rule_id TEXT PRIMARY KEY,
                   request_hash TEXT NOT NULL,
                   environment TEXT NOT NULL,
                   enabled INTEGER NOT NULL DEFAULT 0,
                   dry_run INTEGER NOT NULL DEFAULT 0,
                   trigger_type TEXT NOT NULL,
                   source_account_id TEXT NOT NULL,
                   action_rail TEXT NOT NULL,
                   destination_account_id TEXT,
                   recipient_id TEXT,
                   purpose_category TEXT,
                   purpose_additional_info TEXT,
                   charge_type TEXT,
                   fixed_amount_cents BIGINT,
                   percent_basis_points INTEGER,
                   min_keep_cents BIGINT NOT NULL DEFAULT 0,
                   threshold_cents BIGINT,
                   threshold_armed INTEGER NOT NULL DEFAULT 1,
                   threshold_epoch BIGINT NOT NULL DEFAULT 0,
                   cooldown_seconds BIGINT NOT NULL DEFAULT 0,
                   allow_internal_credits INTEGER NOT NULL DEFAULT 0,
                   armed_at TEXT NOT NULL,
                   last_fired_at TEXT,
                   created_at TEXT NOT NULL,
                   updated_at TEXT NOT NULL)""",
                 """CREATE TABLE IF NOT EXISTS injector_automation_events (
                   event_id TEXT PRIMARY KEY,
                   rule_id TEXT NOT NULL,
                   trigger_key TEXT NOT NULL,
                   trigger_type TEXT NOT NULL,
                   status TEXT NOT NULL,
                   amount_cents BIGINT NOT NULL CHECK (amount_cents > 0),
                   available_cents BIGINT NOT NULL,
                   action_key TEXT NOT NULL UNIQUE,
                   detail TEXT NOT NULL,
                   created_at TEXT NOT NULL,
                   updated_at TEXT NOT NULL,
                   UNIQUE (rule_id, trigger_key))""",
                 """CREATE INDEX IF NOT EXISTS injector_automation_events_rule
                    ON injector_automation_events (rule_id, created_at)"""],
            # Ryan structure (ryan_structure.py): a signed webhook
            # notice leaves one deduped verification request, checked
            # by the next successful Injector cycle; it credits and
            # moves nothing. Invoice links name one verified Mercury
            # invoice and one deposit intent; a receipt uses the link
            # only after that intent settles by a real Injector credit.
            14: ["""CREATE TABLE IF NOT EXISTS injector_verification_requests (
                   event_id TEXT PRIMARY KEY,
                   event_type TEXT NOT NULL,
                   resource_id_masked TEXT,
                   status TEXT NOT NULL,
                   requested_at TEXT NOT NULL,
                   verified_at TEXT)""",
                 """CREATE TABLE IF NOT EXISTS mercury_invoice_deposit_links (
                   invoice_id TEXT PRIMARY KEY,
                   invoice_number TEXT,
                   deposit_intent_key TEXT NOT NULL UNIQUE,
                   created_at TEXT NOT NULL)""",
                 """CREATE TABLE IF NOT EXISTS plaid_readonly_source_checks (
                   check_id TEXT PRIMARY KEY,
                   plaid_environment TEXT NOT NULL,
                   account_ref TEXT,
                   account_mask TEXT,
                   amount_cents BIGINT NOT NULL,
                   available_cents BIGINT,
                   currency TEXT,
                   result TEXT NOT NULL,
                   detail TEXT NOT NULL,
                   checked_at TEXT NOT NULL)""",
                 """CREATE TABLE IF NOT EXISTS mercury_invoice_plaid_checks (
                   invoice_id TEXT PRIMARY KEY,
                   check_id TEXT NOT NULL UNIQUE,
                   created_at TEXT NOT NULL)"""],
            # Dual-layer ledger (journal_chart.py / dual_ledger.py):
            # persisted double-entry lines, written by the single
            # ledger writer in the same transaction as each entry.
            # db.init_db creates the same table IF NOT EXISTS (sandbox
            # writers never init Mercury); this records the version.
            # Backfill derives lines only from existing entries.
            15: ["""CREATE TABLE IF NOT EXISTS journal_lines (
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
                   UNIQUE (ledger_entry_id, line_no))""",
                 """CREATE INDEX IF NOT EXISTS journal_lines_account
                    ON journal_lines (ledger_account_id, account_code)"""],
            # Bounded exact-deposit pool rules. Nullable/defaulted, so
            # existing rules and a retained old deploy keep their meaning.
            16: ["ALTER TABLE injector_automation_rules ADD COLUMN min_trigger_cents BIGINT",
                 "ALTER TABLE injector_automation_rules ADD COLUMN max_trigger_cents BIGINT",
                 "ALTER TABLE injector_automation_rules ADD COLUMN rule_daily_max_cents BIGINT",
                 "ALTER TABLE injector_automation_rules ADD COLUMN exact_trigger_amount INTEGER NOT NULL DEFAULT 0"],
            # Payer injector (payer_injector.py): the default-off
            # outbound authority. Authorizations are immutable except
            # revocation and bind one rail to enrolled Mercury
            # account(s) (full IDs internal only) or to hashed ACH
            # enrollment refs plus a secret-store NAME; no bank number
            # or token value is ever stored. Payouts reuse
            # mercury_holds under a deterministic action_key (the
            # Mercury job key on the internal rail), so settled held
            # money can never be spent twice across rails. Provider
            # transfer/authorization IDs are hashed refs; Mercury
            # transaction/return IDs are internal only, so the
            # Injector can exclude Blaze's own legs.
            17: ["""CREATE TABLE IF NOT EXISTS payer_authorizations (
                   authorization_ref TEXT PRIMARY KEY,
                   request_hash TEXT NOT NULL,
                   environment TEXT NOT NULL,
                   rail TEXT NOT NULL,
                   status TEXT NOT NULL,
                   source_account_id TEXT NOT NULL,
                   destination_account_id TEXT,
                   enrollment_ref TEXT,
                   item_ref TEXT,
                   account_ref TEXT,
                   token_secret_ref TEXT,
                   method TEXT NOT NULL,
                   max_cents BIGINT NOT NULL CHECK (max_cents > 0),
                   currency TEXT NOT NULL,
                   consent_confirmed INTEGER NOT NULL,
                   expires_at TEXT NOT NULL,
                   authorized_at TEXT NOT NULL,
                   revoked_at TEXT,
                   created_at TEXT NOT NULL,
                   updated_at TEXT NOT NULL)""",
                 """CREATE TABLE IF NOT EXISTS payer_payouts (
                   payout_ref TEXT PRIMARY KEY,
                   request_hash TEXT NOT NULL,
                   authorization_ref TEXT NOT NULL,
                   environment TEXT NOT NULL,
                   rail TEXT NOT NULL,
                   direction TEXT NOT NULL,
                   amount_cents BIGINT NOT NULL CHECK (amount_cents > 0),
                   currency TEXT NOT NULL,
                   status TEXT NOT NULL,
                   action_key TEXT NOT NULL UNIQUE,
                   source_account_id TEXT NOT NULL,
                   destination_account_id TEXT,
                   provider_authorization_ref TEXT,
                   transfer_ref TEXT,
                   mercury_transaction_id TEXT,
                   return_transaction_id TEXT,
                   return_code TEXT,
                   blocking INTEGER NOT NULL DEFAULT 0,
                   failure_reason TEXT,
                   expires_at TEXT NOT NULL,
                   reserved_at TEXT,
                   settled_at TEXT,
                   returned_at TEXT,
                   acknowledged_at TEXT,
                   created_at TEXT NOT NULL,
                   updated_at TEXT NOT NULL)""",
                 """CREATE INDEX IF NOT EXISTS payer_payouts_status
                    ON payer_payouts (environment, status, created_at)"""],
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
            "released_at, source_account_id) SELECT idempotency_key, ?, amount_cents, "
            "CASE WHEN status IN ('FAILED','REVERSED') THEN 'RELEASED' "
            "WHEN status IN ('SUBMITTED','SETTLED','UNKNOWN') THEN 'SPENT' "
            "ELSE 'ACTIVE' END, status, created_at, updated_at, "
            "CASE WHEN status IN ('FAILED','REVERSED') THEN updated_at END, "
            "source_account_id "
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
         "created_at, updated_at, source_account_id, destination_account_id")


def _job(row) -> dict:
    job = dict(zip([c.strip() for c in _COLS.split(",")], row))
    job.pop("request_hash", None)
    # Full account IDs never leave the process: masked + opaque ref.
    # Internal callers use job_accounts() when they need the real IDs.
    for label in ("source", "destination"):
        account_id = job.pop(f"{label}_account_id", None)
        job[f"{label}_account"] = mask(account_id)
        job[f"{label}_account_ref"] = (account_ref(account_id)
                                       if account_id else None)
    return job


def job_accounts(key: str) -> tuple[str | None, str | None]:
    """(source, destination) full IDs for one job. Internal only."""
    init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q("SELECT source_account_id, destination_account_id "
                         "FROM mercury_transfer_jobs "
                         "WHERE idempotency_key = ?"), (key,))
        row = cur.fetchone()
        return (row[0], row[1]) if row else (None, None)
    finally:
        conn.close()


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
        balance = _cents_or_none(src.get("availableBalance")) or 0  # rank only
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
        cur = conn.cursor()
        cur.execute(db.q(
            "INSERT INTO mercury_account_config (environment, source_account_id, "
            "destination_account_id, confirmed_at) VALUES (?, ?, ?, ?) "
            "ON CONFLICT (environment) DO UPDATE SET "
            "source_account_id=excluded.source_account_id, "
            "destination_account_id=excluded.destination_account_id, "
            "confirmed_at=excluded.confirmed_at"),
            ("production", source["id"], destination["id"], db._now()))
        # The confirmed pair IS the default registry. A previous pair
        # stays enrolled (its history and balance are real) but loses
        # the primary/destination roles to the newly confirmed pair.
        cur.execute("UPDATE mercury_enrolled_accounts SET role = 'enrolled' "
                    "WHERE environment = 'production' AND role IN "
                    "('primary_source', 'confirmed_destination')")
        _upsert_enrolled(cur, source, "primary_source")
        _upsert_enrolled(cur, destination, "confirmed_destination")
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


# --- enrolled account registry (multi-account Injector) -----------------
# Production only. The Injector polls, and every rail may draw on, ONLY
# accounts the operator enrolled here: the confirmed pair by default,
# any other active Mercury account by explicit confirm=true while every
# movement gate is off. Enrollment reads GET /accounts once and moves
# nothing; it credits nothing either -- an enrolled account's balance
# becomes Blaze money only as the Injector sees its settled deposits
# (and outflows) on the next cycle, drift-flagged like any other.

_ENROLLED_COLS = ("account_id, role, name, kind, account_last4, "
                  "routing_last4, routing_ref, status, enrolled_at, "
                  "updated_at, disenrolled_at")


def _routing_of(a: dict) -> str:
    return "".join(c for c in str(a.get("routingNumber") or "") if c.isdigit())


def _upsert_enrolled(cur, a: dict, role: str) -> None:
    routing = _routing_of(a)
    now = db._now()
    cur.execute(db.q(
        "INSERT INTO mercury_enrolled_accounts (environment, account_id, "
        "role, name, kind, account_last4, routing_last4, routing_ref, "
        "status, enrolled_at, updated_at, disenrolled_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'ENROLLED', ?, ?, NULL) "
        "ON CONFLICT (environment, account_id) DO UPDATE SET "
        "role=excluded.role, name=excluded.name, kind=excluded.kind, "
        "account_last4=excluded.account_last4, "
        "routing_last4=excluded.routing_last4, "
        "routing_ref=excluded.routing_ref, status='ENROLLED', "
        "updated_at=excluded.updated_at, disenrolled_at=NULL"),
        ("production", a["id"], role, a.get("name"), a.get("kind"),
         mask(str(a.get("accountNumber") or "")), mask(routing),
         hashlib.sha256(f"blaze-routing:{routing}".encode()).hexdigest()[:16]
         if routing else None, now, now))


def enrolled_accounts() -> list[dict]:
    """Internal enrolled rows (full IDs), primary first. Production
    only; sandbox has its single dummy pair and no registry."""
    if not is_production():
        return []
    init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(
            f"SELECT {_ENROLLED_COLS} FROM mercury_enrolled_accounts "
            "WHERE environment = 'production' AND status = 'ENROLLED' "
            "ORDER BY CASE role WHEN 'primary_source' THEN 0 "
            "WHEN 'confirmed_destination' THEN 1 ELSE 2 END, "
            "enrolled_at, account_id")
        keys = [c.strip() for c in _ENROLLED_COLS.split(",")]
        return [dict(zip(keys, r)) for r in cur.fetchall()]
    finally:
        conn.close()


def public_enrolled(a: dict) -> dict:
    """Masked registry row: opaque ref + last4, never a full ID/number.
    A pair seeded by migration has no name/last4 until the operator
    re-enrolls it (idempotent) or re-confirms the pair; said, not faked."""
    return {"account_ref": account_ref(a["account_id"]),
            "account": mask(a["account_id"]), "role": a["role"],
            "name": a.get("name"), "kind": a.get("kind"),
            "account_last4": a.get("account_last4"),
            "routing_last4": a.get("routing_last4"),
            "status": a["status"], "enrolled_at": a["enrolled_at"]}


def resolve_enrolled(ref: str | None = None, *,
                     default_id: str | None = None) -> dict:
    """One enrolled account by opaque ref, or the default (confirmed
    primary unless the caller names another default). Unenrolled,
    disenrolled and unknown refs are refused, never guessed."""
    rows = enrolled_accounts()
    if ref:
        found = [r for r in rows if account_ref(r["account_id"]) == ref]
        if len(found) != 1:
            raise MercuryConfigError(
                "account_ref is not an enrolled Mercury account; enroll "
                "it first (POST /v1/mercury/injector/accounts/enroll).")
        return found[0]
    if default_id:
        found = [r for r in rows if r["account_id"] == default_id]
        if found:
            return found[0]
        raise MercuryConfigError("The default account is not enrolled.")
    config = configured_accounts()
    if config:
        found = [r for r in rows
                 if r["account_id"] == config["source_account_id"]]
        if found:
            return found[0]
    raise MercuryConfigError(
        "No enrolled Mercury account yet; confirm the production pair "
        "first.")


def _registry_gates_off() -> None:
    on = [n for n, v in os.environ.items()
          if (n == "MERCURY_TRANSFERS_ENABLED"
              or (n.startswith("MOVEMENT") and n.endswith("_ENABLED")))
          and v.strip().lower() == "true"]
    if on:
        raise MercuryConfigError(
            "Disable every movement gate before changing the enrolled "
            f"account registry ({', '.join(sorted(on))} is on).")


def enroll_account(ref: str, confirm: bool = False) -> dict:
    """Enroll one active Mercury account. Read-only at Mercury (one
    GET /accounts), moves and credits nothing; the next Injector cycle
    starts polling it. Idempotent: re-enrolling refreshes masked
    metadata (e.g. for the migration-seeded pair) and keeps the role.
    Any underlying bank may enroll -- deposits and external rails work
    per account -- but an internal transfer still needs one bank."""
    if validate_environment() != "production":
        raise MercuryConfigError("The registry is production only.")
    if confirm is not True:
        raise MercuryConfigError("Explicit confirm=true is required.")
    _registry_gates_off()
    if configured_accounts() is None:
        raise MercuryConfigError(
            "Confirm the production pair first; it is the default "
            "registry and the primary source.")
    found = [a for a in get_accounts()
             if a.get("id") and account_ref(a["id"]) == ref]
    if len(found) != 1:
        raise MercuryConfigError("account_ref was not found uniquely.")
    a = found[0]
    if (a.get("status") != "active" or a.get("type") not in (None, "mercury")
            or not _routing_of(a)):
        raise MercuryConfigError(
            "Only an active Mercury account can be enrolled.")
    existing = {r["account_id"]: r for r in enrolled_accounts()}
    role = existing.get(a["id"], {}).get("role", "enrolled")
    init_mercury_db()
    conn = db.get_conn()
    try:
        _upsert_enrolled(conn.cursor(), a, role)
        conn.commit()
    finally:
        conn.close()
    row = resolve_enrolled(ref)
    audit("injector_account_enrolled",
          {"account": mask(a["id"]), "role": role})
    return {**public_enrolled(row), "transfers_enabled": False,
            "detail": "Enrolled. Nothing credited or moved; the next "
                      "Injector cycle polls this account and credits "
                      "only settled deposits it actually sees."}


def disenroll_account(ref: str, confirm: bool = False) -> dict:
    """Stop polling/spending one account, only when it is provably
    empty and idle. History rows are preserved (status, not delete),
    so re-enrolling resumes the same ledger. The confirmed pair cannot
    be removed here: re-confirm a different pair first."""
    if validate_environment() != "production":
        raise MercuryConfigError("The registry is production only.")
    if confirm is not True:
        raise MercuryConfigError("Explicit confirm=true is required.")
    _registry_gates_off()
    row = resolve_enrolled(ref)
    account_id = row["account_id"]
    config = configured_accounts() or {}
    if account_id in (config.get("source_account_id"),
                      config.get("destination_account_id")):
        raise MercuryConfigError(
            "The confirmed pair cannot be disenrolled; re-confirm a "
            "different pair first.")
    init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        db._begin(conn)
        def count(sql, args):
            cur.execute(db.q(sql), args)
            return int(cur.fetchone()[0])
        blockers = []
        if count("SELECT COUNT(*) FROM mercury_holds WHERE "
                 "source_account_id = ? AND status = 'ACTIVE'",
                 (account_id,)):
            blockers.append("active holds")
        if count("SELECT (SELECT COUNT(*) FROM mercury_injections WHERE "
                 "source_account_id = ? AND status = 'PENDING') + "
                 "(SELECT COUNT(*) FROM mercury_external_outflows WHERE "
                 "source_account_id = ? AND status = 'PENDING')",
                 (account_id, account_id)):
            blockers.append("pending transactions")
        if count("SELECT COUNT(*) FROM mercury_transfer_jobs WHERE "
                 "(source_account_id = ? OR destination_account_id = ?) "
                 "AND status IN ('QUEUED','SUBMITTING','SUBMITTED','UNKNOWN')",
                 (account_id, account_id)):
            blockers.append("open transfer jobs")
        if count("SELECT COUNT(*) FROM movement_orders WHERE "
                 "(source_account_id = ? OR destination_account_id = ?) "
                 "AND status IN ('CREATED','APPROVED','SUBMITTING',"
                 "'PENDING_APPROVAL','AWAITING_TRANSACTION','SUBMITTED',"
                 "'UNKNOWN')", (account_id, account_id)):
            blockers.append("open movement orders")
        # Held, same arithmetic as injector.pool_balance for one account.
        held = count(
            "SELECT (SELECT COALESCE(SUM(amount_cents),0) FROM "
            " mercury_injections WHERE source_account_id = ? AND "
            " status = 'CREDITED') + (SELECT COALESCE(SUM(amount_cents),0) "
            " FROM mercury_external_outflows WHERE source_account_id = ? "
            " AND status = 'RECORDED') + (SELECT "
            " COALESCE(SUM(amount_cents),0) FROM injector_internal_credits "
            " WHERE destination_account_id = ? AND status = 'CREDITED') "
            "- (SELECT COALESCE(SUM(amount_cents),0) FROM mercury_holds "
            " WHERE source_account_id = ? AND status = 'SPENT')",
            (account_id,) * 4)
        if held != 0:
            blockers.append(f"a nonzero pool balance ({held} cents held)")
        if count("SELECT COUNT(*) FROM mercury_transfer_jobs WHERE "
                 "destination_account_id = ? AND status = 'SETTLED' AND "
                 "idempotency_key NOT IN (SELECT idempotency_key FROM "
                 "injector_internal_credits)", (account_id,)):
            blockers.append("a settled internal transfer not yet "
                            "credited by the Injector")
        if blockers:
            conn.rollback()
            raise MercuryConfigError(
                "Refusing to disenroll an account with "
                + ", ".join(blockers)
                + "; settle or move the money first. History is never "
                  "deleted either way.")
        now = db._now()
        cur.execute(db.q(
            "UPDATE mercury_enrolled_accounts SET status = 'DISENROLLED', "
            "disenrolled_at = ?, updated_at = ? WHERE environment = "
            "'production' AND account_id = ? AND status = 'ENROLLED'"),
            (now, now, account_id))
        conn.commit()
    finally:
        conn.close()
    audit("injector_account_disenrolled", {"account": mask(account_id)})
    return {**public_enrolled({**row, "status": "DISENROLLED"}),
            "transfers_enabled": False,
            "detail": "Disenrolled: no longer polled or spendable. All "
                      "history is preserved; re-enrolling resumes it."}


def create_job(key: str, amount_cents: int, *,
               source_account_ref: str | None = None,
               destination_account_ref: str | None = None) -> tuple[dict, bool]:
    """Queue one job durably. This alone moves nothing; the worker does.

    Production: source/destination are ENROLLED accounts (defaults: the
    confirmed primary -> confirmed destination, so existing callers are
    unchanged), recorded on the job and its hold at queue time -- a
    later registry or pair change can never redirect a queued job, and
    the hold reserves that one account's pool only. An internal
    transfer still needs one underlying bank when both routings are
    known. Sandbox keeps its single dummy pair and takes no refs.
    """
    request = {"amount_cents": amount_cents, "currency": db.CURRENCY,
               "provider": f"mercury-{mercury_env()}"}
    if source_account_ref or destination_account_ref:
        # Only when named, so a replay of a pre-registry request (same
        # key, no refs) still hashes exactly as it did before.
        request["source_account_ref"] = source_account_ref
        request["destination_account_ref"] = destination_account_ref
    request_hash = hashlib.sha256(json.dumps(
        request, sort_keys=True).encode()).hexdigest()
    if is_production():
        validate_environment()
        config = configured_accounts()
        if config is None:
            raise MercuryConfigError("Mercury accounts are not configured.")
        src = resolve_enrolled(source_account_ref)
        dst = resolve_enrolled(
            destination_account_ref,
            default_id=None if destination_account_ref
            else config["destination_account_id"])
        if src["account_id"] == dst["account_id"]:
            raise MercuryConfigError("Source and destination must differ.")
        if (src.get("routing_ref") and dst.get("routing_ref")
                and src["routing_ref"] != dst["routing_ref"]):
            raise MercuryConfigError(
                "Internal transfers need two enrolled accounts at the "
                "same underlying bank.")
        source_id, destination_id = src["account_id"], dst["account_id"]
    else:
        if source_account_ref or destination_account_ref:
            raise MercuryConfigError(
                "Account refs are production-only; sandbox has one pair.")
        try:
            config = configured_accounts()
        except MercuryConfigError:
            config = None
        source_id = config["source_account_id"] if config else None
        destination_id = config["destination_account_id"] if config else None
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
                 "updated_at, source_account_id, destination_account_id) "
                 "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"),
            (key, request_hash, amount_cents, db.CURRENCY, QUEUED, now, now,
             source_id, destination_id))
        # Negative only, through the single ledger writer: queueing can
        # never credit production (db.insert_ledger_entry authority).
        db.insert_ledger_entry(
            cur, f"mercury_{mercury_env()}", -amount_cents,
             f"MERCURY_{mercury_env().upper()}_QUEUED", f"mercury:{key}", now,
             mercury_account_id=source_id)
        cur.execute(db.q(
            "INSERT INTO mercury_holds (idempotency_key, environment, "
            "amount_cents, status, job_status, created_at, updated_at, "
            "source_account_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?)"),
            (key, mercury_env(), amount_cents, HOLD_ACTIVE, QUEUED, now, now,
             source_id))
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
            # A payer-owned job's payout follows in the same
            # transaction (no-op for every other job). A reversal
            # blocks until a human acknowledges it in
            # payer_injector, even though the hold released here.
            cur.execute(db.q(
                "UPDATE payer_payouts SET status = ?, updated_at = ?, "
                "blocking = CASE WHEN ? = 'REVERSED' THEN 1 "
                "ELSE blocking END, "
                "settled_at = CASE WHEN ? = 'SETTLED' "
                "AND settled_at IS NULL THEN ? ELSE settled_at END, "
                "returned_at = CASE WHEN ? = 'REVERSED' "
                "AND returned_at IS NULL THEN ? ELSE returned_at END "
                "WHERE action_key = ? AND rail = 'mercury_internal'"),
                (to_status, now, to_status, to_status, now,
                 to_status, now, key))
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
            "created_at, updated_at, released_at, source_account_id "
            "FROM mercury_holds "
            "WHERE environment = ? ORDER BY created_at DESC LIMIT ?"),
            (mercury_env(), min(int(limit), 500)))
        keys = ("idempotency_key", "amount_cents", "status", "job_status",
                "created_at", "updated_at", "released_at", "source_account_id")
        out = []
        for r in cur.fetchall():
            d = dict(zip(keys, r))
            account_id = d.pop("source_account_id")
            d["source_account"] = mask(account_id)
            d["source_account_ref"] = (account_ref(account_id)
                                       if account_id else None)
            out.append(d)
        return out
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


def claim_next_queued(rule_id: str | None = None, *,
                      payer_action_keys=None) -> dict | None:
    """Atomically claim the oldest QUEUED job (QUEUED -> SUBMITTING).

    Refuses (None) while ANY job is SUBMITTING or UNKNOWN, however
    fresh: a SUBMITTING job is a write that may be in flight or may
    have landed just before a crash, and UNKNOWN is manual-only, so
    no second transfer may start beside either. The check and the
    claim are one transaction -- SQLite's BEGIN IMMEDIATE write lock,
    or on Postgres the same advisory lock create_job takes, held to
    commit -- so two claimers can never both see a clear table and
    claim different jobs.

    ``rule_id`` scopes the claim to jobs that rule actually queued:
    the job's idempotency key must be an injector_automation_events
    action_key for that rule. ``payer_action_keys`` (worker
    aggregator only) adds exactly those keys, revalidated here as
    QUEUED internal payer payouts, so one cycle claims one job
    total across the pool rule and the payer injector. The
    SUBMITTING/UNKNOWN refusal stays global, payer payouts
    included -- another rail's ambiguous write blocks this too.
    Default (both None) is the direct worker: oldest QUEUED job
    EXCLUDING payer-owned jobs, which only the aggregator's
    validated scope may claim. An explicitly empty payer scope
    with no rule claims nothing.
    """
    init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        db._begin(conn)
        if db.database_url():
            cur.execute("SELECT pg_advisory_xact_lock(727271)")
        cur.execute(db.q(
            "SELECT 1 FROM mercury_transfer_jobs WHERE status IN (?, ?) "
            "UNION SELECT 1 FROM payer_payouts WHERE status IN (?, ?) "
            "LIMIT 1"), (SUBMITTING, UNKNOWN, SUBMITTING, UNKNOWN))
        if cur.fetchone() is not None:
            conn.commit()
            return None
        lock = " FOR UPDATE SKIP LOCKED" if db.database_url() else ""
        keys = tuple(dict.fromkeys(
            k for k in (payer_action_keys or ())
            if isinstance(k, str) and k))
        conditions, args = [], []
        if rule_id is not None:
            conditions.append(
                "idempotency_key IN (SELECT action_key FROM "
                "injector_automation_events WHERE rule_id = ?)")
            args.append(rule_id)
        if keys:
            marks = ",".join("?" for _ in keys)
            conditions.append(
                "idempotency_key IN (SELECT action_key FROM "
                f"payer_payouts WHERE action_key IN ({marks}) "
                "AND rail = 'mercury_internal' AND status = 'QUEUED')")
            args += keys
        if conditions:
            scope = " AND (" + " OR ".join(conditions) + ")"
        elif payer_action_keys is not None:
            scope = " AND 1 = 0"  # explicit empty payer scope
        else:
            scope = (" AND idempotency_key NOT IN "
                     "(SELECT action_key FROM payer_payouts)")
        cur.execute(db.q(f"SELECT {_COLS} FROM mercury_transfer_jobs "
                         f"WHERE status = ?{scope} "
                         f"ORDER BY created_at, idempotency_key "
                         f"LIMIT 1{lock}"),
                    (QUEUED, *args))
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
            # A payer-owned job's payout is SUBMITTING in the same
            # transaction, so no reader sees a queued payout beside
            # an in-flight write.
            cur.execute(db.q("UPDATE payer_payouts SET status = ?, "
                             "updated_at = ? WHERE action_key = ? "
                             "AND status = ?"),
                        (SUBMITTING, db._now(), row[0], QUEUED))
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


def _resolve_manually(key, resolution, from_status, event, *,
                      confirm=False, debit_id=None, credit_id=None,
                      note="") -> dict | None:
    """The one human drill for an ambiguous write. Never a resend:
    there is deliberately no resolution that requeues the job, so a
    blind retry of a write that may have landed is not expressible."""
    validate_environment()
    if confirm is not True:
        raise MercuryConfigError("Explicit confirm=true is required.")
    if transfers_enabled():
        raise MercuryConfigError(
            f"Disable transfers before resolving {from_status}.")
    job = get_job(key)
    if job is None:
        return None
    if job["status"] != from_status:
        raise MercuryConfigError(
            f"Only {from_status} jobs can be manually resolved this way.")
    if resolution == "not_executed":
        target = FAILED
        out = transition(key, (from_status,), FAILED,
                         failure_reason="Manually verified not executed in Mercury.")
    elif (resolution == "executed"
          and isinstance(debit_id, str) and debit_id.strip()
          and isinstance(credit_id, str) and credit_id.strip()):
        target = SUBMITTED
        out = transition(key, (from_status,), SUBMITTED, debit_id=debit_id,
                         credit_id=credit_id)
    else:
        raise MercuryConfigError(
            "Use not_executed, or executed with both transaction IDs.")
    if out is None or out["status"] != target:
        # The job moved under us; the human's evidence was about a
        # state that no longer exists, so record nothing as resolved.
        raise MercuryConfigError(
            f"Job is no longer {from_status}; nothing was resolved.")
    audit(event, {"idempotency_key": key, "from_status": from_status,
                  "resolution": resolution, "note": (note or "")[:200]})
    return out


def resolve_unknown(key, resolution, *, confirm=False, debit_id=None,
                    credit_id=None, note="") -> dict | None:
    """Human drill only: dashboard checked first, transfers off.

    not_executed -> FAILED; executed requires both Mercury transaction
    IDs and returns to SUBMITTED so sync, not a human guess, settles it.
    """
    return _resolve_manually(key, resolution, UNKNOWN,
                             "unknown_manually_resolved", confirm=confirm,
                             debit_id=debit_id, credit_id=credit_id,
                             note=note)


def resolve_submitting(key, resolution, *, confirm=False, debit_id=None,
                       credit_id=None, note="") -> dict | None:
    """Human drill for a stuck SUBMITTING job, transfers off.

    SUBMITTING blocks every other claim (claim_next_queued) because
    the write may be in flight, or may have landed just before a
    crash -- so the only way out is a human checking Mercury first,
    exactly as for UNKNOWN: not_executed -> FAILED (hold released),
    executed with BOTH leg IDs -> SUBMITTED (sync settles it on
    provider evidence). Never resent, never requeued blindly; a
    genuinely unexecuted transfer is a new job under a new key, made
    deliberately. Audited as submitting_manually_resolved.
    """
    return _resolve_manually(key, resolution, SUBMITTING,
                             "submitting_manually_resolved", confirm=confirm,
                             debit_id=debit_id, credit_id=credit_id,
                             note=note)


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
            "needs_attention": list_jobs((UNKNOWN, FAILED, SUBMITTING), 50)}
