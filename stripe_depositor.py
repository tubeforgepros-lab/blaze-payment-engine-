"""Stripe depositor: collect real revenue, land it in Mercury.

The rail, honestly: Stripe Checkout (hosted, card + US ACH Direct
Debit ``us_bank_account``) collects a payment -> Stripe balance ->
Stripe payout to the bank account the OWNER set in the Stripe
Dashboard (never in code, never sent by Blaze) -> the Mercury
Injector sees the settled deposit and credits the Blaze ledger.

Credit authority does not move. Nothing in this module writes a
ledger entry: not Checkout creation, not a succeeded PaymentIntent,
not a signed webhook, not a paid payout. The Injector seeing real
settled money in the confirmed Mercury source account is still the
SOLE production credit (db.insert_ledger_entry enforces it). Stripe
records here are collection/payout tracking only, so a Stripe outage,
a forged webhook or a payout to the wrong bank can never invent a
spendable dollar -- at worst the money is visibly missing.

Why Checkout and not raw PaymentIntents: Blaze has no payer-facing
frontend, and ACH Direct Debit needs bank collection, verification
(Financial Connections or microdeposits) and mandate acceptance.
Stripe's hosted Checkout does all of that and creates the
PaymentIntent underneath; card numbers and bank numbers never touch
Blaze. No Stripe SDK dependency either: the documented REST API is
form-encoded, so stdlib urllib keeps requirements.lock untouched.

Fees and matching, without pretending: the deposit intent is the
GROSS amount charged. Stripe deducts fees, may batch several
payments (minus refunds/disputes/fees) into ONE payout, and Mercury
receives that payout NET. So the Mercury deposit usually does NOT
equal any gross intent, and the Injector's exact-amount intent
matching deliberately skips ``provider='stripe'`` intents. Instead
reconcile() matches at the level that is actually true -- payout net
== Mercury credited deposit, inside a time window, unique on both
sides -- and attributes a single deposit/intent only when exactly
one succeeded deposit's known net equals the whole payout. Batched
or ambiguous money is still credited and spendable (the Injector
credited it); only the per-intent label stays honestly unmatched
for a human. Nothing is force-matched, and test-mode records never
match real Mercury deposits.

Gates, all off by default: STRIPE_DEPOSITOR_ENABLED (off = zero
Stripe calls and the webhook 404s, tested), plus a separate
STRIPE_MANUAL_PAYOUTS_ENABLED for the manual payout endpoint
(automatic payouts in the Dashboard are the recommended path and
need no Blaze code at all). STRIPE_ENV=test|live must match the key
type (sk_/rk_test_ vs sk_/rk_live_); live also requires Mercury
production. Transfers/payouts at Mercury stay untouched and off.

Compliance boundary (README has the long version): this is for the
owner's OWN business revenue paid into the owner's OWN Mercury
account. It is not a way to pool, hold or transmit other people's
money, run personal/peer-to-peer transfers, or cash-advance your own
card; Stripe's restricted-business and services terms govern, and
the business model must be described to Stripe truthfully.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

import db
import deposit_intents
import mercury

API_BASE = "https://api.stripe.com"
METHODS = ("card", "us_bank_account")
DEFAULT_MAX_DEPOSIT_CENTS = 10_000    # $100 per Checkout session
DEFAULT_DAILY_DEPOSIT_CENTS = 50_000  # $500 of sessions per UTC day
DEFAULT_MAX_PAYOUT_CENTS = 10_000     # $100 per MANUAL payout
WEBHOOK_TOLERANCE_SECONDS = 300       # Stripe libraries' 5 minutes


class StripeError(Exception):
    pass


class StripeDisabled(StripeError):
    pass


class StripeCapExceeded(StripeError):
    pass


class StripeRejected(StripeError):
    """Definite Stripe 4xx (not 429): nothing was created."""


class StripeUnknown(StripeError):
    """Network/429/5xx: retry ONLY with the same idempotency key."""


def _true(name: str) -> bool:
    return (os.getenv(name) or "").strip().lower() == "true"


def enabled() -> bool:
    return _true("STRIPE_DEPOSITOR_ENABLED")


def manual_payouts_enabled() -> bool:
    return _true("STRIPE_MANUAL_PAYOUTS_ENABLED")


def stripe_env() -> str:
    env = (os.getenv("STRIPE_ENV") or "test").strip().lower()
    if env not in ("test", "live"):
        raise StripeDisabled("STRIPE_ENV must be test or live.")
    return env


def _key_type(value: str) -> str | None:
    for kind in ("test", "live"):
        if value.startswith((f"sk_{kind}_", f"rk_{kind}_")):
            return kind
    return None


def _api_key() -> str:
    key = os.getenv("STRIPE_SECRET_KEY") or ""
    if not key:
        raise StripeDisabled("STRIPE_SECRET_KEY is not configured.")
    if _key_type(key) != stripe_env():
        raise StripeDisabled(
            f"Stripe key type does not match STRIPE_ENV={stripe_env()} "
            "(expected an sk_/rk_ key of that mode). Refused before "
            "any Stripe call.")
    return key


def _require_enabled() -> str:
    """Gate + mode + key checks. Every Stripe call goes through here,
    so disabled means zero network, not merely zero success."""
    if not enabled():
        raise StripeDisabled(
            "Stripe depositor is disabled (STRIPE_DEPOSITOR_ENABLED "
            "is not true). No Stripe call was made, nothing credited.")
    env = stripe_env()
    if env == "live" and mercury.validate_environment() != "production":
        raise StripeDisabled(
            "Live Stripe requires Mercury production: real collections "
            "must land where the Injector can see them.")
    _api_key()
    return env


def max_deposit_cents() -> int:
    return mercury._positive_env("STRIPE_MAX_DEPOSIT_CENTS",
                                 DEFAULT_MAX_DEPOSIT_CENTS)


def daily_deposit_cents() -> int:
    return mercury._positive_env("STRIPE_DAILY_DEPOSIT_MAX_CENTS",
                                 DEFAULT_DAILY_DEPOSIT_CENTS)


def max_manual_payout_cents() -> int:
    return mercury._positive_env("STRIPE_MAX_MANUAL_PAYOUT_CENTS",
                                 DEFAULT_MAX_PAYOUT_CENTS)


def status() -> dict:
    """Operator status. No Stripe call, no secret values."""
    key = os.getenv("STRIPE_SECRET_KEY") or ""
    return {
        "stripe_depositor_enabled": enabled(),
        "stripe_manual_payouts_enabled": manual_payouts_enabled(),
        "stripe_env": (os.getenv("STRIPE_ENV") or "test").strip().lower(),
        "key_configured": bool(key), "key_type": _key_type(key),
        "webhook_secret_configured": bool(os.getenv("STRIPE_WEBHOOK_SECRET")),
        "checkout_urls_configured": bool(
            os.getenv("STRIPE_CHECKOUT_SUCCESS_URL")
            and os.getenv("STRIPE_CHECKOUT_CANCEL_URL")),
        "payment_methods": list(METHODS),
        "max_deposit_cents": max_deposit_cents(),
        "daily_deposit_max_cents": daily_deposit_cents(),
        "max_manual_payout_cents": max_manual_payout_cents(),
        "credits_ledger": False,
        "credit_authority": "Mercury Injector only, after the settled "
                            "payout deposit is seen in Mercury",
        "payout_bank": "set by the owner in the Stripe Dashboard; "
                       "Blaze never sends or stores bank details",
        "mercury_transfers_enabled": mercury.transfers_enabled(),
    }


# --- Stripe REST (form-encoded, documented API; mockable in tests) -------

def _flatten(value, prefix, out):
    if isinstance(value, dict):
        for k, v in value.items():
            _flatten(v, f"{prefix}[{k}]" if prefix else str(k), out)
    elif isinstance(value, (list, tuple)):
        for i, v in enumerate(value):
            _flatten(v, f"{prefix}[{i}]", out)
    elif value is not None:
        out.append((prefix, "true" if value is True else
                    "false" if value is False else str(value)))
    return out


def _request(method: str, path: str, body: dict | None = None,
             *, idempotency_key: str | None = None,
             params: dict | None = None) -> dict:
    _require_enabled()
    url = API_BASE + path
    if params:
        url += "?" + urllib.parse.urlencode(_flatten(params, "", []))
    data = (urllib.parse.urlencode(_flatten(body, "", [])).encode()
            if body is not None else None)
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("Authorization", f"Bearer {_api_key()}")
    if data is not None:
        req.add_header("Content-Type", "application/x-www-form-urlencoded")
    if idempotency_key:
        req.add_header("Idempotency-Key", idempotency_key[:255])
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            data = json.loads(resp.read().decode() or "{}")
        if not isinstance(data, dict):
            raise StripeUnknown("Stripe response is not a JSON object. "
                                "Outcome unknown; retry only with the "
                                "same idempotency key.")
        return data
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode(errors="replace")[:500]
        key = os.getenv("STRIPE_SECRET_KEY") or ""
        if key:
            raw = raw.replace(key, "[redacted]")
        try:
            parsed = json.loads(raw)
            error = parsed.get("error") if isinstance(parsed, dict) else None
            detail = (error.get("message") if isinstance(error, dict)
                      else None) or raw
        except ValueError:
            detail = raw
        if exc.code in (408, 409, 429) or exc.code >= 500:
            raise StripeUnknown(
                f"Stripe {exc.code}: {detail}. Outcome unknown; retry "
                "only with the same idempotency key.") from None
        raise StripeRejected(f"Stripe {exc.code}: {detail}") from None
    except StripeUnknown:
        raise
    except (urllib.error.URLError, TimeoutError, OSError, ValueError) as exc:
        raise StripeUnknown(
            f"Stripe network error ({type(exc).__name__}). Outcome "
            "unknown; retry only with the same idempotency key.") from None


# --- deposits (Checkout sessions) -----------------------------------------

_DCOLS = ("idempotency_key, request_hash, stripe_env, amount_cents, "
          "currency, payment_method_types, status, checkout_session_id, "
          "checkout_url, payment_intent_id, fee_cents, net_cents, "
          "failure_reason, created_at, updated_at")


def _public_deposit(row, *, with_url=False) -> dict:
    d = dict(zip([c.strip() for c in _DCOLS.split(",")], row))
    d.pop("request_hash", None)
    d["payment_method_types"] = json.loads(d["payment_method_types"])
    d["checkout_session"] = mercury.mask(d.pop("checkout_session_id"))
    d["payment_intent"] = mercury.mask(d.pop("payment_intent_id"))
    if not with_url:
        d.pop("checkout_url", None)  # a live pay link: single-record only
    d["gross_cents"] = d["amount_cents"]
    d["credits_ledger"] = False
    return d


def _fetch_deposit(cur, key):
    cur.execute(db.q(f"SELECT {_DCOLS} FROM stripe_deposits "
                     "WHERE idempotency_key = ?"), (key,))
    return cur.fetchone()


def _checkout_url_env(name: str) -> str:
    url = (os.getenv(name) or "").strip()
    if not url.startswith("https://"):
        raise StripeDisabled(f"{name} must be configured as an https URL.")
    return url


def create_deposit(key: str, amount_cents: int,
                   payment_method_types=None) -> tuple[dict, bool]:
    """One hosted Checkout session linked to one deposit intent.

    Creates the (non-money) intent first, then the Stripe session
    with a Stripe Idempotency-Key derived from the Blaze key, so a
    retry after an ambiguous failure returns the same session rather
    than charging anyone twice. Credits nothing.
    """
    env = _require_enabled()
    amount_cents = int(amount_cents)
    methods = list(payment_method_types or METHODS)
    if (not methods or len(set(methods)) != len(methods)
            or any(m not in METHODS for m in methods)):
        raise StripeCapExceeded(
            f"payment_method_types must be a non-empty subset of {METHODS}.")
    if amount_cents < 50:
        raise StripeCapExceeded("amount_cents must be at least 50 ($0.50).")
    request_hash = hashlib.sha256(json.dumps(
        {"amount_cents": amount_cents, "methods": methods, "env": env},
        sort_keys=True).encode()).hexdigest()
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        row = _fetch_deposit(conn.cursor(), key)
        if row is not None:  # replay: no Stripe call, caps never reject it
            if row[1] != request_hash:
                raise db.IdempotencyConflict(key)
            return _public_deposit(row, with_url=True), False
        cur = conn.cursor()
        today = datetime.now(timezone.utc).date().isoformat()
        cur.execute(db.q(
            "SELECT COALESCE(SUM(amount_cents),0) FROM stripe_deposits "
            "WHERE stripe_env = ? AND substr(created_at,1,10) = ?"),
            (env, today))
        used = int(cur.fetchone()[0])
    finally:
        conn.close()
    if amount_cents > max_deposit_cents():
        raise StripeCapExceeded(
            "Amount exceeds STRIPE_MAX_DEPOSIT_CENTS (a collection cap, "
            "not a holding limit).")
    if used + amount_cents > daily_deposit_cents():
        raise StripeCapExceeded(
            "Amount exceeds STRIPE_DAILY_DEPOSIT_MAX_CENTS for today (UTC).")
    success = _checkout_url_env("STRIPE_CHECKOUT_SUCCESS_URL")
    cancel = _checkout_url_env("STRIPE_CHECKOUT_CANCEL_URL")
    # Gross intent, longer TTL than a Mercury push: ACH can take ~4
    # business days and a first payout 7-14 days (README citations).
    deposit_intents.create_intent(
        key, amount_cents, "stripe",
        ttl_days_override=mercury._positive_env("STRIPE_INTENT_TTL_DAYS", 30))
    metadata = {"blaze_deposit_intent": key, "blaze_stripe_env": env}
    body = {
        "mode": "payment", "client_reference_id": key,
        "payment_method_types": methods,
        "success_url": success, "cancel_url": cancel,
        "metadata": metadata,
        "payment_intent_data": {"metadata": metadata},
        "line_items": [{"quantity": 1, "price_data": {
            "currency": "usd", "unit_amount": amount_cents,
            "product_data": {"name": (os.getenv("STRIPE_PRODUCT_NAME")
                                      or "Blaze payment")[:250]}}}],
    }
    if "us_bank_account" in methods:
        body["payment_method_options"] = {"us_bank_account": {
            "financial_connections": {"permissions": ["payment_method"]},
            "verification_method": "automatic"}}
    session = _request("POST", "/v1/checkout/sessions", body,
                       idempotency_key=f"blaze-checkout-{key}")
    if (not isinstance(session, dict)
            or not isinstance(session.get("id"), str) or not session["id"]
            or not isinstance(session.get("url"), str) or not session["url"]):
        raise StripeUnknown("Stripe Checkout response not recognised; "
                            "no deposit row recorded. Retry only with "
                            "the same idempotency key.")
    now = db._now()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q(
            f"INSERT INTO stripe_deposits ({_DCOLS}) VALUES "
            "(?, ?, ?, ?, 'USD', ?, 'CHECKOUT_CREATED', ?, ?, ?, NULL, "
            "NULL, NULL, ?, ?) ON CONFLICT (idempotency_key) DO NOTHING"),
            (key, request_hash, env, amount_cents, json.dumps(methods),
             session.get("id"), session.get("url"),
             session.get("payment_intent") if isinstance(
                 session.get("payment_intent"), str) else None,
             now, now))
        conn.commit()
        row = _fetch_deposit(cur, key)
        if row[1] != request_hash:
            raise db.IdempotencyConflict(key)
        return _public_deposit(row, with_url=True), True
    finally:
        conn.close()


def get_deposit(key: str) -> dict | None:
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        row = _fetch_deposit(conn.cursor(), key)
        return _public_deposit(row, with_url=True) if row else None
    finally:
        conn.close()


def list_deposits(limit=100) -> list[dict]:
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q(f"SELECT {_DCOLS} FROM stripe_deposits "
                         "ORDER BY created_at DESC LIMIT ?"),
                    (min(int(limit), 500),))
        return [_public_deposit(r) for r in cur.fetchall()]
    finally:
        conn.close()


def _set_deposit(cur, key, status_, *, payment_intent=None, fee=None,
                 net=None, failure=None) -> None:
    # MERCURY_CREDITED is a fact about the bank; a late Stripe event
    # never rewrites it (a real reversal shows up at Mercury instead).
    cur.execute(db.q(
        "UPDATE stripe_deposits SET status = ?, "
        "payment_intent_id = COALESCE(?, payment_intent_id), "
        "fee_cents = COALESCE(?, fee_cents), "
        "net_cents = COALESCE(?, net_cents), "
        "failure_reason = COALESCE(?, failure_reason), updated_at = ? "
        "WHERE idempotency_key = ? AND status != 'MERCURY_CREDITED' "
        "AND NOT (status = 'SUCCEEDED' AND ? IN "
        "('PROCESSING','FAILED','AWAITING_PAYMENT','EXPIRED','CANCELLED'))"),
        (status_, payment_intent, fee, net,
         failure[:300] if failure else None, db._now(), key, status_))


def sync_deposit(key: str) -> dict | None:
    """Read-only Stripe sync: status plus balance-transaction fee/net.

    Fee/net come from Stripe's balance transaction (net = amount -
    fee), never from Blaze arithmetic on published rates -- rates,
    verification fees and standalone-fee timing vary. Credits nothing.
    """
    _require_enabled()
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        row = _fetch_deposit(conn.cursor(), key)
    finally:
        conn.close()
    if row is None:
        return None
    d = dict(zip([c.strip() for c in _DCOLS.split(",")], row))
    if d["stripe_env"] != stripe_env():
        raise StripeDisabled(
            "Deposit was created in the other Stripe mode; refusing to "
            "sync it with this mode's key.")
    pi_id = d["payment_intent_id"]
    if not pi_id and d["checkout_session_id"]:
        session = _request("GET",
                           f"/v1/checkout/sessions/{d['checkout_session_id']}")
        pi_id = session.get("payment_intent")
        pi_id = pi_id if isinstance(pi_id, str) else None
        if not pi_id:
            return get_deposit(key)
    pi = _request("GET", f"/v1/payment_intents/{pi_id}",
                  params={"expand": ["latest_charge.balance_transaction"]})
    status_ = {"succeeded": "SUCCEEDED", "processing": "PROCESSING",
               "requires_payment_method": "AWAITING_PAYMENT",
               "requires_action": "AWAITING_PAYMENT",
               "requires_confirmation": "AWAITING_PAYMENT",
               "canceled": "CANCELLED"}.get(
                   pi.get("status") if isinstance(pi, dict) else None)
    if status_ is None:
        return get_deposit(key)  # unrecognised: never guess PROCESSING
    charge = pi.get("latest_charge")
    bt = charge.get("balance_transaction") if isinstance(charge, dict) else None
    fee = bt.get("fee") if isinstance(bt, dict) else None
    net = bt.get("net") if isinstance(bt, dict) else None
    fee = fee if isinstance(fee, int) and not isinstance(fee, bool) else None
    net = net if isinstance(net, int) and not isinstance(net, bool) else None
    last_error = pi.get("last_payment_error")
    err = last_error.get("message") if isinstance(last_error, dict) else None
    err = err if isinstance(err, str) else None
    if err and status_ == "AWAITING_PAYMENT":
        status_ = "FAILED"
    conn = db.get_conn()
    try:
        _set_deposit(conn.cursor(), key, status_, payment_intent=pi_id,
                     fee=fee, net=net, failure=err)
        conn.commit()
    finally:
        conn.close()
    return get_deposit(key)


# --- payouts ---------------------------------------------------------------

_PCOLS = ("payout_id, idempotency_key, stripe_env, amount_cents, currency, "
          "status, automatic, provider_created_at, arrival_date, "
          "mercury_transaction_id, matched_at, created_at, updated_at")


def _public_payout(row) -> dict:
    d = dict(zip([c.strip() for c in _PCOLS.split(",")], row))
    d["payout"] = mercury.mask(d.pop("payout_id"))
    d["mercury_transaction"] = mercury.mask(d.pop("mercury_transaction_id"))
    d["automatic"] = bool(d["automatic"]) if d["automatic"] is not None else None
    d["net_cents"] = d["amount_cents"]  # a payout IS net of Stripe fees
    d["credits_ledger"] = False
    return d


def _iso(epoch) -> str | None:
    return (datetime.fromtimestamp(int(epoch), timezone.utc).isoformat()
            if isinstance(epoch, (int, float)) else None)


def _upsert_payout(cur, payout: dict, env: str, key=None) -> None:
    if (not isinstance(payout, dict)
            or not isinstance(payout.get("id"), str) or not payout["id"]
            or not isinstance(payout.get("amount"), int)
            or isinstance(payout["amount"], bool)
            or not 0 < payout["amount"] <= 2**63 - 1):
        return
    now = db._now()
    cur.execute(db.q(
        f"INSERT INTO stripe_payouts ({_PCOLS}) VALUES "
        "(?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, ?, ?) "
        "ON CONFLICT (payout_id) DO UPDATE SET status = excluded.status, "
        "amount_cents = excluded.amount_cents, "
        "arrival_date = COALESCE(excluded.arrival_date, "
        "stripe_payouts.arrival_date), "
        "idempotency_key = COALESCE(stripe_payouts.idempotency_key, "
        "excluded.idempotency_key), updated_at = excluded.updated_at"),
        (payout["id"], key, env, payout["amount"],
         str(payout.get("currency") or "usd").upper(),
         str(payout.get("status") or "pending"),
         1 if payout.get("automatic") else 0
         if payout.get("automatic") is not None else None,
         _iso(payout.get("created")), _iso(payout.get("arrival_date")),
         now, now))


def list_payouts(limit=100) -> list[dict]:
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q(f"SELECT {_PCOLS} FROM stripe_payouts "
                         "ORDER BY created_at DESC LIMIT ?"),
                    (min(int(limit), 500),))
        return [_public_payout(r) for r in cur.fetchall()]
    finally:
        conn.close()


def create_manual_payout(key: str, amount_cents: int,
                         confirm: bool = False) -> tuple[dict, bool]:
    """Optional manual payout of the AVAILABLE Stripe balance to the
    Dashboard-configured bank. Separate gate, confirm, small cap,
    Stripe idempotency key. Automatic payouts need none of this.
    A created/paid payout still credits NOTHING here."""
    env = _require_enabled()
    if not manual_payouts_enabled():
        raise StripeDisabled(
            "Manual Stripe payouts are disabled "
            "(STRIPE_MANUAL_PAYOUTS_ENABLED is not true). No Stripe "
            "call was made. Automatic Dashboard payouts are unaffected.")
    if not confirm:
        raise StripeError("Manual payout requires confirm=true.")
    amount_cents = int(amount_cents)
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q(f"SELECT {_PCOLS} FROM stripe_payouts "
                         "WHERE idempotency_key = ?"), (key,))
        row = cur.fetchone()
    finally:
        conn.close()
    if row is not None:
        if row[3] != amount_cents or row[2] != env:
            raise db.IdempotencyConflict(key)
        return _public_payout(row), False
    if amount_cents <= 0 or amount_cents > max_manual_payout_cents():
        raise StripeCapExceeded(
            "Amount exceeds STRIPE_MAX_MANUAL_PAYOUT_CENTS.")
    payout = _request("POST", "/v1/payouts",
                      {"amount": amount_cents, "currency": "usd",
                       "metadata": {"blaze_manual_payout": key}},
                      idempotency_key=f"blaze-payout-{key}")
    if (not isinstance(payout, dict)
            or not isinstance(payout.get("id"), str) or not payout["id"]
            or payout.get("amount") != amount_cents):
        raise StripeUnknown("Stripe payout response not recognised; "
                            "no payout row recorded. Retry only with "
                            "the same idempotency key.")
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        _upsert_payout(cur, payout, env, key=key)
        conn.commit()
        cur.execute(db.q(f"SELECT {_PCOLS} FROM stripe_payouts "
                         "WHERE payout_id = ?"), (payout.get("id"),))
        return _public_payout(cur.fetchone()), True
    finally:
        conn.close()


# --- signed webhooks (record only, never credit) ---------------------------

def webhooks_configured() -> bool:
    return enabled() and bool(os.getenv("STRIPE_WEBHOOK_SECRET"))


def verify_signature(raw: bytes, header: str | None, *,
                     now: int | None = None) -> None:
    """Stripe-Signature: t=<epoch>,v1=<HMAC-SHA256 of '<t>.<raw>'>.

    Raw body, constant-time compare, 5-minute tolerance, unknown
    header entries ignored; only v1 authenticates (official docs).
    """
    secret = os.getenv("STRIPE_WEBHOOK_SECRET") or ""
    if not secret.startswith("whsec_"):
        raise StripeError("Webhook secret is not a whsec_ secret.")
    parts = {}
    for item in (header or "").split(","):
        if "=" in item:
            k, v = item.split("=", 1)
            parts.setdefault(k.strip(), []).append(v.strip())
    if "t" not in parts or "v1" not in parts:
        raise StripeError("Missing Stripe-Signature timestamp or v1.")
    try:
        ts = int(parts["t"][0])
    except ValueError:
        raise StripeError("Bad Stripe-Signature timestamp.") from None
    if abs((now or int(time.time())) - ts) > WEBHOOK_TOLERANCE_SECONDS:
        raise StripeError("Stripe webhook timestamp outside tolerance.")
    expected = hmac.new(secret.encode(), f"{ts}.".encode() + raw,
                        hashlib.sha256).hexdigest()
    if not any(hmac.compare_digest(expected.encode(), v.encode()) for v in parts["v1"]):
        raise StripeError("Stripe webhook signature mismatch.")


_EVENT_STATUS = {
    "checkout.session.async_payment_succeeded": "SUCCEEDED",
    "checkout.session.async_payment_failed": "FAILED",
    "checkout.session.expired": "EXPIRED",
    "payment_intent.processing": "PROCESSING",
    "payment_intent.succeeded": "SUCCEEDED",
    "payment_intent.payment_failed": "FAILED",
    "payment_intent.canceled": "CANCELLED",
    "charge.dispute.created": "DISPUTED",
}


def receive_webhook(raw: bytes, header: str | None) -> dict:
    """Verify, dedupe by event ID, update tracking. NEVER credits,
    never calls Stripe or Mercury; the Injector does the crediting."""
    verify_signature(raw, header)
    try:
        event = json.loads(raw.decode())
    except (ValueError, UnicodeDecodeError):
        raise StripeError("Webhook body is not JSON.") from None
    if not isinstance(event, dict):
        raise StripeError("Webhook body is not an object.")
    event_id = event.get("id")
    event_type = event.get("type") if isinstance(event.get("type"), str) else ""
    if not isinstance(event_id, str) or not event_id:
        raise StripeError("Webhook event has no id.")
    if not isinstance(event.get("livemode"), bool) \
            or event["livemode"] != (stripe_env() == "live"):
        raise StripeError("Webhook livemode does not match STRIPE_ENV.")
    data = event.get("data")
    obj = data.get("object") if isinstance(data, dict) else None
    obj = obj if isinstance(obj, dict) else {}
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        db._begin(conn)
        cur.execute(db.q(
            "INSERT INTO stripe_webhook_events (event_id, event_type, "
            "resource_id_masked, received_at) VALUES (?, ?, ?, ?) "
            "ON CONFLICT (event_id) DO NOTHING"),
            (event_id, event_type[:120], mercury.mask(obj.get("id")),
             db._now()))
        if cur.rowcount == 0:
            conn.commit()
            return {"received": True, "duplicate": True,
                    "credits_ledger": False}
        if event_type.startswith("payout."):
            _upsert_payout(cur, obj, stripe_env())
        else:
            metadata = obj.get("metadata")
            key = ((metadata.get("blaze_deposit_intent")
                    if isinstance(metadata, dict) else None)
                   or obj.get("client_reference_id"))
            key = key if isinstance(key, str) else None
            if not key:  # fall back to IDs Blaze already recorded
                cur.execute(db.q(
                    "SELECT idempotency_key FROM stripe_deposits WHERE "
                    "checkout_session_id = ? OR payment_intent_id = ?"),
                    (obj.get("id"), obj.get("payment_intent") or obj.get("id")))
                found = cur.fetchone()
                key = found[0] if found else None
            status_ = _EVENT_STATUS.get(event_type)
            if event_type == "checkout.session.completed":
                # ACH completes Checkout BEFORE the debit settles:
                # payment_status unpaid here is processing, not money.
                status_ = ("SUCCEEDED" if obj.get("payment_status") == "paid"
                           else "PROCESSING")
            if key and status_ and _fetch_deposit(cur, key):
                pi = obj.get("payment_intent")
                _set_deposit(
                    cur, key, status_,
                    payment_intent=pi if isinstance(pi, str) else
                    obj.get("id") if event_type.startswith("payment_intent.")
                    else None,
                    failure=(obj["last_payment_error"].get("message")
                             if isinstance(obj.get("last_payment_error"), dict)
                             and isinstance(obj["last_payment_error"].get("message"), str)
                             else None))
        conn.commit()
        return {"received": True, "duplicate": False, "type": event_type,
                "credits_ledger": False}
    finally:
        conn.close()


# --- payout-net reconciliation against Injector credits --------------------

def reconcile() -> dict:
    """Local DB only, zero provider calls, zero ledger writes.

    Matches a live payout to a CREDITED Mercury injection only when
    net amounts are equal, the credit landed -2..+21 days around the
    payout's Stripe creation, and the pairing is unique on BOTH
    sides. Attributes one deposit + its intent only when exactly one
    succeeded deposit's known net equals the whole payout; batches
    stay labelled unmatched (money already credited regardless).
    """
    mercury.init_mercury_db()
    enrolled = [r["account_id"] for r in mercury.enrolled_accounts()]
    conn = db.get_conn()
    matched, ambiguous, attributed = 0, 0, 0
    try:
        cur = conn.cursor()
        db._begin(conn)
        cur.execute(db.q(
            "SELECT payout_id, amount_cents, provider_created_at FROM "
            "stripe_payouts WHERE stripe_env = 'live' AND "
            "mercury_transaction_id IS NULL AND status IN "
            "('pending','in_transit','paid') AND "
            "provider_created_at IS NOT NULL"))
        payouts = cur.fetchall()
        # Enrolled accounts only, and never a manual internal leg: a
        # Stripe payout is new money into an enrolled account (which
        # one is the Stripe Dashboard's bank, so any enrolled account
        # may match), credited by the Injector before this ever runs.
        ph = ",".join("?" for _ in enrolled) or "''"
        cur.execute(db.q(
            "SELECT transaction_id, amount_cents, credited_at FROM "
            "mercury_injections WHERE status = 'CREDITED' AND "
            f"source_account_id IN ({ph}) AND "
            "COALESCE(kind, '') != 'internalTransfer' AND "
            "transaction_id NOT IN (SELECT mercury_transaction_id FROM "
            "stripe_payouts WHERE mercury_transaction_id IS NOT NULL)"),
            tuple(enrolled))
        injections = cur.fetchall()

        def fits(p, i):
            if p[1] != i[1] or not i[2]:
                return False
            created = datetime.fromisoformat(p[2])
            credited = datetime.fromisoformat(i[2])
            return created - timedelta(days=2) <= credited <= \
                created + timedelta(days=21)

        for payout in payouts:
            cands = [i for i in injections if fits(payout, i)]
            rivals = [p for p in payouts
                      if any(fits(p, i) for i in cands)] if cands else []
            if len(cands) != 1 or len(rivals) != 1:
                ambiguous += bool(cands)
                continue
            txn, now = cands[0][0], db._now()
            cur.execute(db.q(
                "UPDATE stripe_payouts SET mercury_transaction_id = ?, "
                "matched_at = ?, updated_at = ? WHERE payout_id = ? AND "
                "mercury_transaction_id IS NULL"),
                (txn, now, now, payout[0]))
            if cur.rowcount != 1:
                continue
            matched += 1
            injections.remove(cands[0])
            cur.execute(db.q(
                "SELECT idempotency_key FROM stripe_deposits WHERE "
                "stripe_env = 'live' AND status = 'SUCCEEDED' AND "
                "net_cents = ?"), (payout[1],))
            deposits = cur.fetchall()
            if len(deposits) == 1 and deposit_intents.settle_stripe_intent(
                    cur, deposits[0][0], txn, now):
                cur.execute(db.q(
                    "UPDATE stripe_deposits SET status = 'MERCURY_CREDITED', "
                    "updated_at = ? WHERE idempotency_key = ?"),
                    (now, deposits[0][0]))
                attributed += 1
        conn.commit()
    finally:
        conn.close()
    deposits = list_deposits(500)
    payouts = list_payouts(500)
    return {
        "matched_now": matched, "ambiguous_or_batched": ambiguous,
        "intents_attributed_now": attributed, "credits_ledger": False,
        "note": "Payout net (after Stripe fees, possibly batched) is "
                "matched to Injector credits; gross intents are never "
                "force-matched. Unmatched labels never un-credit money.",
        "deposits": deposits, "payouts": payouts,
        "gross_succeeded_cents": sum(
            d["amount_cents"] for d in deposits
            if d["status"] in ("SUCCEEDED", "MERCURY_CREDITED")),
        "fee_known_cents": sum(d["fee_cents"] or 0 for d in deposits),
        "payouts_matched_cents": sum(p["amount_cents"] for p in payouts
                                     if p["mercury_transaction"]),
        "payouts_unmatched_cents": sum(p["amount_cents"] for p in payouts
                                       if not p["mercury_transaction"]),
    }
