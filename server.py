"""Blaze payment engine API — sandbox tranche.

Plaid only, single configured destination account. Payouts are disabled
unless ``PAYOUTS_ENABLED=true``; Plaid defaults to sandbox and production
is refused in tasks.py. Every route except /health requires the operator
API key (``X-API-Key``), and auth fails closed when no key is configured.

Removed in this tranche: duplicate handlers, all Stripe routes, the
fabricated sandbox-token payout shortcut, and the Plaid Link/exchange/UI
routes that returned access tokens to callers. A real, encrypted-token
onboarding flow is a later tranche; the sandbox destination is configured
by the operator through environment variables.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import logging
import os
import re
import time
from collections import defaultdict, deque

from fastapi import Depends, FastAPI, Header, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, PlainTextResponse
from pydantic import BaseModel, Field

import db
import deposit_intents
import deposit_providers
import dual_ledger
import fiat_proof
import injector
import injector_automation
import pool_reconciliation
import integration_loop
import mercury
import mercury_services
import mercury_worker
import money_sources
import movements
import plaid_readonly
import reconciliation
import ryan_structure
import stripe_depositor
import tasks

logger = logging.getLogger("blaze")
app = FastAPI(title="Blaze Payment Engine")


@app.exception_handler(RequestValidationError)
async def _validation_error(request: Request, exc: RequestValidationError):
    # FastAPI echoes the offending input; NaN/Infinity are not JSON
    # compliant and would turn a clean 422 into a 500. Report the
    # location and message only, never the raw value.
    return JSONResponse(status_code=422, content={"detail": [
        {"type": e.get("type"), "loc": list(e.get("loc") or ()),
         "msg": e.get("msg")} for e in exc.errors()]})


@app.exception_handler(mercury.MercuryConfigError)
async def _mercury_config_error(request: Request, exc):
    # Bad operator configuration (e.g. a non-integer cap) is a clean
    # 503 wherever a route did not already map it itself.
    return JSONResponse(status_code=503, content={"detail": str(exc)})
_rate_hits = defaultdict(deque)

def reset_rate_limits():
    _rate_hits.clear()

@app.middleware("http")
async def safety_middleware(request: Request, call_next):
    # Docs advertise the surface: off in production unless explicitly on
    # for a short operator window. Endpoints still require the API key.
    if (mercury.is_production() and request.url.path in ("/docs", "/redoc", "/openapi.json")
            and (os.getenv("DOCS_ENABLED") or "").lower() != "true"):
        return JSONResponse({"detail": "Not found."}, status_code=404)
    if request.url.path != "/health":
        try: limit = int(os.getenv("BLAZE_RATE_LIMIT_PER_MINUTE", "60"))
        except ValueError: limit = 60
        now = time.monotonic(); key = (request.client.host if request.client else "?", request.url.path)
        if len(_rate_hits) > 10000:  # bound memory; drop expired keys
            for k in [k for k, v in _rate_hits.items() if not v or v[-1] <= now - 60]:
                del _rate_hits[k]
        hits = _rate_hits[key]
        while hits and hits[0] <= now - 60: hits.popleft()
        if len(hits) >= max(limit, 1):
            return JSONResponse({"detail": "Rate limit exceeded."}, status_code=429)
        hits.append(now)
    return await call_next(request)

def _refuse_production():
    if mercury.is_production():
        raise HTTPException(status_code=403, detail="Plaid/sandbox routes are disabled in Mercury production.")


# Indirection so tests can substitute a mock; never a live provider.
payout_executor = tasks.execute_plaid_payout
payout_config_check = tasks.ensure_payout_config
sandbox_setup_executor = tasks.create_sandbox_destination
sandbox_simulate_executor = tasks.simulate_sandbox_settled

_KEY_RE = re.compile(r"^[A-Za-z0-9._-]{8,128}\Z")
DEFAULT_MAX_PAYOUT_CENTS = 10_000  # $100 sandbox cap unless configured
MAX_SANDBOX_FUNDING_CENTS = 10_000  # $100 fake money per call, hard cap


def require_operator(x_api_key: str | None = Header(default=None)) -> None:
    configured = os.getenv("BLAZE_API_KEY")
    if not configured:
        raise HTTPException(status_code=503, detail="Operator auth is not configured.")
    if not x_api_key or not hmac.compare_digest(x_api_key.encode(), configured.encode()):
        raise HTTPException(status_code=401, detail="Invalid or missing API key.")


def payouts_enabled() -> bool:
    return (os.getenv("PAYOUTS_ENABLED") or "").strip().lower() == "true"


def max_payout_cents() -> int:
    raw = os.getenv("MAX_PAYOUT_CENTS")
    if raw is None:
        return DEFAULT_MAX_PAYOUT_CENTS
    try:
        value = int(raw)
    except ValueError:
        raise HTTPException(status_code=503, detail="MAX_PAYOUT_CENTS is not an integer.")
    if value <= 0 or value > 2**63 - 1:
        raise HTTPException(status_code=503, detail="MAX_PAYOUT_CENTS must be positive BIGINT.")
    return value


class PayoutRequest(BaseModel):
    idempotency_key: str = Field(min_length=8, max_length=128)
    # Integer cents only: floats and decimal strings are rejected by type.
    amount_cents: int = Field(gt=0, le=2**63 - 1, strict=True)


class SandboxFundRequest(BaseModel):
    reference: str = Field(min_length=8, max_length=128)
    amount_cents: int = Field(gt=0, le=MAX_SANDBOX_FUNDING_CENTS, strict=True)


@app.get("/health")
async def health():
    return {"status": "ok", "payouts_enabled": payouts_enabled(),
            "mercury_environment": mercury.mercury_env(),
            "mercury_transfers_enabled": mercury.transfers_enabled()}


@app.get("/ready", dependencies=[Depends(require_operator)])
async def ready():
    db.init_db()
    return {"status": "ready", "plaid_env": tasks.plaid_env()}


@app.get("/v1/ledger/balances", dependencies=[Depends(require_operator)])
async def get_ledger_balances():
    _refuse_production()
    return db.balances()


@app.get("/v1/payouts/{idempotency_key}", dependencies=[Depends(require_operator)])
async def get_payout(idempotency_key: str):
    _refuse_production()
    db.init_db()
    job = db.get_job(idempotency_key)
    if job is None:
        raise HTTPException(status_code=404, detail="Payout not found.")
    return job


@app.post("/v1/payouts", dependencies=[Depends(require_operator)])
async def create_payout(payload: PayoutRequest):
    _refuse_production()
    if not _KEY_RE.match(payload.idempotency_key):
        raise HTTPException(status_code=422, detail="Invalid idempotency_key.")
    if payload.amount_cents > max_payout_cents():
        raise HTTPException(status_code=422, detail="Amount exceeds MAX_PAYOUT_CENTS.")
    if not payouts_enabled():
        raise HTTPException(status_code=403, detail="Payouts are disabled.")
    try:
        payout_config_check()
    except tasks.PayoutConfigError as exc:
        raise HTTPException(status_code=503, detail=str(exc))

    request_hash = hashlib.sha256(
        json.dumps(
            {"amount_cents": payload.amount_cents, "currency": db.CURRENCY},
            sort_keys=True,
        ).encode()
    ).hexdigest()

    try:
        job, created = db.claim_payout(
            payload.idempotency_key, payload.amount_cents, request_hash
        )
    except db.IdempotencyConflict:
        raise HTTPException(
            status_code=409,
            detail="Idempotency key was already used with a different request.",
        )
    except db.InsufficientFunds:
        raise HTTPException(status_code=409, detail="Insufficient ledger balance.")

    if not created:
        # Original job, whatever state it is in. Never execute twice.
        return job

    job = db.transition_job(payload.idempotency_key, (db.RESERVED,), db.SUBMITTING)
    try:
        result = payout_executor(job)
    except tasks.PayoutRejected as exc:
        # Definite non-execution: release the reservation exactly once.
        return db.transition_job(
            payload.idempotency_key,
            (db.SUBMITTING,),
            db.FAILED,
            failure_reason=str(exc),
            release_reservation=True,
        )
    except Exception:
        # A transfer may exist even if the response was lost. Keep the
        # reservation and require reconciliation; do not retry or refund.
        logger.exception("Payout %s outcome unknown", payload.idempotency_key)
        return db.transition_job(
            payload.idempotency_key,
            (db.SUBMITTING,),
            db.UNKNOWN,
            failure_reason="Provider outcome unknown; reconciliation required.",
        )

    if (not isinstance(result, dict)
            or not isinstance(result.get("provider_transfer_id"), str)
            or not result["provider_transfer_id"]
            or result.get("provider_authorization_id") is not None
            and not isinstance(result["provider_authorization_id"], str)):
        # No usable transfer ID proves neither execution nor
        # non-execution: keep the reservation for reconciliation.
        return db.transition_job(
            payload.idempotency_key,
            (db.SUBMITTING,),
            db.UNKNOWN,
            failure_reason="Provider response not recognised; "
                           "reconciliation required.",
        )
    return db.transition_job(
        payload.idempotency_key,
        (db.SUBMITTING,),
        db.SUBMITTED,
        authorization_id=result.get("provider_authorization_id") or None,
        transfer_id=result.get("provider_transfer_id"),
    )


@app.post("/v1/payouts/{idempotency_key}/sync", dependencies=[Depends(require_operator)])
async def sync_payout(idempotency_key: str):
    _refuse_production()
    """Read provider status and reconcile one job. Never creates a transfer."""
    db.init_db()
    job = reconciliation.sync_job(idempotency_key)
    if job is None:
        raise HTTPException(status_code=404, detail="Payout not found.")
    return job


@app.post("/v1/reconciliation/sync", dependencies=[Depends(require_operator)])
async def sync_reconciliation():
    _refuse_production()
    return reconciliation.sync_open_jobs()


@app.get("/v1/reconciliation", dependencies=[Depends(require_operator)])
async def get_reconciliation():
    _refuse_production()
    return db.reconciliation_summary()


@app.post("/v1/sandbox/setup", dependencies=[Depends(require_operator)])
async def sandbox_setup():
    _refuse_production()
    """One-time sandbox test-item setup. Idempotent; never returns a token.

    Refused outside PLAID_ENV=sandbox. If a destination is already
    configured (environment or database), no provider call is made.
    Payouts stay governed by PAYOUTS_ENABLED; this creates no transfer.
    """
    if tasks.plaid_env() != "sandbox":
        raise HTTPException(status_code=403,
                            detail="Sandbox setup is refused outside PLAID_ENV=sandbox.")
    db.init_db()  # safe on an existing database: CREATE TABLE IF NOT EXISTS
    try:
        destination = tasks.configured_destination()
        if destination is None:
            destination = {**sandbox_setup_executor(), "source": "database"}
    except tasks.PayoutConfigError as exc:
        raise HTTPException(status_code=503, detail=str(exc))
    except tasks.SandboxSetupError as exc:
        raise HTTPException(status_code=502, detail=str(exc))
    return {
        "configured": True,
        "source": destination.get("source"),
        "institution_id": destination.get("institution_id"),
        "account_mask": destination.get("account_mask"),
        "account_type": destination.get("account_type"),
        "account_subtype": destination.get("account_subtype"),
        "payouts_enabled": payouts_enabled(),
    }


@app.post("/v1/sandbox/fund", dependencies=[Depends(require_operator)])
async def sandbox_fund(payload: SandboxFundRequest):
    _refuse_production()
    """Fund the pool with fake sandbox money. Never touches Plaid.

    Same audited, idempotent-by-reference ledger entry as
    fund_sandbox.py, exposed for operators without host shell access.
    Refused outside PLAID_ENV=sandbox; hard-capped per call; replaying
    the same reference and amount changes nothing, and the same
    reference with a different amount is a conflict. Payouts stay
    governed by PAYOUTS_ENABLED.
    """
    if tasks.plaid_env() != "sandbox":
        raise HTTPException(status_code=403,
                            detail="Sandbox funding is refused outside PLAID_ENV=sandbox.")
    if not _KEY_RE.match(payload.reference):
        raise HTTPException(status_code=422, detail="Invalid reference.")
    try:
        created = db.fund_pool(payload.amount_cents, payload.reference)
    except db.IdempotencyConflict:
        raise HTTPException(
            status_code=409,
            detail="Reference was already used with a different amount.",
        )
    pool = next(a for a in db.balances()["accounts"]
                if a["account_id"] == db.POOL_ACCOUNT_ID)
    return {
        "funded": created,
        "already_recorded": not created,
        "reference": payload.reference,
        "amount_cents": payload.amount_cents,
        "currency": db.CURRENCY,
        "pool_balance_cents": pool["balance_cents"],
        "payouts_enabled": payouts_enabled(),
    }


@app.post("/v1/sandbox/payouts/{idempotency_key}/simulate-settled",
          dependencies=[Depends(require_operator)])
async def sandbox_simulate_settled(idempotency_key: str):
    _refuse_production()
    """Simulate Plaid sandbox settlement for one existing payout.

    Operator only, refused outside PLAID_ENV=sandbox, and deliberately
    usable with payouts off: it creates no transfer and moves no money.
    Syncs first (so a transfer Plaid already advanced is not simulated
    backwards), calls Plaid's /sandbox/transfer/simulate for the events
    still needed (pending -> posted -> settled), then syncs again so the
    returned status is Plaid's actual status, reconciled. Repeating the
    call on a settled payout simulates nothing. No secrets are returned.
    """
    if tasks.plaid_env() != "sandbox":
        raise HTTPException(
            status_code=403,
            detail="Sandbox simulation is refused outside PLAID_ENV=sandbox.")
    db.init_db()
    if db.get_job(idempotency_key) is None:
        raise HTTPException(status_code=404, detail="Payout not found.")
    job = reconciliation.sync_job(idempotency_key)
    if not job.get("provider_transfer_id"):
        raise HTTPException(
            status_code=409,
            detail="Payout has no Plaid transfer ID to simulate; "
                   "sync or manual review first.")
    if job["status"] not in (db.SUBMITTED, db.POSTED, db.SETTLED):
        raise HTTPException(
            status_code=409,
            detail=f"A {job['status']} payout cannot be simulated "
                   "to settled.")
    try:
        simulated = sandbox_simulate_executor(job)
    except tasks.PayoutConfigError as exc:
        raise HTTPException(status_code=503, detail=str(exc))
    except tasks.SandboxSimulationError as exc:
        raise HTTPException(status_code=502, detail=str(exc))
    job = reconciliation.sync_job(idempotency_key)
    return {**job, "simulated_events": simulated,
            "payouts_enabled": payouts_enabled()}


# --- Mercury sandbox (own-money internal transfers) ----------------------
# Sandbox only, production refused in mercury.py; transfers off unless
# MERCURY_TRANSFERS_ENABLED=true. Creating a job moves nothing: the
# background worker (or run-once) checks the balance and transfers once.

def _mercury_guard():
    try:
        mercury.validate_environment()
    except mercury.MercuryConfigError as exc:
        raise HTTPException(status_code=403, detail=str(exc))


@app.get("/v1/mercury/status", dependencies=[Depends(require_operator)])
async def mercury_status():
    """Setup check. No provider call, no secrets, account IDs masked."""
    _mercury_guard()
    config = None
    try:
        config = mercury.configured_accounts()
    except mercury.MercuryConfigError as exc:
        raise HTTPException(status_code=503, detail=str(exc))
    return {"environment": mercury.mercury_env(),
            "transfers_enabled": mercury.transfers_enabled(),
            "token_configured": mercury.token_configured(),
            "accounts_configured": config is not None,
            "source_account": mercury.mask(config["source_account_id"]) if config else None,
            "destination_account": mercury.mask(config["destination_account_id"]) if config else None,
            "max_transfer_cents": mercury.max_transfer_cents(),
            "daily_max_cents": mercury.daily_max_cents()}


@app.get("/v1/mercury/diagnostic", dependencies=[Depends(require_operator)])
async def mercury_diagnostic():
    """Safe 403 check: token type only, then one read-only accounts call."""
    _mercury_guard()
    out = {"environment": mercury.mercury_env(),
           "token_configured": mercury.token_configured(),
           "token_type": mercury.token_type(),
           "transfers_enabled": mercury.transfers_enabled(),
           "accounts_ok": False, "accounts_count": None, "detail": None}
    if not out["token_configured"]:
        out["detail"] = f"{mercury.token_var()} is not configured."
        return out
    try:
        accounts = mercury.get_accounts()
        out.update(accounts_ok=True, accounts_count=len(accounts))
    except Exception as exc:
        out["detail"] = str(exc)[:350]
    return out


@app.post("/v1/mercury/sandbox/setup", dependencies=[Depends(require_operator)])
async def mercury_sandbox_setup():
    """Sandbox setup: same-bank dummy pair, transfers off. No transfer."""
    try:
        mercury.ensure_sandbox()
    except mercury.MercuryConfigError as exc:
        raise HTTPException(status_code=403, detail=str(exc))
    try:
        return mercury.setup_sandbox()
    except mercury.MercuryConfigError as exc:
        raise HTTPException(status_code=503, detail=str(exc))
    except (mercury.MercuryRejected, mercury.MercuryUnknown) as exc:
        raise HTTPException(status_code=502, detail=str(exc))


@app.get("/v1/mercury/accounts", dependencies=[Depends(require_operator)])
async def mercury_accounts():
    """Masked sandbox accounts and balances. Never account/routing numbers."""
    _mercury_guard()
    try:
        return {"accounts": [mercury.public_account(a)
                             for a in mercury.get_accounts()]}
    except mercury.MercuryConfigError as exc:
        raise HTTPException(status_code=503, detail=str(exc))
    except (mercury.MercuryRejected, mercury.MercuryUnknown) as exc:
        raise HTTPException(status_code=502, detail=str(exc))


class MercuryTransferRequest(PayoutRequest):
    # Optional enrolled accounts (opaque refs from /v1/mercury/accounts
    # or the injector registry); defaults are the confirmed pair.
    source_account_ref: str | None = Field(default=None, min_length=16,
                                           max_length=16)
    destination_account_ref: str | None = Field(default=None, min_length=16,
                                                max_length=16)


@app.post("/v1/mercury/transfers", dependencies=[Depends(require_operator)])
async def mercury_create_transfer(payload: MercuryTransferRequest):
    """Queue one sandbox transfer job. Moves nothing by itself."""
    _mercury_guard()
    if not _KEY_RE.match(payload.idempotency_key):
        raise HTTPException(status_code=422, detail="Invalid idempotency_key.")
    if payload.amount_cents > mercury.max_transfer_cents():
        raise HTTPException(status_code=422,
                            detail="Amount exceeds MERCURY_MAX_TRANSFER_CENTS.")
    if not mercury.transfers_enabled():
        raise HTTPException(status_code=403, detail="Mercury transfers are disabled.")
    if mercury.configured_accounts() is None:
        raise HTTPException(status_code=503, detail="Mercury accounts are not configured.")
    try:
        job, _created = mercury.create_job(
            payload.idempotency_key, payload.amount_cents,
            source_account_ref=payload.source_account_ref,
            destination_account_ref=payload.destination_account_ref)
    except mercury.MercuryConfigError as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    except mercury.DailyCapExceeded as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    except db.IdempotencyConflict:
        raise HTTPException(status_code=409, detail=(
            "Idempotency key was already used with a different request."))
    if _created:
        mercury.audit("transfer_queued", {"idempotency_key": payload.idempotency_key,
                                          "amount_cents": payload.amount_cents})
    return job


@app.get("/v1/mercury/transfers/{idempotency_key}",
         dependencies=[Depends(require_operator)])
async def mercury_get_transfer(idempotency_key: str):
    job = mercury.get_job(idempotency_key)
    if job is None:
        raise HTTPException(status_code=404, detail="Mercury transfer not found.")
    return job


@app.post("/v1/mercury/transfers/{idempotency_key}/sync",
          dependencies=[Depends(require_operator)])
async def mercury_sync_transfer(idempotency_key: str):
    """Poll Mercury and reconcile one job. Never creates a transfer."""
    _mercury_guard()
    job = mercury_worker.sync_job(idempotency_key)
    if job is None:
        raise HTTPException(status_code=404, detail="Mercury transfer not found.")
    return job


@app.post("/v1/mercury/worker/run-once", dependencies=[Depends(require_operator)])
async def mercury_worker_run_once():
    """Run one background-worker cycle now (no paid worker service needed)."""
    _mercury_guard()
    try:
        out = mercury_worker.run_once()
        mercury.audit("worker_run_once", {"transfers_enabled": out.get("transfers_enabled"),
            "processed": (out.get("processed") or {}).get("idempotency_key")})
        return out
    except mercury.MercuryConfigError as exc:
        raise HTTPException(status_code=503, detail=str(exc))


class ProductionConfirmRequest(BaseModel):
    source_account_ref: str = Field(min_length=16, max_length=16)
    destination_account_ref: str = Field(min_length=16, max_length=16)
    confirm: bool = Field(default=False, strict=True)


class UnknownResolveRequest(BaseModel):
    resolution: str
    confirm: bool = Field(default=False, strict=True)
    debit_transaction_id: str | None = None
    credit_transaction_id: str | None = None
    note: str = Field(default="", max_length=200)


@app.post("/v1/mercury/production/confirm-accounts",
          dependencies=[Depends(require_operator)])
async def mercury_production_confirm(payload: ProductionConfirmRequest):
    """Freeze human-chosen masked real accounts. Transfers must be off."""
    _mercury_guard()
    try:
        return mercury.confirm_production_accounts(
            payload.source_account_ref, payload.destination_account_ref,
            confirm=payload.confirm)
    except mercury.MercuryConfigError as exc:
        raise HTTPException(status_code=503, detail=str(exc))
    except (mercury.MercuryRejected, mercury.MercuryUnknown) as exc:
        raise HTTPException(status_code=502, detail=str(exc))


@app.get("/v1/mercury/audit", dependencies=[Depends(require_operator)])
async def mercury_audit():
    _mercury_guard()
    return {"audit": mercury.list_audit()}


@app.post("/v1/mercury/reconciliation/sync", dependencies=[Depends(require_operator)])
async def mercury_reconciliation_sync():
    """One bounded reconciliation cycle: backoff READ polling of open
    internal jobs and movement orders. Zero writes, safe with every
    gate off; SETTLED only when Mercury says sent, UNKNOWN manual."""
    _mercury_guard()
    return mercury_worker.reconcile()


@app.get("/v1/mercury/reconciliation", dependencies=[Depends(require_operator)])
async def mercury_reconciliation():
    """Open/pending/unknown/settled counts, poll bounds, last cycle.
    No provider call, masked."""
    _mercury_guard()
    return mercury_worker.reconciliation_status()


@app.post("/v1/mercury/transfers/{idempotency_key}/resolve-unknown",
          dependencies=[Depends(require_operator)])
async def mercury_resolve_unknown(idempotency_key: str, payload: UnknownResolveRequest):
    """Manual UNKNOWN drill after checking Mercury dashboard; transfers off."""
    _mercury_guard()
    try:
        job = mercury.resolve_unknown(
            idempotency_key, payload.resolution, confirm=payload.confirm,
            debit_id=payload.debit_transaction_id,
            credit_id=payload.credit_transaction_id, note=payload.note)
    except mercury.MercuryConfigError as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    if job is None:
        raise HTTPException(status_code=404, detail="Mercury transfer not found.")
    return job


@app.post("/v1/mercury/transfers/{idempotency_key}/resolve-submitting",
          dependencies=[Depends(require_operator)])
async def mercury_resolve_submitting(idempotency_key: str, payload: UnknownResolveRequest):
    """Manual stuck-SUBMITTING drill after checking Mercury dashboard.

    Same shape and rules as resolve-unknown: operator only, explicit
    confirm=true, transfers off; not_executed -> FAILED, executed
    needs both Mercury leg IDs and returns to SUBMITTED for sync to
    settle on provider evidence. Never resent or requeued blindly.
    """
    _mercury_guard()
    try:
        job = mercury.resolve_submitting(
            idempotency_key, payload.resolution, confirm=payload.confirm,
            debit_id=payload.debit_transaction_id,
            credit_id=payload.credit_transaction_id, note=payload.note)
    except mercury.MercuryConfigError as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    if job is None:
        raise HTTPException(status_code=404, detail="Mercury transfer not found.")
    return job


@app.post("/v1/mercury/injector/run-once", dependencies=[Depends(require_operator)])
async def mercury_injector_run_once():
    """One read-only Injector cycle: credit deposits, record external
    outflows, move nothing."""
    _mercury_guard()
    try:
        return injector.run_once()
    except mercury.MercuryConfigError as exc:
        raise HTTPException(status_code=403, detail=str(exc))
    except (mercury.MercuryRejected, mercury.MercuryUnknown) as exc:
        raise HTTPException(status_code=502, detail=str(exc))


@app.get("/v1/mercury/injections", dependencies=[Depends(require_operator)])
async def mercury_injections():
    """Masked injections plus injected/spent reconciliation. No provider call."""
    _mercury_guard()
    return {"injector_enabled": injector.injector_enabled(),
            "transfers_enabled": mercury.transfers_enabled(),
            "injections": injector.list_injections(),
            "external_outflows": injector.list_external_outflows(),
            **injector.reconciliation()}


# --- Authoritative Injector: deposit orders, pool, health ----------------
# Orders credit nothing; only a real settled Mercury deposit does.
# Production only, operator key, masked, transfers untouched.

class DepositIntentRequest(BaseModel):
    idempotency_key: str = Field(min_length=8, max_length=128)
    amount_cents: int = Field(gt=0, le=2**63 - 1, strict=True)
    provider: str = "mercury_detection"
    destination_account_ref: str | None = Field(default=None, min_length=16,
                                                max_length=16)


def _intent_errors(fn):
    try:
        return fn()
    except db.IdempotencyConflict:
        raise HTTPException(status_code=409, detail=(
            "Idempotency key was already used with a different request."))
    except deposit_intents.IntentCapExceeded as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    except deposit_intents.IntentStateError as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    except deposit_providers.DepositProviderError as exc:
        raise HTTPException(status_code=403, detail=str(exc))
    except mercury.MercuryConfigError as exc:
        raise HTTPException(status_code=403, detail=str(exc))


@app.post("/v1/mercury/injector/deposit-intents",
          dependencies=[Depends(require_operator)])
async def injector_create_intent(payload: DepositIntentRequest):
    """Record a deposit order. Credits nothing, moves nothing, and is
    never spendable; a real settled deposit may settle it later."""
    _mercury_guard()
    if not _KEY_RE.match(payload.idempotency_key):
        raise HTTPException(status_code=422, detail="Invalid idempotency_key.")
    intent, created = _intent_errors(lambda: deposit_intents.create_intent(
        payload.idempotency_key, payload.amount_cents, payload.provider,
        destination_account_ref=payload.destination_account_ref))
    if created:
        mercury.audit("deposit_intent_created",
                      {"idempotency_key": payload.idempotency_key,
                       "amount_cents": payload.amount_cents,
                       "provider": payload.provider})
    return {**intent, "created": created,
            "transfers_enabled": mercury.transfers_enabled()}


@app.get("/v1/mercury/injector/deposit-intents",
         dependencies=[Depends(require_operator)])
async def injector_list_intents():
    _mercury_guard()
    return {"deposit_intents": _intent_errors(deposit_intents.list_intents),
            "by_status": deposit_intents.counts_by_status(),
            "max_intent_cents": deposit_intents.max_intent_cents(),
            "daily_intent_max_cents": deposit_intents.daily_intent_cents()}


@app.get("/v1/mercury/injector/deposit-intents/{idempotency_key}",
         dependencies=[Depends(require_operator)])
async def injector_get_intent(idempotency_key: str):
    _mercury_guard()
    intent = _intent_errors(lambda: deposit_intents.get_intent(idempotency_key))
    if intent is None:
        raise HTTPException(status_code=404, detail="Deposit intent not found.")
    return intent


@app.post("/v1/mercury/injector/deposit-intents/{idempotency_key}/cancel",
          dependencies=[Depends(require_operator)])
async def injector_cancel_intent(idempotency_key: str):
    _mercury_guard()
    intent = _intent_errors(
        lambda: deposit_intents.cancel_intent(idempotency_key))
    if intent is None:
        raise HTTPException(status_code=404, detail="Deposit intent not found.")
    return intent


@app.get("/v1/mercury/injector/pool", dependencies=[Depends(require_operator)])
async def injector_pool():
    """Pool/vault balance: held/available/reserved/pending/spent plus
    per-job holds. Accounting over the owner's Mercury account, no
    holding limit, no provider call. Pending is never spendable."""
    _mercury_guard()
    try:
        return {**injector.pool_balance(), "holds": mercury.list_holds()}
    except mercury.MercuryConfigError as exc:
        raise HTTPException(status_code=403, detail=str(exc))


@app.get("/v1/mercury/injector/health", dependencies=[Depends(require_operator)])
async def injector_health():
    """Cycle metrics, provider state, intents, pool. No provider call."""
    _mercury_guard()
    try:
        return injector.health()
    except mercury.MercuryConfigError as exc:
        raise HTTPException(status_code=403, detail=str(exc))


# --- Unified Movement layer: every external gate OFF by default ----------
# Orders and local approval make no Mercury call; execution needs the
# master + rail (+ approval) gates. Sync is read-only. Recipients and
# invoices are gated pass-through with masked PII; the webhook receiver
# is signature-authenticated, records only, and 404s when disabled.
# Mercury restriction and accounting design: movements.py docstring.

class MovementRequest(BaseModel):
    idempotency_key: str = Field(min_length=8, max_length=128)
    rail: str
    amount_cents: int = Field(gt=0, le=2**63 - 1, strict=True)
    recipient_id: str | None = None
    purpose_category: str | None = None
    purpose_additional_info: str | None = Field(default=None, max_length=280)
    charge_type: str | None = None
    note: str | None = Field(default=None, max_length=280)
    external_memo: str | None = Field(default=None, max_length=299)
    source_account_ref: str | None = Field(default=None, min_length=16,
                                           max_length=16)
    destination_account_ref: str | None = Field(default=None, min_length=16,
                                                max_length=16)


class ConfirmRequest(BaseModel):
    confirm: bool = Field(default=False, strict=True)


def _movement_errors(fn):
    try:
        return fn()
    except db.IdempotencyConflict:
        raise HTTPException(status_code=409, detail=(
            "Idempotency key was already used (movement, transfer job or "
            "hold) with a different request."))
    except mercury.DailyCapExceeded as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    except movements.MovementCapExceeded as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    except movements.MovementDisabled as exc:
        raise HTTPException(status_code=403, detail=str(exc))
    except movements.MovementError as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    except mercury.MercuryConfigError as exc:
        raise HTTPException(status_code=403, detail=str(exc))
    except (mercury.MercuryRejected, mercury.MercuryUnknown) as exc:
        raise HTTPException(status_code=502, detail=str(exc))


@app.get("/v1/mercury/movements/capabilities",
         dependencies=[Depends(require_operator)])
async def movement_capabilities():
    """Rails, documented endpoints/scopes, gates, Mercury restriction.
    No provider call."""
    _mercury_guard()
    return movements.capabilities()


@app.post("/v1/mercury/movements", dependencies=[Depends(require_operator)])
async def movement_create(payload: MovementRequest):
    """Record a local movement order. No hold, no Mercury call, allowed
    while disabled. internal_transfer delegates to the existing job."""
    _mercury_guard()
    if not _KEY_RE.match(payload.idempotency_key):
        raise HTTPException(status_code=422, detail="Invalid idempotency_key.")
    fields = payload.model_dump()
    key, rail, amount = (fields.pop("idempotency_key"), fields.pop("rail"),
                         fields.pop("amount_cents"))
    order, created = _movement_errors(
        lambda: movements.create_order(key, rail, amount, **fields))
    if created:
        mercury.audit("movement_order_created",
                      {"idempotency_key": key, "rail": rail,
                       "amount_cents": amount})
    return {**order, "created": created}


@app.get("/v1/mercury/movements", dependencies=[Depends(require_operator)])
async def movement_list():
    _mercury_guard()
    return {"movements": movements.list_orders(), "gates": movements.gates()}


@app.post("/v1/mercury/movements/run-once",
          dependencies=[Depends(require_operator)])
async def movement_run_once():
    """Execute at most one enabled, locally approved order. Gates off =
    zero Mercury calls."""
    _mercury_guard()
    return _movement_errors(movements.run_once)


@app.get("/v1/mercury/movements/{idempotency_key}",
         dependencies=[Depends(require_operator)])
async def movement_get(idempotency_key: str):
    _mercury_guard()
    order = movements.public(movements.get_order(idempotency_key))
    if order is None:
        raise HTTPException(status_code=404, detail="Movement not found.")
    return order


def _movement_action(fn):
    order = _movement_errors(fn)
    if order is None:
        raise HTTPException(status_code=404, detail="Movement not found.")
    return order


@app.post("/v1/mercury/movements/{idempotency_key}/approve",
          dependencies=[Depends(require_operator)])
async def movement_approve(idempotency_key: str, payload: ConfirmRequest):
    """Local approval (confirm=true): shared-pool hold, still no call."""
    _mercury_guard()
    return _movement_action(lambda: movements.approve_order(
        idempotency_key, confirm=payload.confirm))


@app.post("/v1/mercury/movements/{idempotency_key}/cancel",
          dependencies=[Depends(require_operator)])
async def movement_cancel(idempotency_key: str):
    _mercury_guard()
    return _movement_action(lambda: movements.cancel_order(idempotency_key))


@app.post("/v1/mercury/movements/{idempotency_key}/execute",
          dependencies=[Depends(require_operator)])
async def movement_execute(idempotency_key: str):
    """One write attempt ever, only on an enabled rail."""
    _mercury_guard()
    return _movement_action(lambda: movements.execute_order(idempotency_key))


@app.post("/v1/mercury/movements/{idempotency_key}/sync",
          dependencies=[Depends(require_operator)])
async def movement_sync(idempotency_key: str):
    """Read-only reconciliation poll. Creates and retries nothing."""
    _mercury_guard()
    return _movement_action(lambda: movements.sync_order(idempotency_key))


@app.get("/v1/mercury/recipients", dependencies=[Depends(require_operator)])
async def recipients_list():
    _mercury_guard()
    return _movement_errors(mercury_services.list_recipients)


@app.post("/v1/mercury/recipients", dependencies=[Depends(require_operator)])
async def recipients_create(payload: dict):
    """Gated pass-through; bank numbers are never stored or returned."""
    _mercury_guard()
    return _movement_errors(lambda: mercury_services.create_recipient(payload))


# Invite routes precede /recipients/{recipient_id} so "invites" is
# never read as a recipient ID. All operator-only, RECIPIENTS_ENABLED
# gated in mercury_services; onboardingUrl/email never returned.
@app.post("/v1/mercury/recipients/invites",
          dependencies=[Depends(require_operator)])
async def recipients_invite(payload: dict):
    """Invite a recipient to enter their own bank details at Mercury.
    Moves no money; the onboarding link is omitted from the response."""
    _mercury_guard()
    return _movement_errors(lambda: mercury_services.recipient_invite(payload))


@app.get("/v1/mercury/recipients/invites",
         dependencies=[Depends(require_operator)])
async def recipients_invites_list(status: str | None = None,
                                  limit: int | None = None,
                                  order: str | None = None,
                                  start_after: str | None = None,
                                  end_before: str | None = None):
    _mercury_guard()
    return _movement_errors(lambda: mercury_services.list_recipient_invites(
        status=status, limit=limit, order=order,
        start_after=start_after, end_before=end_before))


@app.get("/v1/mercury/recipients/invites/{invite_id}",
         dependencies=[Depends(require_operator)])
async def recipients_invite_get(invite_id: str):
    _mercury_guard()
    return _movement_errors(
        lambda: mercury_services.get_recipient_invite(invite_id))


@app.delete("/v1/mercury/recipients/invites/{invite_id}",
            dependencies=[Depends(require_operator)])
async def recipients_invite_delete(invite_id: str):
    _mercury_guard()
    return _movement_errors(
        lambda: mercury_services.delete_recipient_invite(invite_id))


@app.get("/v1/mercury/recipients/{recipient_id}",
         dependencies=[Depends(require_operator)])
async def recipients_get(recipient_id: str):
    _mercury_guard()
    return _movement_errors(lambda: mercury_services.get_recipient(recipient_id))


@app.delete("/v1/mercury/recipients/{recipient_id}",
            dependencies=[Depends(require_operator)])
async def recipients_delete(recipient_id: str):
    _mercury_guard()
    return _movement_errors(
        lambda: mercury_services.delete_recipient(recipient_id))


@app.post("/v1/mercury/recipients/{recipient_id}",
          dependencies=[Depends(require_operator)])
async def recipients_update(recipient_id: str, payload: dict):
    _mercury_guard()
    return _movement_errors(
        lambda: mercury_services.update_recipient(recipient_id, payload))


@app.get("/v1/mercury/invoices/customers",
         dependencies=[Depends(require_operator)])
async def invoice_customers():
    _mercury_guard()
    return _movement_errors(mercury_services.list_customers)


@app.post("/v1/mercury/invoices/customers",
          dependencies=[Depends(require_operator)])
async def invoice_customer_create(payload: dict):
    _mercury_guard()
    return _movement_errors(lambda: mercury_services.create_customer(payload))


@app.get("/v1/mercury/invoices", dependencies=[Depends(require_operator)])
async def invoices_list():
    _mercury_guard()
    return _movement_errors(mercury_services.list_invoices)


@app.post("/v1/mercury/invoices", dependencies=[Depends(require_operator)])
async def invoices_create(payload: dict):
    """Gated AR invoice, DontSend by default. Credits nothing."""
    _mercury_guard()
    return _movement_errors(lambda: mercury_services.create_invoice(payload))


@app.get("/v1/mercury/invoices/{invoice_id}",
         dependencies=[Depends(require_operator)])
async def invoices_get(invoice_id: str):
    _mercury_guard()
    return _movement_errors(lambda: mercury_services.get_invoice(invoice_id))


@app.post("/v1/mercury/invoices/{invoice_id}/cancel",
          dependencies=[Depends(require_operator)])
async def invoices_cancel(invoice_id: str):
    _mercury_guard()
    return _movement_errors(lambda: mercury_services.cancel_invoice(invoice_id))


@app.post("/v1/mercury/webhooks/receiver")
async def webhook_receiver(request: Request):
    """Mercury calls this: the HMAC signature is the auth, not the
    operator key. 404 unless WEBHOOKS_ENABLED and a secret are set.
    Records the event only; never credits, never calls Mercury."""
    if not mercury_services.webhooks_configured():
        raise HTTPException(status_code=404, detail="Not found.")
    try:
        return mercury_services.receive_webhook(
            await request.body(), request.headers.get("Mercury-Signature"))
    except movements.MovementError as exc:
        raise HTTPException(status_code=401, detail=str(exc))


@app.get("/v1/mercury/invoices/customers/{customer_id}",
         dependencies=[Depends(require_operator)])
async def invoice_customer_get(customer_id: str):
    _mercury_guard()
    return _movement_errors(lambda: mercury_services.get_customer(customer_id))


@app.delete("/v1/mercury/invoices/customers/{customer_id}",
            dependencies=[Depends(require_operator)])
async def invoice_customer_delete(customer_id: str):
    _mercury_guard()
    return _movement_errors(
        lambda: mercury_services.delete_customer(customer_id))


@app.post("/v1/mercury/invoices/{invoice_id}",
          dependencies=[Depends(require_operator)])
async def invoices_update(invoice_id: str, payload: dict):
    _mercury_guard()
    return _movement_errors(
        lambda: mercury_services.update_invoice(invoice_id, payload))


# --- Stripe depositor: collect -> Stripe payout -> Mercury Injector ----
# OFF by default (zero Stripe calls, webhook 404). Nothing here credits
# the ledger; only the Injector seeing the settled Mercury deposit does.
# Payout bank is Dashboard-only. Design/compliance: stripe_depositor.py.

class StripeDepositRequest(BaseModel):
    idempotency_key: str = Field(min_length=8, max_length=128)
    amount_cents: int = Field(gt=0, le=2**63 - 1, strict=True)
    payment_method_types: list[str] | None = None


class StripeManualPayoutRequest(BaseModel):
    idempotency_key: str = Field(min_length=8, max_length=128)
    amount_cents: int = Field(gt=0, le=2**63 - 1, strict=True)
    confirm: bool = Field(default=False, strict=True)


def _stripe_errors(fn):
    try:
        return fn()
    except db.IdempotencyConflict:
        raise HTTPException(status_code=409, detail=(
            "Idempotency key was already used with a different request."))
    except stripe_depositor.StripeCapExceeded as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    except stripe_depositor.StripeDisabled as exc:
        raise HTTPException(status_code=403, detail=str(exc))
    except deposit_intents.IntentCapExceeded as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    except deposit_intents.IntentStateError as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    except (stripe_depositor.StripeRejected,
            stripe_depositor.StripeUnknown) as exc:
        raise HTTPException(status_code=502, detail=str(exc))
    except stripe_depositor.StripeError as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    except mercury.MercuryConfigError as exc:
        raise HTTPException(status_code=403, detail=str(exc))


@app.get("/v1/stripe/depositor/status", dependencies=[Depends(require_operator)])
async def stripe_status():
    """Gates, mode, caps. No Stripe call, no secrets."""
    return _stripe_errors(stripe_depositor.status)


@app.post("/v1/stripe/depositor/deposits",
          dependencies=[Depends(require_operator)])
async def stripe_create_deposit(payload: StripeDepositRequest):
    """Hosted Checkout link (card + US ACH) for one gross deposit
    intent. Credits nothing; success at Stripe is not money in Mercury."""
    _mercury_guard()
    if not _KEY_RE.match(payload.idempotency_key):
        raise HTTPException(status_code=422, detail="Invalid idempotency_key.")
    deposit, created = _stripe_errors(lambda: stripe_depositor.create_deposit(
        payload.idempotency_key, payload.amount_cents,
        payload.payment_method_types))
    if created:
        mercury.audit("stripe_checkout_created",
                      {"idempotency_key": payload.idempotency_key,
                       "amount_cents": payload.amount_cents,
                       "stripe_env": deposit["stripe_env"]})
    return {**deposit, "created": created,
            "mercury_transfers_enabled": mercury.transfers_enabled()}


@app.get("/v1/stripe/depositor/deposits",
         dependencies=[Depends(require_operator)])
async def stripe_list_deposits():
    _mercury_guard()
    return {"deposits": stripe_depositor.list_deposits(),
            "credits_ledger": False}


@app.get("/v1/stripe/depositor/deposits/{idempotency_key}",
         dependencies=[Depends(require_operator)])
async def stripe_get_deposit(idempotency_key: str):
    _mercury_guard()
    deposit = stripe_depositor.get_deposit(idempotency_key)
    if deposit is None:
        raise HTTPException(status_code=404, detail="Stripe deposit not found.")
    return deposit


@app.post("/v1/stripe/depositor/deposits/{idempotency_key}/sync",
          dependencies=[Depends(require_operator)])
async def stripe_sync_deposit(idempotency_key: str):
    """Read-only Stripe status + balance-transaction fee/net."""
    _mercury_guard()
    deposit = _stripe_errors(
        lambda: stripe_depositor.sync_deposit(idempotency_key))
    if deposit is None:
        raise HTTPException(status_code=404, detail="Stripe deposit not found.")
    return deposit


@app.get("/v1/stripe/depositor/payouts",
         dependencies=[Depends(require_operator)])
async def stripe_list_payouts():
    _mercury_guard()
    return {"payouts": stripe_depositor.list_payouts(),
            "credits_ledger": False}


@app.post("/v1/stripe/depositor/payouts/manual",
          dependencies=[Depends(require_operator)])
async def stripe_manual_payout(payload: StripeManualPayoutRequest):
    """Optional manual payout to the Dashboard bank: separate gate,
    confirm=true, small cap. Automatic payouts need no endpoint."""
    _mercury_guard()
    if not _KEY_RE.match(payload.idempotency_key):
        raise HTTPException(status_code=422, detail="Invalid idempotency_key.")
    payout, created = _stripe_errors(
        lambda: stripe_depositor.create_manual_payout(
            payload.idempotency_key, payload.amount_cents, payload.confirm))
    if created:
        mercury.audit("stripe_manual_payout_created",
                      {"idempotency_key": payload.idempotency_key,
                       "amount_cents": payload.amount_cents,
                       "stripe_env": payout["stripe_env"]})
    return {**payout, "created": created}


@app.post("/v1/stripe/depositor/reconcile",
          dependencies=[Depends(require_operator)])
async def stripe_reconcile():
    """Local only: match payout NET to Injector credits, unique both
    sides; batches stay honestly unmatched. Zero provider calls."""
    _mercury_guard()
    return _stripe_errors(stripe_depositor.reconcile)


@app.post("/v1/stripe/webhooks/receiver")
async def stripe_webhook_receiver(request: Request):
    """Stripe calls this: Stripe-Signature is the auth. 404 unless the
    depositor is enabled with a whsec_ secret. Records tracking only;
    never credits, never calls Stripe or Mercury."""
    if not stripe_depositor.webhooks_configured():
        raise HTTPException(status_code=404, detail="Not found.")
    try:
        return stripe_depositor.receive_webhook(
            await request.body(), request.headers.get("Stripe-Signature"))
    except stripe_depositor.StripeError as exc:
        raise HTTPException(status_code=401, detail=str(exc))


@app.get("/v1/mercury/injector/sources", dependencies=[Depends(require_operator)])
async def injector_sources():
    """The Injector pool as sole source of Blaze money, plus per-arrival
    -rail status (Stripe / direct deposit / invoice). No provider call,
    no credit; see money_sources.py for attribution limits."""
    _mercury_guard()
    return money_sources.registry()


# --- Multi-account Injector: registry + source capabilities -------------
# Enrollment is operator-only, confirm=true, every movement gate off,
# one read-only Mercury accounts call, and credits/moves nothing.

class EnrollRequest(BaseModel):
    account_ref: str = Field(min_length=16, max_length=16)
    confirm: bool = Field(default=False, strict=True)


def _registry_errors(fn):
    try:
        return fn()
    except mercury.MercuryConfigError as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    except (mercury.MercuryRejected, mercury.MercuryUnknown) as exc:
        raise HTTPException(status_code=502, detail=str(exc))


@app.get("/v1/mercury/injector/accounts",
         dependencies=[Depends(require_operator)])
async def injector_accounts():
    """Enrolled accounts (masked) with per-account pools. No provider
    call; use GET /v1/mercury/accounts to see enrollable refs."""
    _mercury_guard()
    try:
        pool = injector.pool_balance()
    except mercury.MercuryConfigError as exc:
        raise HTTPException(status_code=403, detail=str(exc))
    return {"accounts": pool["accounts"],
            "enrolled_accounts": pool["enrolled_accounts"],
            "transfers_enabled": mercury.transfers_enabled(),
            "detail": "The Injector polls only these accounts; every "
                      "rail draws per account. Enroll others with "
                      "POST /v1/mercury/injector/accounts/enroll "
                      "(confirm=true, gates off)."}


@app.post("/v1/mercury/injector/accounts/enroll",
          dependencies=[Depends(require_operator)])
async def injector_enroll(payload: EnrollRequest):
    """Enroll one active Mercury account by opaque ref. Moves and
    credits nothing; the next Injector cycle starts polling it."""
    _mercury_guard()
    return _registry_errors(lambda: mercury.enroll_account(
        payload.account_ref, confirm=payload.confirm))


@app.post("/v1/mercury/injector/accounts/disenroll",
          dependencies=[Depends(require_operator)])
async def injector_disenroll(payload: EnrollRequest):
    """Disenroll only a provably empty, idle account; history stays."""
    _mercury_guard()
    return _registry_errors(lambda: mercury.disenroll_account(
        payload.account_ref, confirm=payload.confirm))


@app.get("/v1/mercury/injector/source-capabilities",
         dependencies=[Depends(require_operator)])
async def injector_source_capabilities():
    """All enrolled accounts, per-account + consolidated pools, and
    every rail with its gates and the accounts it may draw from."""
    _mercury_guard()
    try:
        return movements.source_capabilities()
    except mercury.MercuryConfigError as exc:
        raise HTTPException(status_code=403, detail=str(exc))


# --- Injector Automation: self-contained rules, real money only ----------
# Kill switch INJECTOR_AUTOMATION_ENABLED=false by default; rules are
# created disabled and immutable, confirm=true to create/enable/disable.
# Automation calls no provider and credits nothing: internal firings
# queue the existing job+hold, external firings create a CREATED order
# a human must still approve. See injector_automation.py.

class AutomationRuleRequest(BaseModel):
    rule_id: str = Field(min_length=8, max_length=64)
    trigger_type: str
    source_account_ref: str = Field(min_length=16, max_length=16)
    action_rail: str = "internal_transfer"
    destination_account_ref: str | None = Field(default=None, min_length=16,
                                                max_length=16)
    recipient_id: str | None = None
    purpose_category: str | None = None
    purpose_additional_info: str | None = Field(default=None, max_length=280)
    charge_type: str | None = None
    fixed_amount_cents: int | None = Field(default=None, gt=0, le=2**63 - 1, strict=True)
    percent_basis_points: int | None = Field(default=None, strict=True)
    min_keep_cents: int = Field(default=0, ge=0, le=2**63 - 1, strict=True)
    threshold_cents: int | None = Field(default=None, gt=0, le=2**63 - 1, strict=True)
    cooldown_seconds: int = Field(default=0, ge=0, le=2**63 - 1, strict=True)
    allow_internal_credits: bool = Field(default=False, strict=True)
    dry_run: bool = Field(default=False, strict=True)
    min_trigger_cents: int | None = Field(default=None, gt=0, le=2**63 - 1, strict=True)
    max_trigger_cents: int | None = Field(default=None, gt=0, le=2**63 - 1, strict=True)
    rule_daily_max_cents: int | None = Field(default=None, gt=0, le=2**63 - 1, strict=True)
    exact_trigger_amount: bool = Field(default=False, strict=True)
    confirm: bool = Field(default=False, strict=True)


def _automation_errors(fn):
    try:
        return fn()
    except db.IdempotencyConflict:
        raise HTTPException(status_code=409, detail=(
            "rule_id was already used with a different rule. Rules are "
            "immutable; create a new rule_id."))
    except injector_automation.AutomationError as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    except movements.MovementError as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    except mercury.MercuryConfigError as exc:
        raise HTTPException(status_code=403, detail=str(exc))
    except (mercury.MercuryRejected, mercury.MercuryUnknown) as exc:
        raise HTTPException(status_code=502, detail=str(exc))


@app.get("/v1/mercury/injector/automation/status",
         dependencies=[Depends(require_operator)])
async def automation_status():
    """Kill switch, caps, gates, rule counts. No provider call."""
    _mercury_guard()
    return _automation_errors(injector_automation.status)


@app.post("/v1/mercury/injector/automation/rules",
          dependencies=[Depends(require_operator)])
async def automation_create_rule(payload: AutomationRuleRequest):
    """Create one DISABLED rule (confirm=true). Queues/moves nothing."""
    _mercury_guard()
    fields = payload.model_dump()
    rule, created = _automation_errors(
        lambda: injector_automation.create_rule(**fields))
    return {**rule, "created": created,
            "automation_enabled": injector_automation.automation_enabled(),
            "detail": "Disabled. Enable it explicitly; the kill switch, "
                      "rail gates, caps and real injected money still "
                      "all apply."}


@app.get("/v1/mercury/injector/automation/rules",
         dependencies=[Depends(require_operator)])
async def automation_list_rules():
    _mercury_guard()
    return {"rules": _automation_errors(injector_automation.list_rules),
            "automation_enabled": injector_automation.automation_enabled()}


@app.get("/v1/mercury/injector/automation/rules/{rule_id}",
         dependencies=[Depends(require_operator)])
async def automation_get_rule(rule_id: str):
    _mercury_guard()
    rule = _automation_errors(
        lambda: injector_automation.get_rule(rule_id))
    if rule is None:
        raise HTTPException(status_code=404, detail="Automation rule not found.")
    return rule


@app.post("/v1/mercury/injector/automation/rules/{rule_id}/enable",
          dependencies=[Depends(require_operator)])
async def automation_enable_rule(rule_id: str, payload: ConfirmRequest):
    """Enable (confirm=true). Injection rules re-arm from now, never
    on history; nothing moves until every gate and real money align."""
    _mercury_guard()
    rule = _automation_errors(lambda: injector_automation.enable_rule(
        rule_id, confirm=payload.confirm))
    if rule is None:
        raise HTTPException(status_code=404, detail="Automation rule not found.")
    return rule


@app.post("/v1/mercury/injector/automation/rules/{rule_id}/disable",
          dependencies=[Depends(require_operator)])
async def automation_disable_rule(rule_id: str, payload: ConfirmRequest):
    _mercury_guard()
    rule = _automation_errors(lambda: injector_automation.disable_rule(
        rule_id, confirm=payload.confirm))
    if rule is None:
        raise HTTPException(status_code=404, detail="Automation rule not found.")
    return rule


@app.get("/v1/mercury/injector/automation/events",
         dependencies=[Depends(require_operator)])
async def automation_events(rule_id: str | None = None):
    """Masked exactly-once claims/firings/dry-runs. No provider call."""
    _mercury_guard()
    return {"events": _automation_errors(
        lambda: injector_automation.list_events(rule_id=rule_id))}


@app.post("/v1/mercury/injector/automation/run-once",
          dependencies=[Depends(require_operator)])
async def automation_run_once():
    """One full cycle: real direct Mercury reads (transactions/accounts
    via the Injector), rules/holds, then the existing worker. Gates off
    = reads only, zero writes; a write needs every gate, cap and
    real/injected balance check."""
    _mercury_guard()
    return _automation_errors(injector_automation.cycle)


@app.post("/v1/mercury/injector/pool-reconciliation/run-once",
          dependencies=[Depends(require_operator)])
async def pool_reconciliation_run_once():
    """Mercury reads + idempotent pool-seed backfill + flags. Sends,
    resends, approves and enables nothing."""
    _mercury_guard()
    return _automation_errors(pool_reconciliation.reconcile_pool)


@app.get("/v1/mercury/fiat-proof", dependencies=[Depends(require_operator)])
async def mercury_fiat_proof():
    """Read-only fiat proof report: one Mercury GET /accounts, the
    Injector pool/drift, caps, gates, rule count, the exact missing
    piece per rail, and a bounded reconciliation record. Enables
    nothing, creates no rule, moves no money; tokens are never fiat.
    A failed Mercury read is reported as unknown, never as $0."""
    _mercury_guard()
    try:
        return fiat_proof.report()
    except mercury.MercuryConfigError as exc:
        raise HTTPException(status_code=403, detail=str(exc))


# --- Ryan structure: journal, receipts, invoice link, readiness -------
# Bookkeeping and proof only. No manual cash entry and no
# email reading, no gate/rule/rail change, no money moved. The invoice
# link reaches Mercury only through the existing INVOICES_ENABLED gate.

def _structure_errors(fn):
    try:
        return fn()
    except ryan_structure.StructureError as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    except mercury.MercuryConfigError as exc:
        raise HTTPException(status_code=403, detail=str(exc))


@app.get("/v1/mercury/ryan-structure",
         dependencies=[Depends(require_operator)])
async def mercury_ryan_structure():
    """Four doors and exact missing pieces. Zero provider calls."""
    _mercury_guard()
    return _structure_errors(ryan_structure.structure)


@app.get("/v1/mercury/journal", dependencies=[Depends(require_operator)])
async def mercury_journal(limit: int = 500, offset: int = 0):
    """One page of the persisted double-entry journal; SQL totals."""
    _mercury_guard()
    return _structure_errors(
        lambda: ryan_structure.journal(limit, offset))


@app.get("/v1/mercury/journal.csv",
         dependencies=[Depends(require_operator)])
async def mercury_journal_csv(limit: int = 500, offset: int = 0):
    _mercury_guard()
    return PlainTextResponse(
        _structure_errors(
            lambda: ryan_structure.journal_csv(limit, offset)),
        media_type="text/csv")


@app.get("/v1/mercury/receipts/{transaction_id}",
         dependencies=[Depends(require_operator)])
async def mercury_receipt(transaction_id: str):
    """Receipt only for a settled Injector credit; pending refused."""
    _mercury_guard()
    found = _structure_errors(
        lambda: ryan_structure.receipt(transaction_id))
    if found is None:
        raise HTTPException(status_code=404,
                            detail="No such Mercury deposit record.")
    return found


@app.get("/v1/mercury/verification-requests",
         dependencies=[Depends(require_operator)])
async def mercury_verification_requests(limit: int = 100):
    """Webhook notices waiting for, or checked by, an Injector cycle."""
    _mercury_guard()
    return {"requests": _structure_errors(
        lambda: ryan_structure.verification_requests(limit))}


class InvoiceLinkRequest(BaseModel):
    deposit_intent_key: str = Field(min_length=1, max_length=128)


@app.post("/v1/mercury/invoices/{invoice_id}/link-deposit-intent",
          dependencies=[Depends(require_operator)])
def mercury_invoice_link(invoice_id: str,
                               payload: InvoiceLinkRequest):
    """Link a gate-verified invoice to one deposit intent. No credit."""
    _mercury_guard()
    return _movement_errors(lambda: _structure_errors(
        lambda: ryan_structure.link_invoice(
            invoice_id, payload.deposit_intent_key)))


# --- Plaid read-only: the eyes, never the hands ------------------------
# OFF by default. Masked accounts/balance and a source check only; no
# Transfer/Auth-number code, no ledger credit, no external hold, and
# nothing is marked paid or settled. Dollars still move only when the
# source bank or payer pays Mercury.

def _plaid_readonly_errors(fn):
    try:
        return fn()
    except plaid_readonly.PlaidReadOnlyError as exc:
        raise HTTPException(status_code=403, detail=str(exc))
    except plaid_readonly.PlaidReadFailed as exc:
        raise HTTPException(status_code=502, detail=str(exc))
    except mercury.MercuryConfigError as exc:
        raise HTTPException(status_code=403, detail=str(exc))


@app.get("/v1/mercury/plaid-readonly/status",
         dependencies=[Depends(require_operator)])
async def plaid_readonly_status():
    """Gate and configuration names only. Zero Plaid calls."""
    _mercury_guard()
    return _plaid_readonly_errors(plaid_readonly.status)


@app.get("/v1/mercury/plaid-readonly/accounts",
         dependencies=[Depends(require_operator)])
def plaid_readonly_accounts():
    """Masked source accounts, when the read-only gate is on."""
    _mercury_guard()
    return _plaid_readonly_errors(plaid_readonly.accounts)


@app.get("/v1/mercury/plaid-readonly/balances",
         dependencies=[Depends(require_operator)])
def plaid_readonly_balances():
    """Masked balances. Information only, never a Blaze credit."""
    _mercury_guard()
    return _plaid_readonly_errors(plaid_readonly.balances)


class PlaidSourceCheckRequest(BaseModel):
    amount_cents: int = Field(gt=0, le=2**63 - 1, strict=True)
    account_ref: str | None = Field(default=None, max_length=64)


@app.post("/v1/mercury/plaid-readonly/source-check",
          dependencies=[Depends(require_operator)])
def plaid_readonly_source_check(payload: PlaidSourceCheckRequest):
    """Enough / not enough / unknown; failed reads stay unknown."""
    _mercury_guard()
    return _plaid_readonly_errors(
        lambda: plaid_readonly.source_check(
            payload.amount_cents, payload.account_ref))


# --- Integration loop: keep looking, never invent ----------------------
# One verification/bookkeeping cycle. No rules evaluated, no invoice
# sent, no hold queued, no worker called, no money moved. At $0 it
# reports $0 cleanly; dollars enter only when a bank/payer pays Mercury.

@app.get("/v1/mercury/integration-loop/status",
         dependencies=[Depends(require_operator)])
async def integration_loop_status():
    """Local loop state and doors. Zero provider calls."""
    _mercury_guard()
    return _structure_errors(integration_loop.status)


@app.post("/v1/mercury/integration-loop/run-once",
          dependencies=[Depends(require_operator)])
def integration_loop_run_once():
    """Plaid eyes -> notices -> Injector -> journal -> receipts."""
    _mercury_guard()
    return _structure_errors(integration_loop.run_once)


# --- Gelgem's dual-layer ledger: native balance + track tracking ------
# Read-only local views (plus the idempotent journal backfill). Zero
# provider calls, no gate/rule/rail change, no money moved.

@app.get("/v1/mercury/dual-ledger",
         dependencies=[Depends(require_operator)])
async def mercury_dual_ledger():
    """Layer 1 balance + journal, layer 2 tracking, orchestration."""
    _mercury_guard()
    return _structure_errors(dual_ledger.status)


@app.get("/v1/mercury/dual-ledger/tracking",
         dependencies=[Depends(require_operator)])
async def mercury_dual_ledger_tracking(limit: int = 100,
                                       offset: int = 0):
    """Layer 2: one bounded, masked page across all tracking tables."""
    _mercury_guard()
    return _structure_errors(
        lambda: dual_ledger.tracking(limit, offset))
