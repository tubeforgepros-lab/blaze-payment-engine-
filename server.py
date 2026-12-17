from fiat_seeder import seed_cash_deposit
from fiat_seeder import seed_fiat_to_chase
from fastapi.responses import HTMLResponse
import os, hmac, asyncio
from contextlib import asynccontextmanager
from fastapi import FastAPI, Header, HTTPException, Request
from pydantic import BaseModel, Field
from db import get_db_connection, is_postgres
from jpm_injector import execute_native_self_deposit, init_native_db
from reconciler import run_truth_reconciliation, verify_jpm_webhook

ADMIN_API_KEY = os.getenv("INJECTOR_API_KEY", "").strip()
DEFAULT_JPM_ACCOUNT = os.getenv("JPM_MASTER_ACCOUNT_ID", "VA_POOL_01")

async def _reconciliation_loop():
    while True:
        await asyncio.sleep(60)
        try:
            await asyncio.to_thread(run_truth_reconciliation, DEFAULT_JPM_ACCOUNT)
        except Exception as exc:
            print(f"[RECONCILE_WARN] {exc}")

@asynccontextmanager
async def lifespan(app: FastAPI):
    init_native_db()
    task = asyncio.create_task(_reconciliation_loop())
    yield
    task.cancel()

app = FastAPI(title="Blaze J.P. Morgan Direct Self-Deposit Engine", lifespan=lifespan)

def _require_api_key(x_api_key: str | None):
    if ADMIN_API_KEY and not hmac.compare_digest(ADMIN_API_KEY, x_api_key or ""):
        raise HTTPException(status_code=401, detail="Unauthorized")

class InjectRequest(BaseModel):
    job_id: str = Field(..., min_length=4, max_length=128)
    amount_usd: float = Field(..., gt=0)
    source_va: str = Field(..., min_length=4)
    target_chase_dda: str = Field(..., min_length=4)

@app.get("/healthz")
def healthz():
    return {"status": "ok", "database": "postgres" if is_postgres() else "sqlite"}

@app.post("/v1/inject/jpm")
def inject_jpm(req: InjectRequest, x_api_key: str | None = Header(default=None)):
    _require_api_key(x_api_key)
    try:
        return execute_native_self_deposit(req.job_id, req.amount_usd, req.source_va, req.target_chase_dda)
    except ValueError as err:
        raise HTTPException(status_code=400, detail=str(err))
    except RuntimeError as err:
        raise HTTPException(status_code=409, detail=str(err))

@app.get("/v1/ledger/balances")
def get_balances(x_api_key: str | None = Header(default=None)):
    _require_api_key(x_api_key)
    with get_db_connection() as conn:
        cur = conn.cursor()
        cur.execute("SELECT * FROM native_ledger ORDER BY account_id ASC")
        accounts = [dict(r) for r in cur.fetchall()]
        cur.execute("SELECT * FROM track_ledger ORDER BY updated_at DESC LIMIT 25")
        recent_jobs = [dict(r) for r in cur.fetchall()]
    return {"backend": "postgres" if is_postgres() else "sqlite", "native_ledger": accounts, "recent_jobs": recent_jobs}

@app.post("/v1/webhooks/jpm")
async def jpm_webhook(request: Request, x_jpm_signature: str | None = Header(default=None)):
    raw = await request.body()
    try:
        return verify_jpm_webhook(raw, x_jpm_signature or "")
    except PermissionError as err:
        raise HTTPException(status_code=401, detail=str(err))

@app.post("/v1/reconcile")
def trigger_reconcile(x_api_key: str | None = Header(default=None)):
    _require_api_key(x_api_key)
    return run_truth_reconciliation(DEFAULT_JPM_ACCOUNT)


@app.get("/", response_class=HTMLResponse)
def operator_dashboard():
    with open("dashboard.html", "r", encoding="utf-8") as f:
        return f.read()


class SeedRequest(BaseModel):
    job_id: str = Field(..., min_length=4, max_length=128)
    amount_usd: float = Field(..., gt=0)
    mode: str = Field(default="ledger_credit")

@app.post("/v1/seed/chase")
def api_seed_chase(req: SeedRequest, x_api_key: str | None = Header(default=None)):
    _require_api_key(x_api_key)
    try:
        return seed_fiat_to_chase(req.job_id, req.amount_usd, req.mode)
    except ValueError as err:
        raise HTTPException(status_code=400, detail=str(err))
    except Exception as err:
        raise HTTPException(status_code=502, detail=str(err))


class CashSeedRequest(BaseModel):
    job_id: str = Field(..., min_length=4, max_length=128)
    amount_usd: float = Field(..., gt=0)
    chase_receipt_ref: str = Field(..., min_length=2, max_length=64)
    location_note: str = Field(default="CHASE_ATM_BRANCH", max_length=64)

@app.post("/v1/seed/chase")
def api_seed_chase(req: CashSeedRequest, x_api_key: str | None = Header(default=None)):
    _require_api_key(x_api_key)
    try:
        return seed_cash_deposit(req.job_id, req.amount_usd, req.chase_receipt_ref, req.location_note)
    except ValueError as err:
        raise HTTPException(status_code=400, detail=str(err))
