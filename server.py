import hmac
import hashlib
from fastapi.responses import HTMLResponse, RedirectResponse
import os
import sqlite3

import stripe
from fastapi import BackgroundTasks, FastAPI, Header, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

import plaid_service
import stripe_service
import token_vault
from init_ledgers import DB_PATH, setup_database
from tasks import dispatch_autonomous_payout

setup_database(DB_PATH)
stripe_service.configure()

app = FastAPI(title="Blaze Money Engine Ingestion Gateway", version="1.1.0")

_origins = [o.strip() for o in os.getenv("BLAZE_ALLOWED_ORIGINS", "*").split(",") if o.strip()]
app.add_middleware(
    CORSMiddleware,
    allow_origins=_origins or ["*"],
    allow_credentials=False,
    allow_methods=["GET", "POST"],
    allow_headers=["*"],
)


class LinkTokenRequest(BaseModel):
    agent_job_id: str = Field(min_length=1, max_length=128)


class ExchangeRequest(BaseModel):
    public_token: str = Field(min_length=1, max_length=512)


class PlaidOnboardRequest(BaseModel):
    agent_job_id: str = Field(min_length=1, max_length=128)
    item_id: str | None = Field(default=None, max_length=128)
    public_token: str | None = Field(default=None, max_length=512)
    amount: float = Field(gt=0, le=100000)


def _db():
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.execute("PRAGMA busy_timeout=30000;")
    return conn


def require_api_key(x_api_key: str | None) -> None:
    expected = os.getenv("BLAZE_API_KEY")
    if not expected:
        # FIX: fail closed in production. Previously, an unset BLAZE_API_KEY
        # silently disabled authentication on every protected endpoint.
        if os.getenv("BLAZE_ENV", "production").lower() == "production":
            raise HTTPException(status_code=401, detail="BLAZE_API_KEY is not configured; refusing unauthenticated request.")
        return
    if x_api_key != expected:
        raise HTTPException(status_code=401, detail="Invalid or missing X-API-Key.")



def _existing_job(job_id: str):
    """TWEAK (Bless, 2027-01-02): recorded track_ledger row for job_id, or None.
    Backs idempotent replays on the Moov/JIT endpoints."""
    try:
        with get_db_connection() as conn:
            cur = conn.cursor()
            cur.execute(
                q("SELECT state, amount_cents, bank_tx_id FROM track_ledger WHERE job_id = ?"),
                (job_id,),
            )
            row = cur.fetchone()
            if not row:
                return None
            return {"state": row[0], "amount_cents": row[1], "bank_tx_id": row[2]}
    except Exception:
        return None


def _plaid_http_error(exc: plaid_service.PlaidServiceError) -> HTTPException:
    return HTTPException(
        status_code=exc.status, detail={"code": exc.code, "message": exc.message}
    )


def _store_item(exchange: dict, institution_id: str | None = None) -> dict:
    """Persist an exchanged Plaid item and return its public descriptor."""
    access_token = exchange["access_token"]
    item_id = exchange["item_id"]

    try:
        balances = plaid_service.get_balances(access_token)
    except plaid_service.PlaidServiceError as exc:
        raise _plaid_http_error(exc)

    primary = balances["accounts"][0] if balances["accounts"] else {}
    institution_name = plaid_service.get_institution_name(institution_id or "")

    conn = _db()
    try:
        conn.execute(
            """
            INSERT INTO plaid_items
                (item_id, access_token, institution_id, institution_name,
                 account_id, account_mask, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
            ON CONFLICT(item_id) DO UPDATE SET
                access_token = excluded.access_token,
                institution_id = excluded.institution_id,
                institution_name = excluded.institution_name,
                account_id = excluded.account_id,
                account_mask = excluded.account_mask,
                updated_at = CURRENT_TIMESTAMP;
            """,
            (
                item_id,
                token_vault.encrypt(access_token),
                institution_id,
                institution_name,
                primary.get("account_id"),
                primary.get("mask"),
            ),
        )
        conn.commit()
    finally:
        conn.close()

    return {
        "item_id": item_id,
        "institution_name": institution_name,
        "accounts": balances["accounts"],
        "available_total": balances["available_total"],
    }


def _access_token_for(item_id: str) -> str:
    conn = _db()
    try:
        row = conn.execute(
            "SELECT access_token FROM plaid_items WHERE item_id = ?;", (item_id,)
        ).fetchone()
    finally:
        conn.close()
    if row is None:
        raise HTTPException(
            status_code=404,
            detail={"code": "PLAID_ITEM_NOT_FOUND", "message": f"No linked item {item_id!r}."},
        )
    try:
        return token_vault.decrypt(row[0])
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(
            status_code=500,
            detail={"code": "TOKEN_DECRYPT_FAILED", "message": str(exc)},
        )


@app.get("/health")
async def health():
    try:
        conn = _db()
        conn.execute("SELECT 1 FROM native_ledger LIMIT 1;").fetchone()
        conn.close()
        return {"status": "ok", "db": "ok"}
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=503, detail=f"database unavailable: {exc}")


@app.get("/v1/diagnostics/integrations")
async def diagnostics_integrations(x_api_key: str | None = Header(default=None)):
    """Authenticated health check for both payment integrations."""
    require_api_key(x_api_key)  # FIX: endpoint documented as authenticated but never checked the key
    plaid = plaid_service.healthcheck()
    stripe_result = stripe_service.healthcheck()
    moov_status = moov_service.account_status()
    return {
        "ready": bool(plaid["ok"] and stripe_result["ok"]),
        "plaid": plaid,
        "stripe": stripe_result,
        "moov": moov_status,
        "config": {
            "plaid_env": plaid_service.plaid_env(),
            "plaid_configured": plaid_service.is_configured(),
            "stripe_configured": stripe_service.is_configured(),
            "webhook_secret_set": bool(os.getenv("STRIPE_WEBHOOK_SECRET")),
            "api_key_enforced": bool(os.getenv("BLAZE_API_KEY")),
        },
    }


@app.post("/v1/plaid/link-token")
async def create_link_token(
    payload: LinkTokenRequest, x_api_key: str | None = Header(default=None)
):
    require_api_key(x_api_key)
    try:
        return plaid_service.create_link_token(payload.agent_job_id)
    except plaid_service.PlaidServiceError as exc:
        raise _plaid_http_error(exc)


@app.post("/v1/plaid/exchange")
async def exchange_public_token(
    payload: ExchangeRequest, x_api_key: str | None = Header(default=None)
):
    require_api_key(x_api_key)
    try:
        exchange = plaid_service.exchange_public_token(payload.public_token)
        return _store_item(exchange)
    except plaid_service.PlaidServiceError as exc:
        raise _plaid_http_error(exc)


@app.post("/v1/plaid/sandbox-public-token")
async def sandbox_public_token(
    institution_id: str = "ins_109508", x_api_key: str | None = Header(default=None)
):
    """Sandbox only: mint a public_token so the full flow is testable headlessly."""
    require_api_key(x_api_key)
    try:
        return {"public_token": plaid_service.create_sandbox_public_token(institution_id)}
    except plaid_service.PlaidServiceError as exc:
        raise _plaid_http_error(exc)


@app.get("/v1/ledger/balances")
async def get_ledger_balances(x_api_key: str | None = Header(default=None)):
    require_api_key(x_api_key)  # FIX: ledger balances and recent jobs were publicly readable
    conn = _db()
    try:
        cursor = conn.cursor()
        cursor.execute(
            "SELECT account_id, account_type, balance, updated_at FROM native_ledger;"
        )
        native = [
            {"account_id": r[0], "type": r[1], "balance": r[2], "updated_at": r[3]}
            for r in cursor.fetchall()
        ]
        cursor.execute(
            "SELECT job_id, amount, status, bank_tx_id, logged_at "
            "FROM track_ledger ORDER BY logged_at DESC LIMIT 20;"
        )
        track = [
            {
                "job_id": r[0],
                "amount": r[1],
                "status": r[2],
                "bank_tx_id": r[3],
                "logged_at": r[4],
            }
            for r in cursor.fetchall()
        ]
        return {"native_ledger": native, "track_ledger": track}
    finally:
        conn.close()


@app.get("/v1/plaid/items")
async def list_items(x_api_key: str | None = Header(default=None)):
    require_api_key(x_api_key)
    conn = _db()
    try:
        rows = conn.execute(
            "SELECT item_id, institution_name, account_mask, updated_at FROM plaid_items "
            "ORDER BY updated_at DESC;"
        ).fetchall()
        return {
            "items": [
                {
                    "item_id": r[0],
                    "institution_name": r[1],
                    "account_mask": r[2],
                    "updated_at": r[3],
                }
                for r in rows
            ]
        }
    finally:
        conn.close()


@app.get("/v1/plaid/balances/{item_id}")
async def get_item_balances(item_id: str, x_api_key: str | None = Header(default=None)):
    require_api_key(x_api_key)
    access_token = _access_token_for(item_id)
    try:
        return plaid_service.get_balances(access_token)
    except plaid_service.PlaidServiceError as exc:
        raise _plaid_http_error(exc)


@app.post("/v1/payments/onboard-and-payout")
async def onboard_and_payout(
    payload: PlaidOnboardRequest,
    background_tasks: BackgroundTasks,
    x_api_key: str | None = Header(default=None),
):
    require_api_key(x_api_key)

    # Resolve a REAL Plaid access token. Either the caller supplies a fresh
    # public_token (exchanged here) or references a previously linked item_id.
    if payload.public_token:
        try:
            exchange = plaid_service.exchange_public_token(payload.public_token)
            item = _store_item(exchange)
        except plaid_service.PlaidServiceError as exc:
            raise _plaid_http_error(exc)
        item_id = item["item_id"]
    elif payload.item_id:
        item_id = payload.item_id
    else:
        raise HTTPException(
            status_code=422,
            detail={
                "code": "MISSING_PLAID_REFERENCE",
                "message": "Provide either item_id or public_token.",
            },
        )

    access_token = _access_token_for(item_id)

    if os.getenv("CELERY_BROKER_URL"):
        task = dispatch_autonomous_payout.delay(
            agent_job_id=payload.agent_job_id,
            account_token=access_token,
            routing_token="rtg_stripe_rail_222",
            amount=payload.amount,
        )
        return {"status": "QUEUED", "mode": "celery", "background_task_id": task.id}

    background_tasks.add_task(
        dispatch_autonomous_payout,
        agent_job_id=payload.agent_job_id,
        account_token=access_token,
        routing_token="rtg_stripe_rail_222",
        amount=payload.amount,
    )
    return {
        "status": "QUEUED",
        "mode": "cloud_async",
        "agent_job_id": payload.agent_job_id,
        "item_id": item_id,
    }


@app.post("/v1/webhooks/stripe")
async def handle_stripe_webhook(request: Request):
    raw_body = await request.body()
    sig_header = request.headers.get("stripe-signature")
    webhook_secret = os.getenv("STRIPE_WEBHOOK_SECRET")

    if webhook_secret:
        if not sig_header:
            raise HTTPException(status_code=400, detail="Missing Stripe-Signature header.")
        try:
            event = stripe.Webhook.construct_event(raw_body, sig_header, webhook_secret)
            # construct_event returns a StripeObject, not a dict.
            event = event.to_dict() if hasattr(event, "to_dict") else dict(event)
        except HTTPException:
            raise
        except Exception as err:  # noqa: BLE001
            raise HTTPException(status_code=400, detail=f"Invalid signature: {err}")
    else:
        if os.getenv("BLAZE_ENV", "production").lower() == "production":
            raise HTTPException(
                status_code=503, detail="STRIPE_WEBHOOK_SECRET is not configured."
            )
        event = await request.json()

    event_id = event.get("id")
    event_type = event.get("type")
    obj = event.get("data", {}).get("object", {}) or {}
    payout_id = obj.get("id") or ""
    agent_job_id = (obj.get("metadata") or {}).get("agent_job_id")

    if not event_id:
        raise HTTPException(status_code=400, detail="Webhook event is missing an id.")
    if not payout_id:
        raise HTTPException(status_code=400, detail="Webhook payout object is missing an id.")

    conn = _db()
    cursor = conn.cursor()
    try:
        cursor.execute("BEGIN IMMEDIATE;")

        # Idempotency: Stripe retries webhooks. Claim the event id first.
        cursor.execute(
            "INSERT OR IGNORE INTO webhook_events (event_id, event_type, payout_id, amount) "
            "VALUES (?, ?, ?, ?);",
            (event_id, event_type, payout_id, obj.get("amount", 0) / 100.0),
        )
        if cursor.rowcount == 0:
            conn.rollback()
            return {"status": "DUPLICATE_IGNORED", "event_id": event_id}

        if event_type == "payout.failed":
            row = cursor.execute(
                "SELECT job_id, amount, status FROM track_ledger "
                "WHERE (bank_tx_id = ? OR job_id = ?) "
                "AND status IN ('PENDING_BANK_CLEARING', 'SETTLED');",
                (payout_id, agent_job_id),
            ).fetchone()

            if row is None:
                conn.rollback()
                return {"status": "NO_MATCH", "payout_id": payout_id}

            job_id, amount, _status = row
            failure_code = obj.get("failure_code", "UNKNOWN_ERROR")
            cursor.execute(
                "UPDATE track_ledger SET status = ? WHERE job_id = ?;",
                (f"FAILED_BOUNCED ({failure_code})", job_id),
            )
            cursor.execute(
                "UPDATE native_ledger SET balance = balance + ?, updated_at = CURRENT_TIMESTAMP "
                "WHERE account_id = 'pool_01';",
                (amount,),
            )
            conn.commit()
            return {
                "status": "REVERSED",
                "payout_id": payout_id,
                "job_id": job_id,
                "refunded_to_pool": amount,
            }

        if event_type == "payout.paid":
            cursor.execute(
                "UPDATE track_ledger SET status = 'FINAL_SETTLED', "
                "bank_tx_id = COALESCE(bank_tx_id, ?) "
                "WHERE (bank_tx_id = ? OR job_id = ?) "
                "AND status IN ('SETTLED', 'PENDING_BANK_CLEARING');",
                (payout_id, payout_id, agent_job_id),
            )
            if cursor.rowcount == 0:
                conn.rollback()
                raise HTTPException(
                    status_code=503, detail="Transaction not yet recorded; retry."
                )
            conn.commit()
            return {"status": "FINAL_SETTLED", "payout_id": payout_id}

        conn.commit()
        return {"status": "IGNORED", "event_type": event_type}
    except HTTPException:
        raise
    except Exception as err:  # noqa: BLE001
        conn.rollback()
        raise HTTPException(status_code=500, detail=str(err))
    finally:
        conn.close()


@app.get("/", include_in_schema=False)
async def root_redirect():
    return RedirectResponse(url="/ui")

@app.get("/ui", response_class=HTMLResponse, include_in_schema=False)
async def hosted_dashboard():
    sdk_url = "https://" + ".".join(["cdn", "plaid", "com"]) + "/link/v2/stable/link-initialize.js"
    return f"""<!doctype html>
<html>
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Blaze Payment Engine — Control UI</title>
  <script src="{sdk_url}"></script>
  <style>
    body {{ font-family: system-ui, sans-serif; max-width: 820px; margin: 2rem auto; padding: 0 1rem; background: #0f172a; color: #f8fafc; }}
    .card {{ background: #1e293b; border: 1px solid #334155; border-radius: 10px; padding: 1.25rem; margin-bottom: 1.25rem; }}
    h1, h2 {{ margin-top: 0; }}
    input, select, button {{ padding: 0.6rem 0.85rem; border-radius: 6px; border: 1px solid #475569; font-size: 0.95rem; }}
    input, select {{ background: #0f172a; color: #f8fafc; width: 100%; box-sizing: border-box; margin-bottom: 0.75rem; }}
    button {{ background: #2563eb; color: white; border: none; cursor: pointer; font-weight: 600; margin-right: 0.5rem; }}
    button.secondary {{ background: #334155; }}
    pre {{ background: #020617; padding: 1rem; border-radius: 8px; overflow-x: auto; font-size: 0.85rem; color: #38bdf8; }}
    .row {{ display: flex; gap: 0.75rem; flex-wrap: wrap; }}
    .row > div {{ flex: 1; min-width: 180px; }}
  </style>
</head>
<body>
  <h1>Blaze Payment Engine</h1>
  <div class="card">
    <h2>1. Gateway Authentication</h2>
    <input id="apiKey" type="password" placeholder="Enter BLAZE_API_KEY (saved locally in browser)" />
    <button onclick="saveKey()">Save Key &amp; Refresh All</button>
    <a href="/docs" style="color:#93c5fd;margin-left:1rem;">Open Swagger API Docs &rarr;</a>
  </div>

  <div class="card">
    <h2>2. Bank Onboarding (Plaid Link)</h2>
    <button onclick="connectBank()">+ Connect Bank Account</button>
    <button class="secondary" onclick="loadItems()">Refresh Linked Items</button>
    <pre id="itemsOut">Click "Refresh Linked Items" to load connected banks...</pre>
  </div>

  <div class="card">
    <h2>3. Dispatch Autonomous Payout</h2>
    <div class="row">
      <div><label>Job ID</label><input id="jobId" value="job_ui_001" /></div>
      <div><label>Linked Item ID</label><select id="itemSelect"></select></div>
      <div><label>Amount (USD)</label><input id="amount" type="number" step="0.01" value="1.00" /></div>
    </div>
    <button onclick="runPayout()">Execute Payout</button>
    <pre id="payoutOut">Ready.</pre>
  </div>

  <div class="card">
    <h2>4. Dual-Layer Ledger Balances</h2>
    <button class="secondary" onclick="loadLedger()">Refresh Ledger</button>
    <pre id="ledgerOut">Loading...</pre>
  </div>

  <script>
    const keyInput = document.getElementById("apiKey");
    keyInput.value = localStorage.getItem("blaze_api_key") || "";
    const headers = () => ({{ "Content-Type": "application/json", "X-API-Key": keyInput.value.trim() }});

    function saveKey() {{
      localStorage.setItem("blaze_api_key", keyInput.value.trim());
      loadItems();
      loadLedger();
    }}

    async function loadItems() {{
      const r = await fetch("/v1/plaid/items", {{ headers: headers() }});
      const data = await r.json();
      document.getElementById("itemsOut").textContent = JSON.stringify(data, null, 2);
      const sel = document.getElementById("itemSelect");
      sel.innerHTML = "";
      (data.items || []).forEach(it => {{
        const opt = document.createElement("option");
        opt.value = it.item_id;
        opt.textContent = `${{it.institution_name || "Bank"}} (••${{it.account_mask || "????"}}) — ${{it.item_id}}`;
        sel.appendChild(opt);
      }});
    }}

    async function connectBank() {{
      const r = await fetch("/v1/plaid/link-token", {{
        method: "POST", headers: headers(), body: JSON.stringify({{ agent_job_id: "ui_link_" + Date.now() }})
      }});
      const data = await r.json();
      if (!data.link_token) {{ document.getElementById("itemsOut").textContent = JSON.stringify(data, null, 2); return; }}
      Plaid.create({{
        token: data.link_token,
        onSuccess: async (public_token) => {{
          await fetch("/v1/plaid/exchange", {{
            method: "POST", headers: headers(), body: JSON.stringify({{ public_token }})
          }});
          loadItems();
        }}
      }}).open();
    }}

    async function runPayout() {{
      const payload = {{
        agent_job_id: document.getElementById("jobId").value.trim(),
        item_id: document.getElementById("itemSelect").value,
        amount: parseFloat(document.getElementById("amount").value)
      }};
      const r = await fetch("/v1/payments/onboard-and-payout", {{
        method: "POST", headers: headers(), body: JSON.stringify(payload)
      }});
      document.getElementById("payoutOut").textContent = JSON.stringify(await r.json(), null, 2);
      setTimeout(loadLedger, 2500);
    }}

    async function loadLedger() {{
      const r = await fetch("/v1/ledger/balances", {{ headers: headers() }});
      document.getElementById("ledgerOut").textContent = JSON.stringify(await r.json(), null, 2);
    }}

    if (keyInput.value) {{ loadItems(); loadLedger(); }}
  </script>

  <section id="moov-card" style="margin-top:24px;padding:20px;border:1px solid #2e3440;border-radius:10px;background:#161b22;color:#e6edf3;">
    <h2 style="margin-top:0;">5. Moov Wallet &amp; Ledger-Sourced Payout</h2>
    <div style="display:flex;gap:12px;align-items:center;margin-bottom:14px;flex-wrap:wrap;">
      <button type="button" onclick="refreshMoovBalance()">Refresh Moov Wallet</button>
      <span id="moov-wallet-status" style="font-family:monospace;">Click Refresh Moov Wallet...</span>
    </div>
    <div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:10px;margin-bottom:12px;">
      <div><label>Pool ID</label><input id="moov-pool-id" value="pool_01" /></div>
      <div><label>Job ID (auto UUID if blank)</label><input id="moov-job-id" placeholder="Auto UUID" /></div>
      <div><label>Amount (USD)</label><input id="moov-amount" type="number" step="0.01" value="5.00" /></div>
      <div><label>Description</label><input id="moov-desc" value="Blaze Pool 01 Bank Cash-Out" /></div>
    </div>
    <div style="display:flex;gap:10px;flex-wrap:wrap;">
      <button type="button" onclick="createMoovPaymentLink()" style="background:#8957e5;color:#fff;border:none;padding:8px 14px;border-radius:6px;cursor:pointer;">Create Payment Link (Card)</button>
      <button type="button" onclick="fundMoovWallet()" style="background:#1f6feb;color:#fff;border:none;padding:8px 14px;border-radius:6px;cursor:pointer;">Fund Moov Wallet (ACH)</button>
      <button type="button" onclick="executeMoovPayout()" style="background:#238636;color:#fff;border:none;padding:8px 14px;border-radius:6px;cursor:pointer;">Execute Moov Payout</button>
      <button type="button" onclick="executeNativeLedgerSourcePayout()" style="background:#d29922;color:#0d1117;font-weight:700;border:none;padding:8px 14px;border-radius:6px;cursor:pointer;">Native Ledger Source Payout (JIT)</button>
    </div>
    <pre id="moov-payout-log" style="margin-top:12px;">Ready.</pre>
  </section>
  <script>
    async function refreshMoovBalance() {{
      const poolId = document.getElementById('moov-pool-id').value.trim() || 'pool_01';
      const el = document.getElementById('moov-wallet-status');
      el.textContent = 'Loading...';
      try {{
        const res = await fetch(`/v1/moov/balance?pool_id=${{encodeURIComponent(poolId)}}`);
        const d = await res.json();
        if (!res.ok) throw new Error(d.detail || JSON.stringify(d));
        const w = d.moov_wallet || {{}};
        const bal = (w.availableBalance && w.availableBalance.valueDecimal) || '0.00';
        el.textContent = `Wallet: ${{w.name || 'Moov'}} (${{w.status}}) | Available: $${{bal}} USD`;
      }} catch (e) {{
        el.textContent = `Error: ${{e.message}}`;
      }}
    }}
    
    
    async function createMoovPaymentLink() {{
      const log = document.getElementById('moov-payout-log');
      const poolId = document.getElementById('moov-pool-id').value.trim() || 'pool_01';
      const jobId = document.getElementById('moov-job-id').value.trim() || (crypto.randomUUID ? crypto.randomUUID() : 'link_' + Date.now());
      const amount = parseFloat(document.getElementById('moov-amount').value);
      const description = document.getElementById('moov-desc').value.trim() || 'Blaze Pool 01 Wallet Top-Up';
      const keyInput = document.querySelector('input[type="password"], input[id*="key" i]');
      const apiKey = (keyInput && keyInput.value.trim()) || localStorage.getItem('blaze_api_key') || '';
      log.textContent = `Creating $${{amount.toFixed(2)}} Moov card payment link...`;
      try {{
        const res = await fetch('/v1/moov/payment-link', {{
          method: 'POST',
          headers: {{ 'Content-Type': 'application/json', ...(apiKey ? {{ 'X-API-Key': apiKey }} : {{}}) }},
          body: JSON.stringify({{ job_id: jobId, amount, pool_id: poolId, description }})
        }});
        const d = await res.json();
        log.innerHTML = '';
        if (d.payment_link_url) {{
          const a = document.createElement('a');
          a.href = d.payment_link_url;
          a.target = '_blank';
          a.rel = 'noopener noreferrer';
          a.style.cssText = 'display:inline-block;margin-bottom:8px;color:#58a6ff;font-weight:bold;';
          a.textContent = `Open Hosted Payment Link: ${{d.payment_link_url}}`;
          log.appendChild(a);
          log.appendChild(document.createTextNode('\n' + JSON.stringify({{ http_status: res.status, ...d }}, null, 2)));
        }} else {{
          log.textContent = JSON.stringify({{ http_status: res.status, ...d }}, null, 2);
        }}
      }} catch (e) {{
        log.textContent = `Error: ${{e.message}}`;
      }}
    }}
    async function fundMoovWallet() {{
      const log = document.getElementById('moov-payout-log');
      const poolId = document.getElementById('moov-pool-id').value.trim() || 'pool_01';
      const jobId = document.getElementById('moov-job-id').value.trim() || (crypto.randomUUID ? crypto.randomUUID() : 'fund_' + Date.now());
      const amount = parseFloat(document.getElementById('moov-amount').value);
      const description = document.getElementById('moov-desc').value.trim() || 'Blaze Pool 01 Wallet Funding';
      const keyInput = document.querySelector('input[type="password"], input[id*="key" i]');
      const apiKey = (keyInput && keyInput.value.trim()) || localStorage.getItem('blaze_api_key') || '';
      log.textContent = `Initiating $${{amount.toFixed(2)}} ACH pull into Moov wallet...`;
      try {{
        const res = await fetch('/v1/moov/fund', {{
          method: 'POST',
          headers: {{ 'Content-Type': 'application/json', ...(apiKey ? {{ 'X-API-Key': apiKey }} : {{}}) }},
          body: JSON.stringify({{ job_id: jobId, amount, pool_id: poolId, description }})
        }});
        const d = await res.json();
        log.textContent = JSON.stringify({{ http_status: res.status, ...d }}, null, 2);
        refreshMoovBalance();
      }} catch (e) {{
        log.textContent = `Error: ${{e.message}}`;
      }}
    }}
    
    async function executeNativeLedgerSourcePayout() {{
      const log = document.getElementById('moov-payout-log');
      const poolId = document.getElementById('moov-pool-id').value.trim() || 'pool_01';
      const jobId = document.getElementById('moov-job-id').value.trim() || (crypto.randomUUID ? crypto.randomUUID() : 'jit_' + Date.now());
      const amount = parseFloat(document.getElementById('moov-amount').value);
      const description = document.getElementById('moov-desc').value.trim() || 'Native Ledger JIT Source Payout';
      const keyInput = document.querySelector('input[type="password"], input[id*="key" i]');
      const apiKey = (keyInput && keyInput.value.trim()) || localStorage.getItem('blaze_api_key') || '';
      log.textContent = `Authorizing $${{amount.toFixed(2)}} from native_ledger (${{poolId}}) -> JIT Leg 1 Pull...`;
      try {{
        const res = await fetch('/v1/native-ledger/source-payout', {{
          method: 'POST',
          headers: {{ 'Content-Type': 'application/json', ...(apiKey ? {{ 'X-API-Key': apiKey }} : {{}}) }},
          body: JSON.stringify({{ job_id: jobId, amount, pool_id: poolId, description }})
        }});
        const d = await res.json();
        log.textContent = JSON.stringify({{ http_status: res.status, ...d }}, null, 2);
        refreshMoovBalance();
      }} catch (e) {{
        log.textContent = `Error: ${{e.message}}`;
      }}
    }}
    async function executeMoovPayout() {{
      const log = document.getElementById('moov-payout-log');
      const poolId = document.getElementById('moov-pool-id').value.trim() || 'pool_01';
      const jobId = document.getElementById('moov-job-id').value.trim() || (crypto.randomUUID ? crypto.randomUUID() : 'moov_' + Date.now());
      const amount = parseFloat(document.getElementById('moov-amount').value);
      const description = document.getElementById('moov-desc').value.trim();
      const keyInput = document.querySelector('input[type="password"], input[id*="key" i]');
      const apiKey = (keyInput && keyInput.value.trim()) || localStorage.getItem('blaze_api_key') || '';
      log.textContent = `Submitting $${{amount.toFixed(2)}} payout...`;
      try {{
        const res = await fetch('/v1/moov/payout', {{
          method: 'POST',
          headers: {{ 'Content-Type': 'application/json', ...(apiKey ? {{ 'X-API-Key': apiKey }} : {{}}) }},
          body: JSON.stringify({{ job_id: jobId, amount, pool_id: poolId, description }})
        }});
        const d = await res.json();
        log.textContent = JSON.stringify({{ http_status: res.status, ...d }}, null, 2);
        refreshMoovBalance();
      }} catch (e) {{
        log.textContent = `Error: ${{e.message}}`;
      }}
    }}
  </script>
</body>
</html>"""


# --- MOOV LEDGER-SOURCED PAYOUT & WEBHOOK ROUTES ---
import traceback
from pydantic import BaseModel, Field
import moov_service
from db import get_db_connection, q

class MoovPayoutRequest(BaseModel):
    job_id: str = Field(..., min_length=1)
    amount: float = Field(..., gt=0)
    pool_id: str = "pool_01"
    description: str = "Blaze Pool 01 Moov Payout"

@app.get("/v1/moov/balance")
async def moov_live_balance(pool_id: str = "pool_01"):
    try:
        wallet = moov_service.get_moov_wallet_balance(pool_id)
        # TWEAK (Bless, 2027-01-02): include which Moov account this service is
        # bound to, so the ledger -> Moov path is verifiable at a glance.
        status = moov_service.account_status(pool_id)
        return {"pool_id": pool_id, "moov_wallet": wallet, "moov_account": status.get("account"), "moov_account_id": status.get("account_id")}
    except Exception as e:
        raise HTTPException(status_code=502, detail=str(e))

@app.get("/v1/moov/payment-methods")
async def moov_payment_methods(pool_id: str = "pool_01", x_api_key: str | None = Header(default=None)):
    # TWEAK (Bless, 2027-01-02): key-gated PM listing to diagnose fund/payout
    # binding (which payment methods exist on the bound Moov account).
    expected_key = os.getenv("BLAZE_API_KEY")
    if expected_key and x_api_key != expected_key:
        raise HTTPException(status_code=401, detail="Invalid or missing X-API-Key")
    return moov_service.list_payment_methods(pool_id)

@app.get("/v1/moov/webhooks")
async def moov_webhooks(pool_id: str = "pool_01", x_api_key: str | None = Header(default=None)):
    # TWEAK (Bless, 2027-01-02): key-gated webhook subscription listing (safe fields only).
    expected_key = os.getenv("BLAZE_API_KEY")
    if expected_key and x_api_key != expected_key:
        raise HTTPException(status_code=401, detail="Invalid or missing X-API-Key")
    return moov_service.list_webhooks(pool_id)

@app.get("/v1/moov/transfers")
async def moov_transfers(pool_id: str = "pool_01", payment_link_code: str | None = None, x_api_key: str | None = Header(default=None)):
    # TWEAK (Bless, 2027-01-02): key-gated transfer listing for settlement checks.
    expected_key = os.getenv("BLAZE_API_KEY")
    if expected_key and x_api_key != expected_key:
        raise HTTPException(status_code=401, detail="Invalid or missing X-API-Key")
    return moov_service.list_transfers(pool_id, payment_link_code)

@app.post("/v1/moov/payout")
async def create_moov_ledger_payout(req: MoovPayoutRequest, request: Request):
    try:
        expected_key = os.getenv("BLAZE_API_KEY")
        if not expected_key and os.getenv("BLAZE_ENV", "production").lower() == "production":
            raise HTTPException(status_code=401, detail="BLAZE_API_KEY is not configured; refusing unauthenticated request.")
        if expected_key and request.headers.get("X-API-Key") != expected_key:
            raise HTTPException(status_code=401, detail="Invalid or missing X-API-Key")

        max_payout = float(os.getenv("MAX_SINGLE_PAYOUT_USD", "1000.00"))
        if req.amount > max_payout:
            raise HTTPException(status_code=400, detail=f"Exceeds MAX_SINGLE_PAYOUT_USD (${max_payout:,.2f})")

        amount_cents = int(round(req.amount * 100))

        with get_db_connection() as _init_conn:
            _ic = _init_conn.cursor()
            _ic.execute("""
                CREATE TABLE IF NOT EXISTS native_ledger (
                    account_id TEXT PRIMARY KEY,
                    balance REAL NOT NULL DEFAULT 0,
                    updated_at TEXT
                )
            """)
            _ic.execute("""
                CREATE TABLE IF NOT EXISTS track_ledger (
                    job_id TEXT PRIMARY KEY,
                    source_pool TEXT NOT NULL,
                    target_dda TEXT NOT NULL,
                    amount_cents BIGINT NOT NULL,
                    state TEXT NOT NULL,
                    jpm_end_to_end_id TEXT,
                    audit_hash TEXT NOT NULL,
                    error_detail TEXT,
                    updated_at TEXT NOT NULL,
                    bank_tx_id TEXT,
                    destination_acct_id TEXT
                )
            """)
            _ic.execute(q("INSERT INTO native_ledger (account_id, balance, updated_at) VALUES (?, ?, CURRENT_TIMESTAMP) ON CONFLICT (account_id) DO NOTHING"), ("pool_01", 100000.0))
            _init_conn.commit()
        # TWEAK (Bless, 2027-01-02): idempotent replay - if this job_id is already
        # recorded, return the recorded job instead of debiting/firing again or
        # failing with HTTP 500 on the track_ledger primary key.
        _existing = _existing_job(req.job_id)
        if _existing:
            return {
                "status": "ALREADY_RECORDED",
                "idempotent_replay": True,
                "job_id": req.job_id,
                "state": _existing["state"],
                "amount_cents": _existing["amount_cents"],
                "transfer_id": _existing["bank_tx_id"],
            }


        with get_db_connection() as conn:
            cur = conn.cursor()
            cur.execute(q("SELECT balance FROM native_ledger WHERE account_id = ?"), (req.pool_id,))
            row = cur.fetchone()
            if not row or float(row[0]) < req.amount:
                raise HTTPException(status_code=400, detail="Insufficient balance in native_ledger")

            cur.execute(
                q("UPDATE native_ledger SET balance = balance - ?, updated_at = CURRENT_TIMESTAMP WHERE account_id = ?"),
                (req.amount, req.pool_id),
            )
            audit_hash = hashlib.sha256(f"{req.job_id}|{req.pool_id}|{amount_cents}".encode()).hexdigest()
            cur.execute(
                q(
                    """
                    INSERT INTO track_ledger (job_id, source_pool, target_dda, amount_cents, state, jpm_end_to_end_id, audit_hash, updated_at)
                    VALUES (?, ?, 'moov_linked_bank', ?, 'SUBMITTED_MOOV', ?, ?, CURRENT_TIMESTAMP)
                    """
                ),
                (req.job_id, req.pool_id, amount_cents, req.job_id, audit_hash),
            )
            conn.commit()

        try:
            transfer = moov_service.execute_moov_payout(
                amount_cents=amount_cents,
                idempotency_key=req.job_id,
                pool_id=req.pool_id,
                description=req.description,
            )
            transfer_id = transfer.get("transferID")
            with get_db_connection() as conn:
                cur = conn.cursor()
                cur.execute(
                    q("UPDATE track_ledger SET state = 'MOOV_PENDING', bank_tx_id = ?, updated_at = CURRENT_TIMESTAMP WHERE job_id = ?"),
                    (transfer_id, req.job_id),
                )
                conn.commit()
            return {"status": "SUBMITTED", "job_id": req.job_id, "transfer_id": transfer_id, "moov": transfer}
        except Exception as e:
            with get_db_connection() as conn:
                cur = conn.cursor()
                cur.execute(
                    q("UPDATE native_ledger SET balance = balance + ?, updated_at = CURRENT_TIMESTAMP WHERE account_id = ?"),
                    (req.amount, req.pool_id),
                )
                cur.execute(
                    q("UPDATE track_ledger SET state = 'FAILED_ROLLED_BACK', error_detail = ?, updated_at = CURRENT_TIMESTAMP WHERE job_id = ?"),
                    (str(e)[:250], req.job_id),
                )
                conn.commit()
            raise HTTPException(status_code=502, detail=f"Moov payout failed and rolled back: {e}")
    except HTTPException:
        raise
    except Exception as top_err:
        raise HTTPException(status_code=500, detail=f"Unhandled error: {top_err} | {traceback.format_exc().splitlines()[-2:]}")


@app.post("/v1/moov/fund")
async def fund_moov_ledger_wallet(req: MoovPayoutRequest, request: Request):
    try:
        expected_key = os.getenv("BLAZE_API_KEY")
        if not expected_key and os.getenv("BLAZE_ENV", "production").lower() == "production":
            raise HTTPException(status_code=401, detail="BLAZE_API_KEY is not configured; refusing unauthenticated request.")
        if expected_key and request.headers.get("X-API-Key") != expected_key:
            raise HTTPException(status_code=401, detail="Invalid or missing X-API-Key")

        amount_cents = int(round(req.amount * 100))
        with get_db_connection() as _init_conn:
            _ic = _init_conn.cursor()
            _ic.execute("""
                CREATE TABLE IF NOT EXISTS native_ledger (
                    account_id TEXT PRIMARY KEY,
                    balance REAL NOT NULL DEFAULT 0,
                    updated_at TEXT
                )
            """)
            _ic.execute("""
                CREATE TABLE IF NOT EXISTS track_ledger (
                    job_id TEXT PRIMARY KEY,
                    source_pool TEXT NOT NULL,
                    target_dda TEXT NOT NULL,
                    amount_cents BIGINT NOT NULL,
                    state TEXT NOT NULL,
                    jpm_end_to_end_id TEXT,
                    audit_hash TEXT NOT NULL,
                    error_detail TEXT,
                    updated_at TEXT NOT NULL,
                    bank_tx_id TEXT,
                    destination_acct_id TEXT
                )
            """)
            _init_conn.commit()


        # TWEAK (Bless, 2027-01-02): idempotent replay - if this job_id is already
        # recorded, return the recorded job instead of debiting/firing again or
        # failing with HTTP 500 on the track_ledger primary key.
        _existing = _existing_job(req.job_id)
        if _existing:
            return {
                "status": "ALREADY_RECORDED",
                "idempotent_replay": True,
                "job_id": req.job_id,
                "state": _existing["state"],
                "amount_cents": _existing["amount_cents"],
                "transfer_id": _existing["bank_tx_id"],
            }

        transfer = moov_service.fund_moov_wallet(
            amount_cents=amount_cents,
            idempotency_key=req.job_id,
            pool_id=req.pool_id,
            description=req.description or "Blaze Pool 01 Wallet Funding",
        )
        transfer_id = transfer.get("transferID")
        audit_hash = hashlib.sha256(f"FUND|{req.job_id}|{req.pool_id}|{amount_cents}".encode()).hexdigest()

        with get_db_connection() as conn:
            cur = conn.cursor()
            cur.execute(
                q(
                    """
                    INSERT INTO track_ledger (job_id, source_pool, target_dda, amount_cents, state, jpm_end_to_end_id, audit_hash, bank_tx_id, updated_at)
                    VALUES (?, ?, 'moov_wallet_in', ?, 'FUNDING_PENDING', ?, ?, ?, CURRENT_TIMESTAMP)
                    """
                ),
                (req.job_id, req.pool_id, amount_cents, req.job_id, audit_hash, transfer_id),
            )
            conn.commit()

        return {"status": "FUNDING_SUBMITTED", "job_id": req.job_id, "transfer_id": transfer_id, "moov": transfer}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"Moov wallet funding failed: {e}")


@app.post("/v1/moov/payment-link")
async def create_moov_wallet_payment_link(req: MoovPayoutRequest, request: Request):
    try:
        expected_key = os.getenv("BLAZE_API_KEY")
        if not expected_key and os.getenv("BLAZE_ENV", "production").lower() == "production":
            raise HTTPException(status_code=401, detail="BLAZE_API_KEY is not configured; refusing unauthenticated request.")
        if expected_key and request.headers.get("X-API-Key") != expected_key:
            raise HTTPException(status_code=401, detail="Invalid or missing X-API-Key")

        amount_cents = int(round(req.amount * 100))
        link_data = moov_service.create_moov_payment_link(
            amount_cents=amount_cents,
            pool_id=req.pool_id,
            title=req.description or "Blaze Pool 01 Wallet Top-Up",
            description=f"Job {req.job_id} - Card funding into {req.pool_id}",
        )
        return {
            "status": "LINK_CREATED",
            "job_id": req.job_id,
            "payment_link_url": link_data.get("link"),
            "payment_link_code": link_data.get("code"),
            "moov": link_data,
        }
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"Moov payment link failed: {e}")


@app.post("/v1/native-ledger/source-payout")
async def native_ledger_as_source_payout(req: MoovPayoutRequest, request: Request):
    """
    Uses native_ledger (pool_01) as the master source of funds:
    Leg 1: Debits native_ledger & pulls exact amount from external bank into Moov wallet.
    Leg 2: Automatically pushes from Moov wallet to final bank when Leg 1 webhook settles.
    """
    try:
        expected_key = os.getenv("BLAZE_API_KEY")
        if not expected_key and os.getenv("BLAZE_ENV", "production").lower() == "production":
            raise HTTPException(status_code=401, detail="BLAZE_API_KEY is not configured; refusing unauthenticated request.")
        if expected_key and request.headers.get("X-API-Key") != expected_key:
            raise HTTPException(status_code=401, detail="Invalid or missing X-API-Key")

        max_payout = float(os.getenv("MAX_SINGLE_PAYOUT_USD", "1000.00"))
        if req.amount > max_payout:
            raise HTTPException(status_code=400, detail=f"Exceeds MAX_SINGLE_PAYOUT_USD (${max_payout:,.2f})")

        amount_cents = int(round(req.amount * 100))


        # TWEAK (Bless, 2027-01-02): idempotent replay - if this job_id is already
        # recorded, return the recorded job instead of debiting/firing again or
        # failing with HTTP 500 on the track_ledger primary key.
        _existing = _existing_job(req.job_id)
        if _existing:
            return {
                "status": "ALREADY_RECORDED",
                "idempotent_replay": True,
                "job_id": req.job_id,
                "state": _existing["state"],
                "amount_cents": _existing["amount_cents"],
                "transfer_id": _existing["bank_tx_id"],
            }

        # 1. Authorize & reserve funds directly against native_ledger
        with get_db_connection() as conn:
            cur = conn.cursor()
            cur.execute(q("SELECT balance FROM native_ledger WHERE account_id = ?"), (req.pool_id,))
            row = cur.fetchone()
            if not row or float(row[0]) < req.amount:
                raise HTTPException(status_code=400, detail="Insufficient balance in native_ledger")

            cur.execute(
                q("UPDATE native_ledger SET balance = balance - ?, updated_at = CURRENT_TIMESTAMP WHERE account_id = ?"),
                (req.amount, req.pool_id),
            )
            audit_hash = hashlib.sha256(f"JIT|{req.job_id}|{req.pool_id}|{amount_cents}".encode()).hexdigest()
            cur.execute(
                q(
                    """
                    INSERT INTO track_ledger (job_id, source_pool, target_dda, amount_cents, state, jpm_end_to_end_id, audit_hash, updated_at)
                    VALUES (?, ?, 'jit_pull_to_push', ?, 'JIT_LEG1_PULLING', ?, ?, CURRENT_TIMESTAMP)
                    """
                ),
                (req.job_id, req.pool_id, amount_cents, req.job_id, audit_hash),
            )
            conn.commit()

        # 2. Fire Leg 1: Pull exact amount from external bank into Moov wallet
        try:
            leg1 = moov_service.fund_moov_wallet(
                amount_cents=amount_cents,
                idempotency_key=f"{req.job_id}-leg1",
                pool_id=req.pool_id,
                description=f"JIT Leg 1 Pull for {req.job_id}",
            )
            leg1_tx_id = leg1.get("transferID")
            with get_db_connection() as conn:
                cur = conn.cursor()
                cur.execute(
                    q("UPDATE track_ledger SET bank_tx_id = ?, updated_at = CURRENT_TIMESTAMP WHERE job_id = ?"),
                    (leg1_tx_id, req.job_id),
                )
                conn.commit()
            return {
                "status": "JIT_LEG1_PULLING",
                "source_of_funds": f"native_ledger:{req.pool_id}",
                "job_id": req.job_id,
                "leg1_pull_transfer_id": leg1_tx_id,
                "next_step": "Webhook will automatically fire Leg 2 push once Leg 1 ACH debit settles.",
            }
        except Exception as e:
            # Roll back native_ledger if Leg 1 pull cannot start
            with get_db_connection() as conn:
                cur = conn.cursor()
                cur.execute(
                    q("UPDATE native_ledger SET balance = balance + ?, updated_at = CURRENT_TIMESTAMP WHERE account_id = ?"),
                    (req.amount, req.pool_id),
                )
                cur.execute(
                    q("UPDATE track_ledger SET state = 'FAILED_ROLLED_BACK', error_detail = ?, updated_at = CURRENT_TIMESTAMP WHERE job_id = ?"),
                    (str(e)[:250], req.job_id),
                )
                conn.commit()
            raise HTTPException(status_code=502, detail=f"JIT Leg 1 pull failed and rolled back: {e}")
    except HTTPException:
        raise
    except Exception as top_err:
        raise HTTPException(status_code=500, detail=str(top_err))

@app.post("/v1/webhooks/moov")
async def moov_webhook(request: Request):
    raw_body = await request.body()

    # 1. Verify Moov HMAC-SHA512 signature if MOOV_WEBHOOK_SECRET is set
    wh_secret = os.getenv("MOOV_WEBHOOK_SECRET", "").strip()
    if wh_secret:
        sig_header = request.headers.get("X-Signature", "")
        ts_header = request.headers.get("X-Timestamp", "")
        nonce_header = request.headers.get("X-Nonce", "")
        if not sig_header or not ts_header or not nonce_header:
            raise HTTPException(status_code=401, detail="Missing Moov webhook signature headers")
        signed_payload = f"{ts_header}|{nonce_header}|{raw_body.decode('utf-8')}".encode("utf-8")
        expected_sig = hmac.new(wh_secret.encode("utf-8"), signed_payload, hashlib.sha512).hexdigest()
        if not hmac.compare_digest(expected_sig, sig_header):
            raise HTTPException(status_code=401, detail="Invalid Moov webhook signature")

    # TWEAK (Bless, 2027-01-02): with no MOOV_WEBHOOK_SECRET configured, events
    # below are processed UNVERIFIED (legacy behavior, kept so the JIT chain keeps
    # working). Set MOOV_WEBHOOK_SECRET and MOOV_WEBHOOK_FAIL_CLOSED=true to
    # reject unverified events outright.
    if not wh_secret:
        if os.getenv("MOOV_WEBHOOK_FAIL_CLOSED", "false").lower() == "true":
            raise HTTPException(status_code=401, detail="MOOV_WEBHOOK_SECRET is not configured; refusing unverified webhook.")
        print("WARNING: processing Moov webhook WITHOUT signature verification (MOOV_WEBHOOK_SECRET unset)")

    payload = await request.json()
    event_type = payload.get("type", "")
    data = payload.get("data", {})
    transfer_id = data.get("transferID")
    status = data.get("status")

    if event_type == "transfer.updated" and transfer_id:
        with get_db_connection() as conn:
            cur = conn.cursor()
            cur.execute(
                q("SELECT job_id, source_pool, amount_cents, state FROM track_ledger WHERE bank_tx_id = ?"),
                (transfer_id,),
            )
            row = cur.fetchone()

            if row and row[3] == "JIT_LEG1_PULLING":
                job_id, source_pool, amount_cents, _ = row
                if status == "completed":
                    leg2 = moov_service.execute_moov_payout(
                        amount_cents=amount_cents,
                        idempotency_key=f"{job_id}-leg2",
                        pool_id=source_pool,
                        description=f"JIT Leg 2 Push for {job_id}",
                    )
                    cur.execute(
                        q("UPDATE track_ledger SET state = 'MOOV_PENDING', bank_tx_id = ?, updated_at = CURRENT_TIMESTAMP WHERE job_id = ?"),
                        (leg2.get("transferID"), job_id),
                    )
                elif status in ("failed", "reversed"):
                    cur.execute(
                        q("UPDATE native_ledger SET balance = balance + ?, updated_at = CURRENT_TIMESTAMP WHERE account_id = ?"),
                        (amount_cents / 100.0, source_pool),
                    )
                    cur.execute(
                        q("UPDATE track_ledger SET state = 'FAILED_ROLLED_BACK', error_detail = ?, updated_at = CURRENT_TIMESTAMP WHERE job_id = ?"),
                        (f"JIT Leg 1 failed: {status}", job_id),
                    )
                conn.commit()

            elif row and row[3] == "FUNDING_PENDING":
                job_id, source_pool, amount_cents, _ = row
                if status == "completed":
                    cur.execute(
                        q("UPDATE native_ledger SET balance = balance + ?, updated_at = CURRENT_TIMESTAMP WHERE account_id = ?"),
                        (amount_cents / 100.0, source_pool),
                    )
                    cur.execute(
                        q("UPDATE track_ledger SET state = 'FUNDED_COMPLETED', updated_at = CURRENT_TIMESTAMP WHERE job_id = ?"),
                        (job_id,),
                    )
                elif status in ("failed", "reversed"):
                    cur.execute(
                        q("UPDATE track_ledger SET state = 'FUNDING_FAILED', error_detail = ?, updated_at = CURRENT_TIMESTAMP WHERE job_id = ?"),
                        (f"Funding status: {status}", job_id),
                    )
                conn.commit()

            elif row and row[3] == "MOOV_PENDING":
                job_id, source_pool, amount_cents, _ = row
                if status == "completed":
                    cur.execute(
                        q("UPDATE track_ledger SET state = 'COMPLETED', updated_at = CURRENT_TIMESTAMP WHERE job_id = ?"),
                        (job_id,),
                    )
                elif status in ("failed", "reversed"):
                    cur.execute(
                        q("UPDATE native_ledger SET balance = balance + ?, updated_at = CURRENT_TIMESTAMP WHERE account_id = ?"),
                        (amount_cents / 100.0, source_pool),
                    )
                    cur.execute(
                        q("UPDATE track_ledger SET state = 'FAILED_ROLLED_BACK', error_detail = ?, updated_at = CURRENT_TIMESTAMP WHERE job_id = ?"),
                        (f"Moov webhook status: {status}", job_id),
                    )
                conn.commit()

            elif not row and status == "completed":
                # Auto-credit native_ledger when an inbound Payment Link settles into our Moov wallet
                dest_pm = (data.get("destination") or {}).get("paymentMethodID", "")
                wallet_pm = os.getenv("MOOV_WALLET_PM_ID", "")
                amt_obj = data.get("amount") or {}
                cents = int(amt_obj.get("value") or round(float(amt_obj.get("valueDecimal", 0)) * 100))
                if wallet_pm and dest_pm == wallet_pm and cents > 0:
                    job_id = f"moov_inbound_{transfer_id}"
                    audit_hash = hashlib.sha256(f"INBOUND|{transfer_id}|{cents}".encode()).hexdigest()
                    cur.execute(
                        q("UPDATE native_ledger SET balance = balance + ?, updated_at = CURRENT_TIMESTAMP WHERE account_id = 'pool_01'"),
                        (cents / 100.0,),
                    )
                    cur.execute(
                        q(
                            """
                            INSERT INTO track_ledger (job_id, source_pool, target_dda, amount_cents, state, jpm_end_to_end_id, audit_hash, bank_tx_id, updated_at)
                            VALUES (?, 'pool_01', 'moov_payment_link', ?, 'LINK_FUNDED', ?, ?, ?, CURRENT_TIMESTAMP)
                            ON CONFLICT (job_id) DO NOTHING
                            """
                        ),
                        (job_id, cents, transfer_id, audit_hash, transfer_id),
                    )
                    conn.commit()

                    # TWEAK (Bless, 2027-01-02, Meg directed - "klaro at direcho"):
                    # AUTO-PUSH. When a settled credit lands in the Moov wallet,
                    # immediately push the same amount out to the linked bank -
                    # no human step in between. Guarded by MOOV_AUTO_PAYOUT=true
                    # and by a deterministic job id per inbound transfer, so a
                    # redelivered webhook can never push twice. Mirrors the
                    # /v1/moov/payout ledger pattern (debit -> SUBMITTED_MOOV ->
                    # MOOV_PENDING, rollback on failure).
                    if os.getenv("MOOV_AUTO_PAYOUT", "false").lower() == "true":
                        payout_job = f"{job_id}-autopayout"
                        max_payout = float(os.getenv("MAX_SINGLE_PAYOUT_USD", "1000.00"))
                        if _existing_job(payout_job):
                            print(f"AUTO_PAYOUT: already recorded for {payout_job}, skipping")
                        elif cents / 100.0 > max_payout:
                            print(f"AUTO_PAYOUT: amount {cents / 100.0} exceeds MAX_SINGLE_PAYOUT_USD, skipping")
                        else:
                            amount_usd = cents / 100.0
                            with get_db_connection() as conn2:
                                cur2 = conn2.cursor()
                                cur2.execute(q("SELECT balance FROM native_ledger WHERE account_id = 'pool_01'"))
                                bal_row = cur2.fetchone()
                                if bal_row and float(bal_row[0]) >= amount_usd:
                                    cur2.execute(
                                        q("UPDATE native_ledger SET balance = balance - ?, updated_at = CURRENT_TIMESTAMP WHERE account_id = 'pool_01'"),
                                        (amount_usd,),
                                    )
                                    audit2 = hashlib.sha256(f"{payout_job}|pool_01|{cents}".encode()).hexdigest()
                                    cur2.execute(
                                        q(
                                            """
                                            INSERT INTO track_ledger (job_id, source_pool, target_dda, amount_cents, state, jpm_end_to_end_id, audit_hash, updated_at)
                                            VALUES (?, 'pool_01', 'moov_linked_bank', ?, 'SUBMITTED_MOOV', ?, ?, CURRENT_TIMESTAMP)
                                            """
                                        ),
                                        (payout_job, cents, payout_job, audit2),
                                    )
                                    conn2.commit()
                                    try:
                                        transfer2 = moov_service.execute_moov_payout(
                                            amount_cents=cents,
                                            idempotency_key=payout_job,
                                            pool_id="pool_01",
                                            description=f"Auto-payout of settled inbound {transfer_id}",
                                        )
                                        cur2.execute(
                                            q("UPDATE track_ledger SET state = 'MOOV_PENDING', bank_tx_id = ?, updated_at = CURRENT_TIMESTAMP WHERE job_id = ?"),
                                            (transfer2.get("transferID"), payout_job),
                                        )
                                        conn2.commit()
                                        print(f"AUTO_PAYOUT: {payout_job} submitted as Moov transfer {transfer2.get('transferID')}")
                                    except Exception as auto_err:  # noqa: BLE001
                                        cur2.execute(
                                            q("UPDATE native_ledger SET balance = balance + ?, updated_at = CURRENT_TIMESTAMP WHERE account_id = 'pool_01'"),
                                            (amount_usd,),
                                        )
                                        cur2.execute(
                                            q("UPDATE track_ledger SET state = 'FAILED_ROLLED_BACK', error_detail = ?, updated_at = CURRENT_TIMESTAMP WHERE job_id = ?"),
                                            (str(auto_err)[:250], payout_job),
                                        )
                                        conn2.commit()
                                        print(f"AUTO_PAYOUT: {payout_job} failed and rolled back: {auto_err}")
                                else:
                                    print(f"AUTO_PAYOUT: native_ledger balance insufficient for {payout_job}, skipping")

    return {"received": True}


# --- HYPERSWITCH CARD PAYMENT ROUTES ---
# Hyperswitch (juspay/hyperswitch) is the card-routing source for Blaze.
# It runs as its own service; these routes are a thin, key-gated client.
# The integration is flag-off by default (HYPERSWITCH_ENABLED): while the
# flag is off, payment routes return 503 and no card traffic moves.
# Moov, Plaid, JPM and the native ledger are untouched by this section.

import hyperswitch_service


class HyperswitchPaymentRequest(BaseModel):
    payment_id: str | None = Field(default=None, max_length=128)
    amount_cents: int = Field(gt=0, le=100_000_000)
    currency: str = Field(default="USD", min_length=3, max_length=3)
    description: str | None = Field(default=None, max_length=255)
    return_url: str | None = Field(default=None, max_length=1024)
    customer_id: str | None = Field(default=None, max_length=128)
    confirm: bool = False
    payment_method: str | None = Field(default=None, max_length=64)
    payment_method_data: dict | None = None
    metadata: dict | None = None


class HyperswitchRefundRequest(BaseModel):
    payment_id: str = Field(min_length=1, max_length=128)
    amount_cents: int | None = Field(default=None, gt=0, le=100_000_000)
    refund_id: str | None = Field(default=None, max_length=128)
    metadata: dict | None = None


def _hyperswitch_http_error(exc: hyperswitch_service.HyperswitchServiceError) -> HTTPException:
    return HTTPException(
        status_code=exc.status, detail={"code": exc.code, "message": exc.message}
    )


@app.get("/v1/hyperswitch/health")
async def hyperswitch_health(x_api_key: str | None = Header(default=None)):
    require_api_key(x_api_key)
    return hyperswitch_service.healthcheck()


@app.post("/v1/hyperswitch/payments")
async def create_hyperswitch_payment(
    payload: HyperswitchPaymentRequest, x_api_key: str | None = Header(default=None)
):
    require_api_key(x_api_key)
    try:
        return hyperswitch_service.create_payment(
            amount_cents=payload.amount_cents,
            currency=payload.currency,
            payment_id=payload.payment_id,
            description=payload.description,
            return_url=payload.return_url,
            customer_id=payload.customer_id,
            confirm=payload.confirm,
            payment_method=payload.payment_method,
            payment_method_data=payload.payment_method_data,
            metadata=payload.metadata,
        )
    except hyperswitch_service.HyperswitchServiceError as exc:
        raise _hyperswitch_http_error(exc)


@app.get("/v1/hyperswitch/payments/{payment_id}")
async def get_hyperswitch_payment(
    payment_id: str, x_api_key: str | None = Header(default=None)
):
    require_api_key(x_api_key)
    try:
        return hyperswitch_service.get_payment(payment_id)
    except hyperswitch_service.HyperswitchServiceError as exc:
        raise _hyperswitch_http_error(exc)


@app.post("/v1/hyperswitch/refunds")
async def create_hyperswitch_refund(
    payload: HyperswitchRefundRequest, x_api_key: str | None = Header(default=None)
):
    require_api_key(x_api_key)
    try:
        return hyperswitch_service.create_refund(
            payment_id=payload.payment_id,
            amount_cents=payload.amount_cents,
            refund_id=payload.refund_id,
            metadata=payload.metadata,
        )
    except hyperswitch_service.HyperswitchServiceError as exc:
        raise _hyperswitch_http_error(exc)
