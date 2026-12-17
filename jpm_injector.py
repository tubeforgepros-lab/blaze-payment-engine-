import os, hashlib, requests
from datetime import datetime, timezone
from db import get_db_connection, is_postgres, q

MAX_SINGLE_INJECTION_USD = float(os.getenv("MAX_SINGLE_PAYOUT_USD", "1000.00"))
JPM_PAYMENTS_URL = os.getenv("JPM_PAYMENTS_URL", "https://jpmorgan.com")
JPM_TOKEN_URL = os.getenv("JPM_TOKEN_URL", "https://jpmorgan.com")
JPM_CLIENT_ID = os.getenv("JPM_CLIENT_ID", "")
JPM_CLIENT_SECRET = os.getenv("JPM_CLIENT_SECRET", "")
JPM_CERT_PATH = os.getenv("JPM_CERT_PATH", "")
JPM_KEY_PATH = os.getenv("JPM_KEY_PATH", "")

def init_native_db():
    now = datetime.now(timezone.utc).isoformat()
    with get_db_connection() as conn:
        cur = conn.cursor()
        if not is_postgres():
            cur.execute("PRAGMA journal_mode=WAL;")
            cur.execute("BEGIN IMMEDIATE;")
        cur.execute("CREATE TABLE IF NOT EXISTS native_ledger (account_id TEXT PRIMARY KEY, account_type TEXT NOT NULL, balance_cents BIGINT NOT NULL, updated_at TEXT NOT NULL)")
        cur.execute("CREATE TABLE IF NOT EXISTS track_ledger (job_id TEXT PRIMARY KEY, source_pool TEXT NOT NULL, target_dda TEXT NOT NULL, amount_cents BIGINT NOT NULL, state TEXT NOT NULL, jpm_end_to_end_id TEXT, audit_hash TEXT NOT NULL, error_detail TEXT, updated_at TEXT NOT NULL)")
        cur.execute("CREATE TABLE IF NOT EXISTS reconciliation_audits (audit_id TEXT PRIMARY KEY, local_total_cents BIGINT NOT NULL, jpm_core_cents BIGINT NOT NULL, drift_cents BIGINT NOT NULL, status TEXT NOT NULL, checked_at TEXT NOT NULL)")
        if is_postgres():
            cur.execute("INSERT INTO native_ledger VALUES ('pool_01', 'OPERATIONAL_POOL', 10000000, %s) ON CONFLICT (account_id) DO NOTHING", (now,))
            cur.execute("INSERT INTO native_ledger VALUES ('jpm_outbound_clearing', 'CLEARING', 0, %s) ON CONFLICT (account_id) DO NOTHING", (now,))
            conn.commit()
        else:
            cur.execute("INSERT OR IGNORE INTO native_ledger VALUES ('pool_01', 'OPERATIONAL_POOL', 10000000, ?)", (now,))
            cur.execute("INSERT OR IGNORE INTO native_ledger VALUES ('jpm_outbound_clearing', 'CLEARING', 0, ?)", (now,))
            cur.execute("COMMIT;")

def compute_audit_hash(job_id: str, state: str, amount_cents: int, timestamp: str) -> str:
    return hashlib.sha256(f"{job_id}|{state}|{amount_cents}|{timestamp}".encode("utf-8")).hexdigest()

def _get_jpm_oauth_token() -> str:
    if not JPM_CERT_PATH or not JPM_KEY_PATH:
        return "sandbox_mock_jpm_token"
    resp = requests.post(JPM_TOKEN_URL, data={"grant_type": "client_credentials", "scope": "jpm:payments:write"}, auth=(JPM_CLIENT_ID, JPM_CLIENT_SECRET), cert=(JPM_CERT_PATH, JPM_KEY_PATH), timeout=10)
    resp.raise_for_status()
    return resp.json()["access_token"]

def _dispatch_to_jpm_core(job_id: str, amount_usd: float, source_va: str, target_chase_dda: str) -> dict:
    token = _get_jpm_oauth_token()
    if token == "sandbox_mock_jpm_token":
        return {"status": "POSTED_ON_US", "endToEndId": job_id, "jpmReference": f"JPM-CORE-{job_id[:8].upper()}"}
    payload = {"endToEndId": job_id, "paymentType": "BOOK", "debtorAccount": {"accountNumber": source_va, "currency": "USD"}, "creditorAccount": {"accountNumber": target_chase_dda, "currency": "USD"}, "instructedAmount": {"amount": f"{amount_usd:.2f}", "currency": "USD"}, "remittanceInformation": "TUBEFORGE NATIVE SELF DEPOSIT"}
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json", "Idempotency-Key": job_id}
    resp = requests.post(JPM_PAYMENTS_URL, json=payload, headers=headers, cert=(JPM_CERT_PATH, JPM_KEY_PATH), timeout=15)
    resp.raise_for_status()
    return resp.json()

def execute_native_self_deposit(job_id: str, amount_usd: float, source_va: str, target_chase_dda: str) -> dict:
    if amount_usd <= 0 or amount_usd > MAX_SINGLE_INJECTION_USD:
        raise ValueError(f"Circuit breaker blocked ${amount_usd:.2f} (Limit: ${MAX_SINGLE_INJECTION_USD:.2f})")
    amount_cents = int(round(amount_usd * 100))
    now = datetime.now(timezone.utc).isoformat()
    with get_db_connection() as conn:
        cur = conn.cursor()
        try:
            if not is_postgres(): cur.execute("BEGIN IMMEDIATE;")
            cur.execute(q("SELECT * FROM track_ledger WHERE job_id = ?"), (job_id,))
            existing = cur.fetchone()
            if existing:
                conn.commit() if is_postgres() else cur.execute("COMMIT;")
                return {"status": "IDEMPOTENT_REPLAY", "job_id": job_id, "state": existing["state"]}
            lock_sql = "SELECT balance_cents FROM native_ledger WHERE account_id = 'pool_01' FOR UPDATE" if is_postgres() else "SELECT balance_cents FROM native_ledger WHERE account_id = 'pool_01'"
            cur.execute(lock_sql)
            pool = cur.fetchone()
            if not pool or int(pool["balance_cents"]) < amount_cents:
                conn.rollback() if is_postgres() else cur.execute("ROLLBACK;")
                raise RuntimeError("Insufficient funds in native_ledger pool_01")
            cur.execute(q("UPDATE native_ledger SET balance_cents = balance_cents - ?, updated_at = ? WHERE account_id = 'pool_01'"), (amount_cents, now))
            cur.execute(q("UPDATE native_ledger SET balance_cents = balance_cents + ?, updated_at = ? WHERE account_id = 'jpm_outbound_clearing'"), (amount_cents, now))
            init_hash = compute_audit_hash(job_id, "PENDING_JPM_DISPATCH", amount_cents, now)
            cur.execute(q("INSERT INTO track_ledger VALUES (?, 'pool_01', ?, ?, 'PENDING_JPM_DISPATCH', NULL, ?, NULL, ?)"), (job_id, target_chase_dda, amount_cents, init_hash, now))
            conn.commit() if is_postgres() else cur.execute("COMMIT;")
        except Exception:
            if is_postgres(): conn.rollback()
            elif conn.in_transaction: cur.execute("ROLLBACK;")
            raise
    try:
        jpm_response = _dispatch_to_jpm_core(job_id, amount_usd, source_va, target_chase_dda)
        settled_at = datetime.now(timezone.utc).isoformat()
        settled_hash = compute_audit_hash(job_id, "SETTLED_NATIVE", amount_cents, settled_at)
        with get_db_connection() as conn:
            cur = conn.cursor()
            if not is_postgres(): cur.execute("BEGIN IMMEDIATE;")
            cur.execute(q("UPDATE native_ledger SET balance_cents = balance_cents - ?, updated_at = ? WHERE account_id = 'jpm_outbound_clearing'"), (amount_cents, settled_at))
            cur.execute(q("UPDATE track_ledger SET state = 'SETTLED_NATIVE', jpm_end_to_end_id = ?, audit_hash = ?, updated_at = ? WHERE job_id = ?"), (jpm_response.get("jpmReference", job_id), settled_hash, settled_at, job_id))
            conn.commit() if is_postgres() else cur.execute("COMMIT;")
        return {"status": "SETTLED_NATIVE", "backend": "postgres" if is_postgres() else "sqlite", "job_id": job_id, "jpm_reference": jpm_response.get("jpmReference"), "audit_hash": settled_hash}
    except Exception as dispatch_err:
        failed_at = datetime.now(timezone.utc).isoformat()
        rollback_hash = compute_audit_hash(job_id, "FAILED_ROLLED_BACK", amount_cents, failed_at)
        with get_db_connection() as conn:
            cur = conn.cursor()
            if not is_postgres(): cur.execute("BEGIN IMMEDIATE;")
            cur.execute(q("UPDATE native_ledger SET balance_cents = balance_cents - ?, updated_at = ? WHERE account_id = 'jpm_outbound_clearing'"), (amount_cents, failed_at))
            cur.execute(q("UPDATE native_ledger SET balance_cents = balance_cents + ?, updated_at = ? WHERE account_id = 'pool_01'"), (amount_cents, failed_at))
            cur.execute(q("UPDATE track_ledger SET state = 'FAILED_ROLLED_BACK', audit_hash = ?, error_detail = ?, updated_at = ? WHERE job_id = ?"), (rollback_hash, str(dispatch_err)[:250], failed_at, job_id))
            conn.commit() if is_postgres() else cur.execute("COMMIT;")
        return {"status": "FAILED_ROLLED_BACK", "backend": "postgres" if is_postgres() else "sqlite", "job_id": job_id, "reason": str(dispatch_err)}
