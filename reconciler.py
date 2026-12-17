import os, hmac, json, uuid, hashlib, requests
from datetime import datetime, timezone
from db import get_db_connection, is_postgres, q
from jpm_injector import JPM_CERT_PATH, JPM_KEY_PATH, _get_jpm_oauth_token, compute_audit_hash

JPM_WEBHOOK_SECRET = os.getenv("JPM_WEBHOOK_SECRET", "").encode("utf-8")
JPM_BALANCES_URL = os.getenv("JPM_BALANCES_URL", "https://jpmorgan.com")

def verify_jpm_webhook(raw_body: bytes, signature_header: str) -> dict:
    if JPM_WEBHOOK_SECRET:
        expected = hmac.new(JPM_WEBHOOK_SECRET, raw_body, hashlib.sha256).hexdigest()
        if not hmac.compare_digest(expected, signature_header or ""):
            raise PermissionError("Invalid J.P. Morgan HMAC signature")
    event = json.loads(raw_body.decode("utf-8"))
    job_id = event.get("endToEndId")
    event_status = event.get("status", "").upper()
    now = datetime.now(timezone.utc).isoformat()
    with get_db_connection() as conn:
        cur = conn.cursor()
        cur.execute(q("SELECT * FROM track_ledger WHERE job_id = ?"), (job_id,))
        row = cur.fetchone()
        if not row:
            return {"status": "IGNORED_UNKNOWN_JOB", "job_id": job_id}
        if event_status in ("REJECTED", "RETURNED") and row["state"] == "SETTLED_NATIVE":
            amount_cents = int(row["amount_cents"])
            rev_hash = compute_audit_hash(job_id, "WEBHOOK_REVERSED", amount_cents, now)
            if not is_postgres(): cur.execute("BEGIN IMMEDIATE;")
            cur.execute(q("UPDATE native_ledger SET balance_cents = balance_cents + ?, updated_at = ? WHERE account_id = 'pool_01'"), (amount_cents, now))
            cur.execute(q("UPDATE track_ledger SET state = 'WEBHOOK_REVERSED', audit_hash = ?, updated_at = ? WHERE job_id = ?"), (rev_hash, now, job_id))
            conn.commit() if is_postgres() else cur.execute("COMMIT;")
            return {"status": "WEBHOOK_REVERSED", "job_id": job_id}
    return {"status": "ACKNOWLEDGED", "job_id": job_id}

def run_truth_reconciliation(jpm_account_id: str) -> dict:
    now = datetime.now(timezone.utc).isoformat()
    audit_id = f"aud_{uuid.uuid4().hex[:12]}"
    with get_db_connection() as conn:
        cur = conn.cursor()
        cur.execute("SELECT COALESCE(SUM(balance_cents), 0) AS total FROM native_ledger")
        local_total_cents = int(cur.fetchone()["total"])
        token = _get_jpm_oauth_token()
        if token == "sandbox_mock_jpm_token":
            jpm_core_cents = local_total_cents
        else:
            resp = requests.post(JPM_BALANCES_URL, json={"accountList": [{"accountId": jpm_account_id}]}, headers={"Authorization": f"Bearer {token}"}, cert=(JPM_CERT_PATH, JPM_KEY_PATH), timeout=10)
            resp.raise_for_status()
            bal_str = resp.json()["accountList"][0]["balanceList"][0]["amount"]
            jpm_core_cents = int(round(float(bal_str) * 100))
        drift_cents = local_total_cents - jpm_core_cents
        status = "BALANCED" if drift_cents == 0 else "DRIFT_DETECTED"
        if not is_postgres(): cur.execute("BEGIN IMMEDIATE;")
        cur.execute(q("INSERT INTO reconciliation_audits VALUES (?, ?, ?, ?, ?, ?)"), (audit_id, local_total_cents, jpm_core_cents, drift_cents, status, now))
        conn.commit() if is_postgres() else cur.execute("COMMIT;")
    return {"audit_id": audit_id, "status": status, "local_total_usd": local_total_cents / 100.0, "jpm_core_usd": jpm_core_cents / 100.0, "drift_usd": drift_cents / 100.0, "checked_at": now}
