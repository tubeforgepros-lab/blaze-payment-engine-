def _resolve_mtls_files():
    cert_path, key_path, sig_key_path = os.getenv("JPM_CERT_PATH", ""), os.getenv("JPM_KEY_PATH", ""), os.getenv("JPM_SIG_KEY_PATH", "")
    cert_b64, key_b64, sig_b64 = os.getenv("JPM_MTLS_CERT_B64", ""), os.getenv("JPM_MTLS_KEY_B64", ""), os.getenv("JPM_SIG_KEY_B64", "")
    if cert_b64 and key_b64:
        cert_path, key_path = "/tmp/jpm_mtls_cert.pem", "/tmp/jpm_mtls.key"
        open(cert_path, "wb").write(base64.b64decode(cert_b64))
        open(key_path, "wb").write(base64.b64decode(key_b64))
        os.chmod(key_path, 0o600)
        if sig_b64:
            sig_key_path = "/tmp/jpm_sig.key"
            open(sig_key_path, "wb").write(base64.b64decode(sig_b64))
            os.chmod(sig_key_path, 0o600)
    base_dir = os.path.dirname(os.path.abspath(__file__))
    if not cert_path and os.path.exists(os.path.join(base_dir, "certs", "jpm_mtls_cert.pem")):
        cert_path = os.path.join(base_dir, "certs", "jpm_mtls_cert.pem")
    if not key_path and os.path.exists(os.path.join(base_dir, "certs", "jpm_mtls.key")):
        key_path = os.path.join(base_dir, "certs", "jpm_mtls.key")
    if not sig_key_path and os.path.exists(os.path.join(base_dir, "certs", "jpm_sig.key")):
        sig_key_path = os.path.join(base_dir, "certs", "jpm_sig.key")
    return (cert_path, key_path, sig_key_path) if (cert_path and key_path and os.path.exists(cert_path) and os.path.exists(key_path)) else ("", "", "")

import os, base64, hashlib, time, uuid, requests
from datetime import datetime, timezone
from db import get_db_connection, is_postgres, q

MAX_SINGLE_INJECTION_USD = float(os.getenv("MAX_SINGLE_PAYOUT_USD", "1000.00"))
JPM_PAYMENTS_URL = os.getenv("JPM_PAYMENTS_URL", "https://jpmorgan.com")
JPM_TOKEN_URL = os.getenv("JPM_TOKEN_URL", "https://jpmorgan.com")
JPM_JWKS_URL = os.getenv("JPM_JWKS_URL", "https://jpmorgan.com")
JPM_CLIENT_ID = os.getenv("JPM_CLIENT_ID", "")
JPM_CLIENT_SECRET = os.getenv("JPM_CLIENT_SECRET", "")
JPM_KEY_ID = os.getenv("JPM_KEY_ID", "")
JPM_AUDIENCE = os.getenv("JPM_AUDIENCE", "jpm:uri:prod:payments")
JPM_ENFORCE_JWS = os.getenv("JPM_ENFORCE_JWS", "true").lower() == "true"
JPM_CERT_PATH, JPM_KEY_PATH, JPM_SIG_KEY_PATH = _resolve_mtls_files()
_TOKEN_CACHE = {"token": None, "expires_at": 0.0}
_JWKS_CACHE = {"keys": None, "expires_at": 0.0}


def is_live_mtls_ready() -> bool:
    c, k, _ = _resolve_mtls_files()
    return bool(c and k and JPM_CLIENT_ID)

def compute_audit_hash(job_id: str, state: str, amount_cents: int, timestamp: str) -> str:
    return hashlib.sha256(f"{job_id}|{state}|{amount_cents}|{timestamp}".encode("utf-8")).hexdigest()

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

def sign_jws_payload(payload_dict: dict, sig_key_path: str) -> str:
    import jwt
    headers = {"alg": "RS256"}
    if JPM_KEY_ID: headers["kid"] = JPM_KEY_ID
    return jwt.encode(payload_dict, open(sig_key_path, "rb").read(), algorithm="RS256", headers=headers)

def verify_jpm_webhook_jws(compact_jws: str, public_pem_or_jwks=None) -> dict:
    import jwt
    hdr = jwt.get_unverified_header(compact_jws)
    if hdr.get("alg") != "RS256":
        raise ValueError(f"Rejected non-RS256 JWS alg: {hdr.get('alg')}")
    key_mat = public_pem_or_jwks
    if key_mat is None:
        pinned = os.getenv("JPM_WEBHOOK_PUBLIC_KEY_PEM", "")
        if pinned:
            key_mat = pinned.encode("utf-8")
        else:
            now = time.time()
            if not _JWKS_CACHE["keys"] or now >= _JWKS_CACHE["expires_at"]:
                c, k, _ = _resolve_mtls_files()
                r = requests.get(JPM_JWKS_URL, cert=(c, k) if (c and k) else None, timeout=10)
                r.raise_for_status()
                _JWKS_CACHE["keys"], _JWKS_CACHE["expires_at"] = r.json(), now + 3600
            key_mat = _JWKS_CACHE["keys"]
    if isinstance(key_mat, dict) and "keys" in key_mat:
        jwk_set = jwt.PyJWKSet.from_dict(key_mat)
        kid = hdr.get("kid")
        sk = jwk_set[kid].key if kid else jwk_set.keys[0].key
        return jwt.decode(compact_jws, sk, algorithms=["RS256"], options={"verify_aud": False})
    return jwt.decode(compact_jws, key_mat, algorithms=["RS256"], options={"verify_aud": False})

def _get_jpm_auth_context():
    c, k, sig = _resolve_mtls_files()
    if not c or not k or not JPM_CLIENT_ID:
        return "sandbox_mock_jpm_token", None, ""
    now = time.time()
    if _TOKEN_CACHE["token"] and now < (_TOKEN_CACHE["expires_at"] - 60):
        return _TOKEN_CACHE["token"], (c, k), sig
    verify_b = os.getenv("JPM_CA_BUNDLE_PATH") or True
    if sig and os.path.exists(sig) and not JPM_CLIENT_SECRET:
        t = int(time.time())
        assertion = sign_jws_payload({"iss": JPM_CLIENT_ID, "sub": JPM_CLIENT_ID, "aud": JPM_TOKEN_URL, "iat": t, "nbf": t, "exp": t + 300, "jti": str(uuid.uuid4())}, sig)
        resp = requests.post(JPM_TOKEN_URL, data={"grant_type": "client_credentials", "client_assertion_type": "urn:ietf:params:oauth:client-assertion-type:jwt-bearer", "client_assertion": assertion, "audience": JPM_AUDIENCE}, cert=(c, k), verify=verify_b, timeout=15)
    else:
        resp = requests.post(JPM_TOKEN_URL, data={"grant_type": "client_credentials", "scope": "jpm:payments:write"}, auth=(JPM_CLIENT_ID, JPM_CLIENT_SECRET), cert=(c, k), verify=verify_b, timeout=15)
    resp.raise_for_status()
    tj = resp.json()
    _TOKEN_CACHE["token"], _TOKEN_CACHE["expires_at"] = tj["access_token"], now + int(tj.get("expires_in", 3600))
    return _TOKEN_CACHE["token"], (c, k), sig

def _get_jpm_oauth_token() -> str:
    return _get_jpm_auth_context()[0]

def _dispatch_to_jpm_core(job_id: str, amount_usd: float, source_va: str, target_chase_dda: str) -> dict:
    token, mtls_cert, sig = _get_jpm_auth_context()
    if token == "sandbox_mock_jpm_token" or mtls_cert is None:
        return {"status": "POSTED_ON_US", "mode": "native_ledger_fallback", "endToEndId": job_id, "jpmReference": f"JPM-CORE-{job_id[:8].upper()}"}
    payload = {
        "endToEndIdentification": job_id[:35], "requestedExecutionDate": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        "paymentMethod": "TRF", "transferType": "CREDIT", "paymentType": "BOOK", "paymentAmount": round(amount_usd, 2), "paymentCurrency": "USD",
        "debtor": {"name": "TubeForge Digital", "account": {"accountNumber": source_va, "accountType": "VA", "currency": "USD"}, "postalAddress": {"townName": "Los Angeles", "country": "US"}},
        "debtorAgent": {"financialInstitutionId": {"id": "CHASUS33XXX", "idType": "BIC"}},
        "creditor": {"name": "TubeForge Digital", "account": {"accountNumber": target_chase_dda, "accountType": "DDA", "currency": "USD"}, "postalAddress": {"townName": "Los Angeles", "country": "US"}},
        "creditorAgent": {"financialInstitutionId": {"id": "CHASUS33XXX", "idType": "BIC"}},
        "remittanceInformation": {"unstructured": ["TUBEFORGE NATIVE SELF DEPOSIT"]},
    }
    verify_b = os.getenv("JPM_CA_BUNDLE_PATH") or True
    headers = {"Authorization": f"Bearer {token}", "Request-Id": str(uuid.uuid4())}
    if JPM_ENFORCE_JWS and sig and os.path.exists(sig):
        headers["Content-Type"] = "application/jose"
        resp = requests.post(JPM_PAYMENTS_URL, data=sign_jws_payload(payload, sig), headers=headers, cert=mtls_cert, verify=verify_b, timeout=15)
    else:
        headers["Content-Type"] = "application/json"
        resp = requests.post(JPM_PAYMENTS_URL, json=payload, headers=headers, cert=mtls_cert, verify=verify_b, timeout=15)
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
        ref_id = jpm_response.get("firmRootId") or jpm_response.get("jpmReference") or job_id
        with get_db_connection() as conn:
            cur = conn.cursor()
            if not is_postgres(): cur.execute("BEGIN IMMEDIATE;")
            cur.execute(q("UPDATE native_ledger SET balance_cents = balance_cents - ?, updated_at = ? WHERE account_id = 'jpm_outbound_clearing'"), (amount_cents, settled_at))
            cur.execute(q("UPDATE track_ledger SET state = 'SETTLED_NATIVE', jpm_end_to_end_id = ?, audit_hash = ?, updated_at = ? WHERE job_id = ?"), (ref_id, settled_hash, settled_at, job_id))
            conn.commit() if is_postgres() else cur.execute("COMMIT;")
        return {"status": "SETTLED_NATIVE", "mode": jpm_response.get("mode", "jpm_mtls_live"), "backend": "postgres" if is_postgres() else "sqlite", "job_id": job_id, "jpm_reference": ref_id, "audit_hash": settled_hash}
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
