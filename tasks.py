import os
import sqlite3
import traceback

from celery import Celery
from dotenv import load_dotenv

import plaid_service
import plaid_transfer_service
import stripe_service

load_dotenv()

stripe_service.configure()

DB_PATH = os.getenv(
    "BLAZE_DB_PATH",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "blaze_ledgers.db"),
)

app = Celery(
    "money_engine",
    broker=os.getenv("CELERY_BROKER_URL", "redis://localhost:6379/1"),
    backend=os.getenv("CELERY_RESULT_BACKEND", "redis://localhost:6379/2"),
)

# Optional Redis lock (fast path only). Correctness does NOT depend on it:
# the UNIQUE constraint on track_ledger.job_id is the real idempotency guard.
_redis_client = None


def get_redis():
    global _redis_client
    if _redis_client is None:
        if not os.getenv("REDIS_HOST"):
            return None
        import redis

        _redis_client = redis.Redis(
            host=os.getenv("REDIS_HOST"),
            port=int(os.getenv("REDIS_PORT", "6379")),
            password=os.getenv("REDIS_PASSWORD") or None,
            db=0,
            socket_connect_timeout=2,
        )
    return _redis_client


def _connect():
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.execute("PRAGMA busy_timeout=30000;")
    return conn


def verify_external_plaid_balance(access_token: str, required_amount: float) -> tuple[bool, str]:
    """Fail-closed pre-flight balance check against Plaid."""
    if os.getenv("BLAZE_ALLOW_UNVERIFIED_PLAID", "").lower() == "true":
        print("[PLAID AUDIT] WARNING: verification bypassed (BLAZE_ALLOW_UNVERIFIED_PLAID).")
        return True, "BYPASSED"

    if not plaid_service.is_configured():
        msg = "PLAID_CLIENT_ID / PLAID_SECRET not configured"
        print(f"[PLAID AUDIT] FAIL: {msg}")
        return False, msg

    try:
        result = plaid_service.get_balances(access_token)
        available = result["available_total"]
        ok = available >= required_amount
        msg = f"available=${available:,.2f} required=${required_amount:,.2f}"
        print(f"[PLAID AUDIT] {msg} -> {'PASS' if ok else 'FAIL'}")
        return ok, ("OK" if ok else f"Insufficient Plaid balance ({msg})")
    except plaid_service.PlaidServiceError as exc:
        msg = f"{exc.code}: {exc.message}"
        print(f"[PLAID AUDIT] FAIL: {msg}")
        return False, msg
    except Exception as exc:  # noqa: BLE001
        msg = f"Plaid lookup error: {exc}"
        print(f"[PLAID AUDIT] FAIL: {msg}")
        return False, msg


def record_preflight_failure(job_id: str, amount: float, reason: str) -> None:
    conn = _connect()
    try:
        conn.execute(
            "INSERT OR IGNORE INTO track_ledger (job_id, amount, status) VALUES (?, ?, ?);",
            (job_id, amount, f"FAILED_PREFLIGHT ({reason})"),
        )
        conn.commit()
    finally:
        conn.close()


def execute_dual_ledger_commit(job_id: str, amount: float) -> str:
    """Atomically reserve funds and record the pending payout.

    Returns "OK", "DUPLICATE" or "INSUFFICIENT".
    The INSERT happens first so the PRIMARY KEY enforces idempotency even when
    Redis is unavailable.
    """
    conn = _connect()
    try:
        cursor = conn.cursor()
        cursor.execute("BEGIN IMMEDIATE;")
        try:
            cursor.execute(
                "INSERT INTO track_ledger (job_id, amount, status) "
                "VALUES (?, ?, 'PENDING_BANK_CLEARING');",
                (job_id, amount),
            )
        except sqlite3.IntegrityError:
            conn.rollback()
            print(f"[LEDGER] Duplicate job_id rejected: {job_id}")
            return "DUPLICATE"

        row = cursor.execute(
            "SELECT balance FROM native_ledger WHERE account_id = 'pool_01';"
        ).fetchone()
        if not row or row[0] < amount:
            conn.rollback()
            print("[LEDGER ERROR] Insufficient internal operational pool allocation.")
            return "INSUFFICIENT"

        cursor.execute(
            "UPDATE native_ledger SET balance = balance - ?, updated_at = CURRENT_TIMESTAMP "
            "WHERE account_id = 'pool_01';",
            (amount,),
        )
        conn.commit()
        return "OK"
    except Exception:
        conn.rollback()
        traceback.print_exc()
        return "INSUFFICIENT"
    finally:
        conn.close()


def rollback_dual_ledger(job_id: str, amount: float, reason: str) -> None:
    """Reverse a reserved payout. Idempotent: only credits if still PENDING."""
    conn = _connect()
    try:
        cursor = conn.cursor()
        cursor.execute("BEGIN IMMEDIATE;")
        cursor.execute(
            "UPDATE track_ledger SET status = ? "
            "WHERE job_id = ? AND status = 'PENDING_BANK_CLEARING';",
            (f"FAILED_ROLLED_BACK ({reason})", job_id),
        )
        if cursor.rowcount == 0:
            conn.rollback()
            print(f"[LEDGER] Rollback skipped, job {job_id} not in PENDING state.")
            return
        cursor.execute(
            "UPDATE native_ledger SET balance = balance + ?, updated_at = CURRENT_TIMESTAMP "
            "WHERE account_id = 'pool_01';",
            (amount,),
        )
        conn.commit()
    except Exception:
        conn.rollback()
        traceback.print_exc()
    finally:
        conn.close()


def update_ledger_settled_status(job_id: str, bank_tx_id: str) -> None:
    conn = _connect()
    try:
        conn.execute(
            "UPDATE track_ledger SET status = 'SETTLED', bank_tx_id = ? WHERE job_id = ?;",
            (bank_tx_id, job_id),
        )
        conn.commit()
    finally:
        conn.close()


@app.task(bind=True, max_retries=3, default_retry_delay=60)
def dispatch_autonomous_payout(self, agent_job_id: str, account_token: str, routing_token: str, amount: float):
    if amount is None or amount <= 0:
        return {"status": "REJECTED", "reason": "Amount must be greater than zero."}

    r = get_redis()
    lock_key = f"lock:payout:{agent_job_id}"
    if r is not None:
        try:
            if not r.set(lock_key, "PROCESSING", ex=86400, nx=True):
                return {"status": "REJECTED", "reason": "Duplicate agent execution token detected."}
        except Exception as exc:  # noqa: BLE001
            print(f"[REDIS] lock unavailable, continuing with DB idempotency: {exc}")
            r = None

    # Cheap early duplicate check so we never spend a Plaid call on a replay.
    # The UNIQUE constraint in execute_dual_ledger_commit still closes the race.
    conn = _connect()
    try:
        exists = conn.execute(
            "SELECT 1 FROM track_ledger WHERE job_id = ?;", (agent_job_id,)
        ).fetchone()
    finally:
        conn.close()
    if exists:
        if r is not None:
            r.delete(lock_key)
        return {"status": "REJECTED", "reason": "Duplicate job_id."}

    ok, preflight_reason = verify_external_plaid_balance(account_token, amount)
    if not ok:
        record_preflight_failure(agent_job_id, amount, preflight_reason)
        if r is not None:
            r.delete(lock_key)
        return {"status": "FAILED", "reason": preflight_reason}

    claim = execute_dual_ledger_commit(agent_job_id, amount)
    if claim == "DUPLICATE":
        if r is not None:
            r.delete(lock_key)
        return {"status": "REJECTED", "reason": "Duplicate job_id."}
    if claim != "OK":
        if r is not None:
            r.delete(lock_key)
        return {"status": "FAILED", "reason": "Ledger adjustment transaction rejected."}

    try:
        print(f"[BANK DISPATCH] Executing Plaid Transfer payout of ${amount:.2f} for Job {agent_job_id}...")
        payout = plaid_transfer_service.create_plaid_payout(
            access_token=account_token,
            amount=amount,
            agent_job_id=agent_job_id,
            db_path=DB_PATH,
        )
        update_ledger_settled_status(agent_job_id, payout["id"])
        if r is not None:
            r.set(lock_key, "COMPLETED", ex=86400)
        return {"status": "SETTLED", "transaction_id": payout["id"]}
    except Exception as exc:  # noqa: BLE001
        err_msg = getattr(exc, "message", None) or getattr(exc, "user_message", None) or str(exc)
        print(f"[STRIPE DISPATCH FAILED] Rolling back ledger: {err_msg}")
        rollback_dual_ledger(agent_job_id, amount, err_msg)
        if r is not None:
            r.set(lock_key, "FAILED", ex=3600)
        return {"status": "FAILED", "reason": err_msg}
