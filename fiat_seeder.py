import os
from datetime import datetime, timezone
from db import get_db_connection, is_postgres, q
from jpm_injector import compute_audit_hash

MAX_SEED_USD = float(os.getenv("MAX_SINGLE_PAYOUT_USD", "10000.00"))

def seed_cash_deposit(job_id: str, amount_usd: float, chase_receipt_ref: str, location_note: str = "CHASE_ATM_BRANCH") -> dict:
    if amount_usd <= 0 or amount_usd > MAX_SEED_USD:
        raise ValueError(f"Cash seed ${amount_usd:.2f} exceeds limit ${MAX_SEED_USD:.2f}")

    amount_cents = int(round(amount_usd * 100))
    now = datetime.now(timezone.utc).isoformat()
    audit_hash = compute_audit_hash(job_id, "CASH_DEPOSIT_SEEDED", amount_cents, now)

    with get_db_connection() as conn:
        cur = conn.cursor()
        if not is_postgres():
            cur.execute("BEGIN IMMEDIATE;")

        cur.execute(q("SELECT * FROM track_ledger WHERE job_id = ?"), (job_id,))
        existing = cur.fetchone()
        if existing:
            conn.commit() if is_postgres() else cur.execute("COMMIT;")
            return {"status": "IDEMPOTENT_REPLAY", "job_id": job_id, "state": existing["state"]}

        cur.execute(
            q("UPDATE native_ledger SET balance_cents = balance_cents + ?, updated_at = ? WHERE account_id = 'pool_01'"),
            (amount_cents, now),
        )
        cur.execute(
            q("INSERT INTO track_ledger VALUES (?, ?, 'CHASE_DDA_9981', ?, 'CASH_DEPOSIT_SEEDED', ?, ?, NULL, ?)"),
            (job_id, location_note, amount_cents, chase_receipt_ref, audit_hash, now),
        )
        conn.commit() if is_postgres() else cur.execute("COMMIT;")

    return {
        "status": "CASH_DEPOSIT_SEEDED",
        "backend": "postgres" if is_postgres() else "sqlite",
        "job_id": job_id,
        "chase_receipt_ref": chase_receipt_ref,
        "amount_usd": amount_usd,
        "audit_hash": audit_hash,
    }
