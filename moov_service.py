import os
import sqlite3
import httpx

MOOV_API_BASE = "https://" + "api." + "moov.io"
MOOV_VERSION = "v2026.10.00"
DB_PATH = os.getenv("BLAZE_DB_PATH", "blaze_ledgers.db")

def get_pool_binding(pool_id: str = "pool_01") -> dict:
    if os.getenv("MOOV_ACCOUNT_ID") and os.getenv("MOOV_WALLET_PM_ID") and os.getenv("MOOV_BANK_PM_ID"):
        return {
            "provider": "moov",
            "account_id": os.getenv("MOOV_ACCOUNT_ID"),
            "source_wallet_pm_id": os.getenv("MOOV_WALLET_PM_ID"),
            "destination_bank_pm_id": os.getenv("MOOV_BANK_PM_ID"),
        }
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    row = cur.execute(
        """
        SELECT provider, account_id, source_wallet_pm_id, destination_bank_pm_id, status
        FROM rail_bindings WHERE pool_id = ?
        """,
        (pool_id,),
    ).fetchone()
    conn.close()
    if not row or row[4] != "ACTIVE":
        raise RuntimeError(f"No active rail binding found for {pool_id}")
    return {
        "provider": row[0],
        "account_id": row[1],
        "source_wallet_pm_id": row[2],
        "destination_bank_pm_id": row[3],
    }

def execute_moov_payout(
    amount_cents: int,
    idempotency_key: str,
    pool_id: str = "pool_01",
    description: str = "Blaze Pool 01 Ledger Payout",
) -> dict:
    pub = os.getenv("MOOV_PUBLIC_KEY")
    sec = os.getenv("MOOV_SECRET_KEY")
    if not pub or not sec:
        raise RuntimeError("MOOV_PUBLIC_KEY and MOOV_SECRET_KEY must be set")

    binding = get_pool_binding(pool_id)
    headers = {
        "X-Moov-Version": MOOV_VERSION,
        "X-Idempotency-Key": idempotency_key,
        "Content-Type": "application/json",
    }
    payload = {
        "source": {"paymentMethodID": binding["source_wallet_pm_id"]},
        "destination": {"paymentMethodID": binding["destination_bank_pm_id"]},
        "amount": {"currency": "USD", "valueDecimal": f"{amount_cents / 100:.2f}"},
        "description": description,
    }

    with httpx.Client(base_url=MOOV_API_BASE, auth=(pub, sec), headers=headers, timeout=20.0) as client:
        resp = client.post(f"/accounts/{binding['account_id']}/transfers", json=payload)
        if resp.status_code >= 400:
            raise RuntimeError(f"Moov transfer error {resp.status_code}: {resp.text}")
        return resp.json()

def get_moov_wallet_balance(pool_id: str = "pool_01") -> dict:
    pub = os.getenv("MOOV_PUBLIC_KEY")
    sec = os.getenv("MOOV_SECRET_KEY")
    binding = get_pool_binding(pool_id)
    headers = {"X-Moov-Version": MOOV_VERSION}
    with httpx.Client(base_url=MOOV_API_BASE, auth=(pub, sec), headers=headers, timeout=15.0) as client:
        resp = client.get(f"/accounts/{binding['account_id']}/wallets")
        resp.raise_for_status()
        wallets = resp.json()
        return wallets[0] if wallets else {}


def fund_moov_wallet(
    amount_cents: int,
    idempotency_key: str,
    pool_id: str = "pool_01",
    description: str = "Blaze Pool 01 Wallet Funding (ACH Debit)",
) -> dict:
    pub = os.getenv("MOOV_PUBLIC_KEY")
    sec = os.getenv("MOOV_SECRET_KEY")
    if not pub or not sec:
        raise RuntimeError("MOOV_PUBLIC_KEY and MOOV_SECRET_KEY must be set")

    binding = get_pool_binding(pool_id)
    fund_source_pm_id = os.getenv("MOOV_FUND_BANK_PM_ID")
    if not fund_source_pm_id:
        with httpx.Client(base_url=MOOV_API_BASE, auth=(pub, sec), headers={"X-Moov-Version": MOOV_VERSION}, timeout=15.0) as c:
            pms = c.get(f"/accounts/{binding['account_id']}/payment-methods").json()
            fund_source_pm_id = next(
                (p["paymentMethodID"] for p in pms if p.get("paymentMethodType") == "ach-debit-fund"),
                None,
            )
    if not fund_source_pm_id:
        raise RuntimeError("No ach-debit-fund paymentMethodID found on account; set MOOV_FUND_BANK_PM_ID")

    headers = {
        "X-Moov-Version": MOOV_VERSION,
        "X-Idempotency-Key": idempotency_key,
        "Content-Type": "application/json",
    }
    payload = {
        "source": {"paymentMethodID": fund_source_pm_id},
        "destination": {"paymentMethodID": binding["source_wallet_pm_id"]},
        "amount": {"currency": "USD", "valueDecimal": f"{amount_cents / 100:.2f}"},
        "description": description,
    }

    with httpx.Client(base_url=MOOV_API_BASE, auth=(pub, sec), headers=headers, timeout=20.0) as client:
        resp = client.post(f"/accounts/{binding['account_id']}/transfers", json=payload)
        if resp.status_code >= 400:
            raise RuntimeError(f"Moov funding error {resp.status_code}: {resp.text}")
        return resp.json()


def create_moov_payment_link(
    amount_cents: int,
    pool_id: str = "pool_01",
    title: str = "Blaze Pool 01 Wallet Top-Up",
    description: str = "Card payment settling directly into Blaze Moov Wallet",
) -> dict:
    pub = os.getenv("MOOV_PUBLIC_KEY")
    sec = os.getenv("MOOV_SECRET_KEY")
    if not pub or not sec:
        raise RuntimeError("MOOV_PUBLIC_KEY and MOOV_SECRET_KEY must be set")

    binding = get_pool_binding(pool_id)
    headers = {
        "X-Moov-Version": MOOV_VERSION,
        "Content-Type": "application/json",
    }
    payload = {
        "partnerAccountID": binding["account_id"],
        "merchantPaymentMethodID": binding["source_wallet_pm_id"],
        "amount": {
            "currency": "USD",
            "value": int(amount_cents),
        },
        "maxUses": 1,
        "display": {
            "title": title,
            "description": description,
            "callToAction": "pay",
        },
        "payment": {
            "allowedMethods": ["card-payment"],
        },
    }

    with httpx.Client(base_url=MOOV_API_BASE, auth=(pub, sec), headers=headers, timeout=20.0) as client:
        resp = client.post(f"/accounts/{binding['account_id']}/payment-links", json=payload)
        if resp.status_code >= 400:
            raise RuntimeError(f"Moov payment-link error {resp.status_code}: {resp.text}")
        return resp.json()
