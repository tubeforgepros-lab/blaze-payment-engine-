import os
import sqlite3
import uuid
import requests
import token_vault

PLAID_BASE = (
    "https://production.plaid.com"
    if os.getenv("PLAID_ENV") == "production"
    else "https://sandbox.plaid.com"
)


def resolve_account_id(db_path: str, access_token: str) -> str:
    """Look up the Plaid account_id matching the given decrypted access_token."""
    conn = sqlite3.connect(db_path, timeout=30)
    try:
        rows = conn.execute(
            "SELECT access_token, account_id FROM plaid_items WHERE account_id IS NOT NULL;"
        ).fetchall()
    finally:
        conn.close()

    for stored_token, account_id in rows:
        try:
            if token_vault.decrypt(stored_token) == access_token and account_id:
                return account_id
        except Exception:
            continue

    # Fallback: query Plaid /accounts/get directly if not cached in SQLite
    res = requests.post(
        f"{PLAID_BASE}/accounts/get",
        json={
            "client_id": os.environ["PLAID_CLIENT_ID"],
            "secret": os.environ["PLAID_SECRET"],
            "access_token": access_token,
        },
        timeout=15,
    ).json()
    accounts = res.get("accounts", [])
    if not accounts:
        raise RuntimeError(f"No Plaid accounts found for item: {res}")
    return accounts[0]["account_id"]


def create_plaid_payout(
    access_token: str,
    amount: float,
    agent_job_id: str,
    db_path: str,
    legal_name: str | None = None,
) -> dict:
    """Authorize and execute a direct Plaid Transfer ACH credit."""
    account_id = resolve_account_id(db_path, access_token)
    recipient_name = legal_name or os.getenv("PAYOUT_LEGAL_NAME", "TubeForge Digital")
    headers = {"Content-Type": "application/json"}

    auth_res = requests.post(
        f"{PLAID_BASE}/transfer/authorization/create",
        json={
            "client_id": os.environ["PLAID_CLIENT_ID"],
            "secret": os.environ["PLAID_SECRET"],
            "access_token": access_token,
            "account_id": account_id,
            "type": "credit",
            "network": "ach",
            "amount": f"{amount:.2f}",
            "ach_class": "ppd",
            "user": {"legal_name": recipient_name},
        },
        headers=headers,
        timeout=15,
    ).json()

    authorization = auth_res.get("authorization", {})
    if authorization.get("decision") != "approved":
        raise RuntimeError(f"Plaid Transfer declined: {auth_res}")

    tx_res = requests.post(
        f"{PLAID_BASE}/transfer/create",
        json={
            "client_id": os.environ["PLAID_CLIENT_ID"],
            "secret": os.environ["PLAID_SECRET"],
            "authorization_id": authorization["id"],
            "access_token": access_token,
            "account_id": account_id,
            "description": f"Blaze {agent_job_id}"[:15],
            "idempotency_key": str(uuid.uuid5(uuid.NAMESPACE_DNS, f"blaze-{agent_job_id}")),
        },
        headers=headers,
        timeout=15,
    ).json()

    if "transfer" not in tx_res:
        raise RuntimeError(f"Plaid Transfer create failed: {tx_res}")

    transfer = tx_res["transfer"]
    return {
        "id": transfer["id"],
        "status": transfer["status"],
        "amount": float(transfer["amount"]),
        "account_id": account_id,
    }
