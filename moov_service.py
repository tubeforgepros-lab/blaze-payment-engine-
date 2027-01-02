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

def account_status(pool_id: str = "pool_01") -> dict:
    """TWEAK (Bless, 2027-01-02): report which Moov account the configured keys
    actually belong to - name, type, verification and capabilities - plus the
    wallet. Defensive: never raises, so diagnostics and the balance route can
    always render. Returns no secrets, only account metadata."""
    pub = os.getenv("MOOV_PUBLIC_KEY")
    sec = os.getenv("MOOV_SECRET_KEY")
    if not pub or not sec:
        return {"configured": False, "error": "MOOV_PUBLIC_KEY / MOOV_SECRET_KEY not set"}
    try:
        binding = get_pool_binding(pool_id)
    except Exception as exc:  # noqa: BLE001
        return {"configured": True, "error": f"pool binding: {exc}"}
    out: dict = {"configured": True, "account_id": binding["account_id"]}
    try:
        with httpx.Client(base_url=MOOV_API_BASE, auth=(pub, sec), headers={"X-Moov-Version": MOOV_VERSION}, timeout=15.0) as client:
            resp = client.get(f"/accounts/{binding['account_id']}")
            if resp.status_code >= 400:
                out["account_error"] = f"HTTP {resp.status_code}: {resp.text[:200]}"
            else:
                acct = resp.json()
                profile = acct.get("profile") or {}
                business = profile.get("business") or {}
                individual = profile.get("individual") or {}
                out["account"] = {
                    "display_name": acct.get("displayName"),
                    "account_type": acct.get("accountType"),
                    "business_name": business.get("legalBusinessName"),
                    "individual_name": " ".join(
                        p for p in [individual.get("name", {}).get("firstName"), individual.get("name", {}).get("lastName")] if p
                    ) or None,
                    "verification_status": (acct.get("verification") or {}).get("verificationStatus"),
                    "mode_fields": {k: acct.get(k) for k in ("mode", "testMode", "status", "environment", "foreignID") if k in acct},
                    "top_level_keys": sorted(acct.keys()),
                    "capabilities": [
                        c.get("capability") for c in (acct.get("capabilities") or []) if c.get("status") == "enabled"
                    ],
                }
    except Exception as exc:  # noqa: BLE001
        out["account_error"] = str(exc)[:200]
    try:
        out["wallet"] = get_moov_wallet_balance(pool_id)
    except Exception as exc:  # noqa: BLE001
        out["wallet_error"] = str(exc)[:200]
    return out


def list_payment_methods(pool_id: str = "pool_01") -> dict:
    """TWEAK (Bless, 2027-01-02): list the bound account's Moov payment methods
    (id, type, bank name/last4, status) so a missing fund/payout method can be
    diagnosed instead of guessed. No secrets: PM ids and bank last4 only.
    Defensive: never raises."""
    pub = os.getenv("MOOV_PUBLIC_KEY")
    sec = os.getenv("MOOV_SECRET_KEY")
    if not pub or not sec:
        return {"configured": False, "error": "MOOV_PUBLIC_KEY / MOOV_SECRET_KEY not set"}
    try:
        binding = get_pool_binding(pool_id)
    except Exception as exc:  # noqa: BLE001
        return {"configured": True, "error": f"pool binding: {exc}"}
    out: dict = {"configured": True, "account_id": binding["account_id"]}
    try:
        with httpx.Client(base_url=MOOV_API_BASE, auth=(pub, sec), headers={"X-Moov-Version": MOOV_VERSION}, timeout=15.0) as client:
            resp = client.get(f"/accounts/{binding['account_id']}/payment-methods")
            if resp.status_code >= 400:
                out["error"] = f"HTTP {resp.status_code}: {resp.text[:200]}"
                return out
            methods = []
            for p in resp.json():
                bank = p.get("bankAccount") or {}
                card = p.get("card") or {}
                methods.append({
                    "payment_method_id": p.get("paymentMethodID"),
                    "type": p.get("paymentMethodType"),
                    "wallet_id": (p.get("moovWallet") or {}).get("walletID"),
                    "bank_name": bank.get("bankName"),
                    "bank_last4": bank.get("lastFourAccountNumber"),
                    "bank_status": bank.get("status"),
                    "card_brand": card.get("brand"),
                    "card_last4": card.get("lastFourCardNumber"),
                })
            out["payment_methods"] = methods
    except Exception as exc:  # noqa: BLE001
        out["error"] = str(exc)[:200]
    return out


def list_webhooks(pool_id: str = "pool_01") -> dict:
    """TWEAK (Bless, 2027-01-02): list webhook subscriptions registered on the
    partner (facilitator) account so a missing/mispointed subscription can be
    verified instead of guessed. SAFE FIELDS ONLY: url, event types, status -
    never the shared secret."""
    pub = os.getenv("MOOV_PUBLIC_KEY")
    sec = os.getenv("MOOV_SECRET_KEY")
    if not pub or not sec:
        return {"configured": False, "error": "MOOV_PUBLIC_KEY / MOOV_SECRET_KEY not set"}
    try:
        wallet = get_moov_wallet_balance(pool_id)
        partner_id = wallet.get("partnerAccountID")
    except Exception as exc:  # noqa: BLE001
        return {"configured": True, "error": f"wallet lookup: {exc}"}
    if not partner_id:
        return {"configured": True, "error": "partnerAccountID not found on wallet"}
    out: dict = {"configured": True, "partner_account_id": partner_id}
    try:
        with httpx.Client(base_url=MOOV_API_BASE, auth=(pub, sec), headers={"X-Moov-Version": MOOV_VERSION}, timeout=15.0) as client:
            resp = client.get(f"/accounts/{partner_id}/webhooks")
            if resp.status_code >= 400:
                out["error"] = f"HTTP {resp.status_code}: {resp.text[:200]}"
                return out
            hooks = []
            for w in resp.json():
                hooks.append({
                    "url": w.get("url"),
                    "event_types": w.get("eventTypes") or w.get("events"),
                    "status": w.get("status"),
                    "description": w.get("description"),
                    "created_on": w.get("createdOn"),
                })
            out["webhooks"] = hooks
    except Exception as exc:  # noqa: BLE001
        out["error"] = str(exc)[:200]
    return out


def list_transfers(pool_id: str = "pool_01", payment_link_code: str | None = None, count: int = 10) -> dict:
    """TWEAK (Bless, 2027-01-02): list recent transfers on the bound account
    (optionally filtered by payment link code) with rail status, so a paid
    link's settlement into the wallet can be verified instead of guessed."""
    pub = os.getenv("MOOV_PUBLIC_KEY")
    sec = os.getenv("MOOV_SECRET_KEY")
    if not pub or not sec:
        return {"configured": False, "error": "MOOV_PUBLIC_KEY / MOOV_SECRET_KEY not set"}
    try:
        binding = get_pool_binding(pool_id)
    except Exception as exc:  # noqa: BLE001
        return {"configured": True, "error": f"pool binding: {exc}"}
    out: dict = {"configured": True, "account_id": binding["account_id"]}
    try:
        params = {"count": count}
        if payment_link_code:
            params["paymentLinkCode"] = payment_link_code
        with httpx.Client(base_url=MOOV_API_BASE, auth=(pub, sec), headers={"X-Moov-Version": MOOV_VERSION}, timeout=15.0) as client:
            resp = client.get(f"/accounts/{binding['account_id']}/transfers", params=params)
            if resp.status_code >= 400:
                out["error"] = f"HTTP {resp.status_code}: {resp.text[:200]}"
                return out
            transfers = []
            for t in resp.json():
                transfers.append({
                    "transfer_id": t.get("transferID"),
                    "status": t.get("status"),
                    "amount": t.get("amount"),
                    "source_type": (t.get("source") or {}).get("paymentMethodType"),
                    "destination_type": (t.get("destination") or {}).get("paymentMethodType"),
                    "created_on": t.get("createdOn"),
                    "processing_status": ((t.get("cardDetails") or {}).get("status")
                                          or ((t.get("achDetails") or {}).get("status"))),
                })
            out["transfers"] = transfers
    except Exception as exc:  # noqa: BLE001
        out["error"] = str(exc)[:200]
    return out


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
    # TWEAK (Bless, 2027-01-02): Moov creates payment links under the PARTNER
    # (facilitator) account, not the connected account - posting under the
    # connected account's ID returned 403. The partner ID is read from the
    # wallet object itself (partnerAccountID). Docs: Moov quick start,
    # "Create a payment link" (POST /accounts/{partnerAccountID}/payment-links).
    wallet = {}
    try:
        wallet = get_moov_wallet_balance(pool_id)
    except Exception:  # noqa: BLE001
        wallet = {}
    partner_id = wallet.get("partnerAccountID") or binding["account_id"]
    # TWEAK (Bless, 2027-01-02): the configured wallet PM was rejected by Moov
    # ("the specified merchant payment method is invalid") and the account
    # holds more than one moov-wallet PM, with no walletID on the PM objects
    # to tell them apart. Try each moov-wallet PM on the account (configured
    # one first) until Moov accepts one; a rejected create makes no link.
    candidates = [binding["source_wallet_pm_id"]]
    try:
        with httpx.Client(base_url=MOOV_API_BASE, auth=(pub, sec), headers={"X-Moov-Version": MOOV_VERSION}, timeout=15.0) as c:
            pms = c.get(f"/accounts/{binding['account_id']}/payment-methods").json()
            for p in pms:
                if p.get("paymentMethodType") == "moov-wallet" and p.get("paymentMethodID") not in candidates:
                    candidates.append(p["paymentMethodID"])
    except Exception:  # noqa: BLE001
        pass
    headers = {
        "X-Moov-Version": MOOV_VERSION,
        "Content-Type": "application/json",
    }
    # Try both account contexts Moov documents for facilitators: the link
    # under the partner account, and under the connected account with the
    # partner named in the body (the original code named the connected
    # account as its own partner, which Moov rejected with 403).
    last_error = None
    with httpx.Client(base_url=MOOV_API_BASE, auth=(pub, sec), headers=headers, timeout=20.0) as client:
        for path_account_id in (partner_id, binding["account_id"]):
            for merchant_pm_id in candidates:
                payload = {
                    "partnerAccountID": partner_id,
                    "merchantPaymentMethodID": merchant_pm_id,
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
                resp = client.post(f"/accounts/{path_account_id}/payment-links", json=payload)
                if resp.status_code < 400:
                    return resp.json()
                last_error = f"Moov payment-link error {resp.status_code}: {resp.text} [path_account={path_account_id} partner={partner_id} merchant_pm={merchant_pm_id} wallet={wallet.get('walletID')}]"
    raise RuntimeError(last_error or "Moov payment-link failed: no wallet payment method candidates")
