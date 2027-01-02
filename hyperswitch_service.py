"""Hyperswitch integration helpers: configuration, health check, card payments.

Hyperswitch (juspay/hyperswitch, Apache-2.0) is the open-source routing layer
for card payments in Blaze. It runs as its own service (Rust) and is called
over HTTPS; this module is only a client. Stripe is configured as the first
connector *inside* Hyperswitch, so card traffic gains routing/fallback
without changing Blaze's other rails (Moov, Plaid, JPM, ledger).

The integration is feature-flagged OFF by default: nothing in this module
touches the network unless HYPERSWITCH_ENABLED=true and
HYPERSWITCH_API_KEY are both set.
"""
import os
import secrets
import time

import requests


class HyperswitchServiceError(Exception):
    def __init__(self, code: str, message: str, status: int = 502):
        super().__init__(message)
        self.code = code
        self.message = message
        self.status = status


def is_enabled() -> bool:
    return os.getenv("HYPERSWITCH_ENABLED", "false").strip().lower() in {
        "1",
        "true",
        "yes",
        "on",
    }


def is_configured() -> bool:
    return bool(os.getenv("HYPERSWITCH_API_KEY"))


def base_url() -> str:
    return (os.getenv("HYPERSWITCH_BASE_URL") or "http://localhost:8080").rstrip("/")


def _profile_id() -> str | None:
    return os.getenv("HYPERSWITCH_PROFILE_ID") or None


def _headers() -> dict:
    return {
        "api-key": os.getenv("HYPERSWITCH_API_KEY") or "",
        "Content-Type": "application/json",
        "Accept": "application/json",
    }


def _require_ready() -> None:
    if not is_enabled():
        raise HyperswitchServiceError(
            "HYPERSWITCH_DISABLED",
            "Hyperswitch is disabled. Set HYPERSWITCH_ENABLED=true to use it.",
            status=503,
        )
    if not is_configured():
        raise HyperswitchServiceError(
            "HYPERSWITCH_NOT_CONFIGURED",
            "HYPERSWITCH_API_KEY is not set.",
            status=503,
        )


def _wrap_http_error(resp: requests.Response, action: str) -> HyperswitchServiceError:
    code = "HYPERSWITCH_ERROR"
    message = f"{action} failed with HTTP {resp.status_code}."
    try:
        body = resp.json()
        err = body.get("error") if isinstance(body, dict) else None
        if isinstance(err, dict):
            code = err.get("code") or code
            message = err.get("message") or message
        elif isinstance(body, dict):
            code = body.get("code") or code
            message = body.get("message") or message
    except ValueError:
        pass
    status = resp.status_code if 400 <= resp.status_code < 500 else 502
    return HyperswitchServiceError(code, message, status=status)


def _request(method: str, path: str, payload: dict | None = None) -> dict:
    _require_ready()
    url = f"{base_url()}{path}"
    try:
        resp = requests.request(
            method, url, headers=_headers(), json=payload, timeout=15
        )
    except requests.Timeout as exc:
        raise HyperswitchServiceError(
            "HYPERSWITCH_TIMEOUT", f"Hyperswitch did not answer: {exc}", status=504
        ) from exc
    except requests.RequestException as exc:
        raise HyperswitchServiceError(
            "HYPERSWITCH_UNREACHABLE", f"Could not reach Hyperswitch: {exc}", status=503
        ) from exc
    if resp.status_code >= 400:
        raise _wrap_http_error(resp, f"{method} {path}")
    if not resp.content:
        return {}
    try:
        data = resp.json()
    except ValueError as exc:
        raise HyperswitchServiceError(
            "HYPERSWITCH_BAD_RESPONSE", "Hyperswitch returned a non-JSON response."
        ) from exc
    return data if isinstance(data, dict) else {"data": data}


def healthcheck() -> dict:
    """Round-trip against the Hyperswitch Router /health endpoint.

    Never raises: mirrors stripe_service.healthcheck()'s result shape so the
    diagnostics endpoint can report it the same way.
    """
    if not is_enabled():
        return {
            "ok": False,
            "code": "HYPERSWITCH_DISABLED",
            "enabled": False,
            "configured": is_configured(),
            "base_url": base_url(),
            "latency_ms": None,
        }
    if not is_configured():
        return {
            "ok": False,
            "code": "HYPERSWITCH_NOT_CONFIGURED",
            "enabled": True,
            "configured": False,
            "base_url": base_url(),
            "latency_ms": None,
        }
    started = time.perf_counter()
    try:
        resp = requests.get(f"{base_url()}/health", headers=_headers(), timeout=10)
        latency = round((time.perf_counter() - started) * 1000, 1)
        if resp.status_code == 200:
            return {
                "ok": True,
                "code": "OK",
                "enabled": True,
                "configured": True,
                "base_url": base_url(),
                "latency_ms": latency,
            }
        err = _wrap_http_error(resp, "GET /health")
        return {
            "ok": False,
            "code": err.code,
            "message": err.message,
            "enabled": True,
            "configured": True,
            "base_url": base_url(),
            "latency_ms": latency,
        }
    except requests.RequestException as exc:
        return {
            "ok": False,
            "code": "HYPERSWITCH_UNREACHABLE",
            "message": f"Could not reach Hyperswitch: {exc}",
            "enabled": True,
            "configured": True,
            "base_url": base_url(),
            "latency_ms": round((time.perf_counter() - started) * 1000, 1),
        }


def create_payment(
    amount_cents: int,
    currency: str = "USD",
    payment_id: str | None = None,
    description: str | None = None,
    return_url: str | None = None,
    customer_id: str | None = None,
    confirm: bool = False,
    payment_method: str | None = None,
    payment_method_data: dict | None = None,
    metadata: dict | None = None,
) -> dict:
    """Create a payment in Hyperswitch (POST /payments).

    Amount is in minor units (cents). The caller-supplied payment_id is the
    idempotency anchor: Hyperswitch does not dedupe on an Idempotency-Key
    header, so retries MUST reuse the same payment_id to avoid a double
    charge. One is generated when the caller does not supply it.
    """
    if amount_cents <= 0:
        raise HyperswitchServiceError(
            "HYPERSWITCH_INVALID_AMOUNT", "amount_cents must be positive.", status=400
        )
    payload: dict = {
        "amount": int(amount_cents),
        "currency": currency,
        "payment_id": payment_id or f"pay_{secrets.token_hex(12)}",
        "confirm": bool(confirm),
    }
    profile_id = _profile_id()
    if profile_id:
        payload["profile_id"] = profile_id
    if description:
        payload["description"] = description
    if return_url:
        payload["return_url"] = return_url
    if customer_id:
        payload["customer_id"] = customer_id
    if payment_method:
        payload["payment_method"] = payment_method
    if payment_method_data:
        payload["payment_method_data"] = payment_method_data
    if metadata:
        payload["metadata"] = metadata
    return _request("POST", "/payments", payload)


def get_payment(payment_id: str) -> dict:
    """Retrieve a payment (GET /payments/{payment_id})."""
    return _request("GET", f"/payments/{payment_id}")


def create_refund(
    payment_id: str,
    amount_cents: int | None = None,
    refund_id: str | None = None,
    metadata: dict | None = None,
) -> dict:
    """Create a refund for a payment (POST /refunds)."""
    payload: dict = {"payment_id": payment_id}
    if amount_cents is not None:
        if amount_cents <= 0:
            raise HyperswitchServiceError(
                "HYPERSWITCH_INVALID_AMOUNT",
                "amount_cents must be positive.",
                status=400,
            )
        payload["amount"] = int(amount_cents)
    if refund_id:
        payload["refund_id"] = refund_id
    if metadata:
        payload["metadata"] = metadata
    return _request("POST", "/refunds", payload)
