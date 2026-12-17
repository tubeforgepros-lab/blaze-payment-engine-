"""Modular Mercury RTP/FedNow outbound adapter, default off.

This is the payer injector's ``RtpOutboundAdapter`` implementation for
Mercury. It deliberately creates no parallel money system: submission
delegates to the existing ``movements.py`` ``real_time_payment`` /
``real_time_payment_approval`` lifecycle, which owns the atomic hold,
negative ledger entry, deterministic Mercury idempotency key, one
write attempt, ``duplicateCheckOverride`` never sent, real-balance and
Injector-pool rechecks, SUBMITTING/UNKNOWN handling, and read-only
polling. The payer stage above it owns consent, settled Injector-held
funds, aggregate caps, one new action per aggregator cycle, and
blocking returns/ambiguity.

Modes, bound immutably in the payer authorization:

- ``approval``: Mercury Request Send Money; a dashboard approver
  different from the token creator controls release.
- ``direct``: Mercury Send Money; requires the Send Money scope and a
  stable IP-whitelisted egress address.

ACH fallback is opt-in per authorization and is used only when RTP is
ineligible before any write, or the RTP movement ends in definite
FAILED. An approver REJECTED/CANCELLED result is never circumvented,
and UNKNOWN/SUBMITTING is never followed by ACH or any other resend.

No client is constructed unless every gate in ``GATES`` is exactly
true and the host recipient ID is present. Credentials stay in the
existing Mercury host environment; no token, bank number, or real
recipient/account ID is in this code or returned by ``status()``.
See MERCURY_RTP.md for exact go-live inputs.
"""
from __future__ import annotations

import hashlib
import os
from typing import Protocol

import mercury
import mercury_services
import movements

GATES = ("PAYER_INJECTOR_ENABLED", "PAYER_RTP_ENABLED",
         "PAYER_RTP_APPROVED", "MERCURY_TRANSFERS_ENABLED",
         "MOVEMENTS_EXTERNAL_ENABLED",
         "MOVEMENT_REAL_TIME_PAYMENT_ENABLED", "RECIPIENTS_ENABLED")
RECIPIENT_ENV = "MERCURY_RTP_RECIPIENT_ID"
_STATUS = {
    movements.CREATED: "CREATED", movements.APPROVED: "QUEUED",
    movements.SUBMITTING: "SUBMITTING",
    movements.PENDING_APPROVAL: "SUBMITTED",
    movements.AWAITING_TRANSACTION: "SUBMITTED",
    movements.SUBMITTED: "SUBMITTED", movements.SETTLED: "SETTLED",
    movements.FAILED: "FAILED", movements.CANCELLED: "FAILED",
    movements.REJECTED: "FAILED", movements.REVERSED: "REVERSED",
    movements.UNKNOWN: "UNKNOWN"}


class RtpRefused(Exception):
    """Pre-write refusal with a stable, non-sensitive reason."""

    def __init__(self, reason):
        super().__init__(reason)
        self.reason = reason


class RtpOutboundAdapter(Protocol):
    def capabilities(self, payout, auth) -> dict: ...
    def prepare(self, payout, auth) -> dict: ...
    def submit_once(self, payout, auth, prepared) -> dict: ...
    def poll(self, payout, auth) -> dict | None: ...


def _true(name):
    return (os.getenv(name) or "").strip().lower() == "true"


def gates_on() -> bool:
    return all(_true(name) for name in GATES)


def recipient_ref(value) -> str:
    return hashlib.sha256(
        f"blaze-payer:mercury-rtp-recipient:{value}".encode()
    ).hexdigest()[:32]


def fallback_key(action_key: str) -> str:
    return f"{action_key}:ach-fallback"


def current_order(action_key: str) -> dict | None:
    """Fallback evidence, when it exists, is the current leg."""
    return (movements.get_order(fallback_key(action_key))
            or movements.get_order(action_key))


def payout_status(order: dict | None) -> str | None:
    return _STATUS.get((order or {}).get("status"))


def policy(auth) -> tuple[str, bool]:
    method = str((auth or {}).get("method") or "")
    fallback = method.endswith("_ach_fallback")
    base = method.removesuffix("_ach_fallback")
    if base not in ("rtp_direct", "rtp_approval"):
        raise RtpRefused("rtp_authorization_mismatch")
    return base.removeprefix("rtp_"), fallback


class MercuryRtpAdapter:
    """One host-bound Mercury recipient; all money state in movements."""

    def __init__(self):
        if not gates_on():
            raise RtpRefused("rtp_gates_off")
        self._recipient_id = os.getenv(RECIPIENT_ENV) or ""
        if not self._recipient_id:
            raise RtpRefused("rtp_recipient_missing")

    def capabilities(self, payout, auth) -> dict:
        if auth.get("enrollment_ref") != recipient_ref(self._recipient_id):
            raise RtpRefused("rtp_recipient_mismatch")
        try:
            accounts = {a.get("id"): a for a in mercury.get_accounts()
                        if isinstance(a, dict)}
            recipient = mercury_services.get_recipient(self._recipient_id)
        except Exception:
            raise RtpRefused("rtp_capabilities_unknown") from None
        source = accounts.get(payout["source_account_id"]) or {}
        routing = recipient.get("routing") or {}
        balance = mercury._cents_or_none(source.get("availableBalance"))
        if balance is None or recipient.get("id") != self._recipient_id:
            raise RtpRefused("rtp_capabilities_unknown")
        return {
            "source_rtp": source.get("canSendRealTimePayments") is True,
            "recipient_rtp": "realTimePaymentRoutingInfo" in routing,
            "recipient_ach": "electronicRoutingInfo" in routing,
            "balance_cents": balance, "currency": "USD",
            "provider_max_cents": movements.RTP_MAX_CENTS}

    def prepare(self, payout, auth) -> dict:
        mode, fallback = policy(auth)
        amount = int(payout["amount_cents"])
        if amount > movements.max_cents() \
                or amount > movements.RTP_MAX_CENTS:
            raise RtpRefused("cap_exceeded")
        if mode == "approval" and not _true("MOVEMENT_APPROVAL_ENABLED"):
            raise RtpRefused("rtp_approval_disabled")
        if fallback and not _true("MOVEMENT_ACH_ENABLED"):
            raise RtpRefused("rtp_ach_fallback_disabled")
        caps = self.capabilities(payout, auth)
        if caps["balance_cents"] < amount:
            raise RtpRefused("insufficient_mercury_balance")
        eligible = caps["source_rtp"] and caps["recipient_rtp"]
        if not eligible and not (fallback and caps["recipient_ach"]):
            raise RtpRefused("rtp_ineligible")
        suffix = "_approval" if mode == "approval" else ""
        return {"mode": mode, "ach_fallback": fallback,
                "rtp_eligible": eligible,
                "rail": ("real_time_payment" if eligible else "ach") + suffix,
                "ach_rail": "ach" + suffix, "capabilities": caps}

    def _run_order(self, key, rail, payout):
        order = movements.get_order(key)
        if order is None:
            movements.create_order(
                key, rail, int(payout["amount_cents"]),
                recipient_id=self._recipient_id,
                source_account_ref=mercury.account_ref(
                    payout["source_account_id"]))
            order = movements.get_order(key)
        if order["rail"] != rail \
                or int(order["amount_cents"]) != int(payout["amount_cents"]) \
                or order.get("source_account_id") != payout["source_account_id"] \
                or order.get("recipient_id") != self._recipient_id:
            raise RtpRefused("rtp_order_mismatch")
        if order["status"] == movements.CREATED:
            movements.approve_order(key, confirm=True)
            order = movements.get_order(key)
        writes = 0
        if order["status"] == movements.APPROVED:
            writes = 1  # movements makes at most one provider write
            movements.execute_order(key)
            order = movements.get_order(key)
        return order, writes

    def submit_once(self, payout, auth, prepared) -> dict:
        existing = current_order(payout["action_key"])
        if existing is not None and existing["status"] not in (
                movements.CREATED, movements.APPROVED):
            return {"order": existing, "provider_writes": 0}
        key = (existing or {}).get("idempotency_key") or payout["action_key"]
        rail = (existing or {}).get("rail") or prepared["rail"]
        try:
            order, writes = self._run_order(key, rail, payout)
            # Definite FAILED only. UNKNOWN/SUBMITTING stays exactly-once;
            # REJECTED/CANCELLED never circumvents a human decision.
            if order["status"] == movements.FAILED \
                    and prepared["ach_fallback"] \
                    and rail.startswith("real_time_payment") \
                    and prepared["capabilities"]["recipient_ach"]:
                order, more = self._run_order(
                    fallback_key(payout["action_key"]),
                    prepared["ach_rail"], payout)
                writes += more
        except movements.MovementCapExceeded:
            raise RtpRefused("cap_exceeded") from None
        except movements.MovementDisabled:
            raise RtpRefused("rtp_movement_disabled") from None
        return {"order": order, "provider_writes": writes}

    def poll(self, payout, auth) -> dict | None:
        order = current_order(payout["action_key"])
        if order is None or order["status"] in (
                movements.UNKNOWN, movements.SUBMITTING):
            return order  # ambiguity is manual-only, not even polled
        if order["status"] in (movements.SUBMITTED, movements.SETTLED,
                               movements.PENDING_APPROVAL,
                               movements.AWAITING_TRANSACTION):
            movements.sync_order(order["idempotency_key"])
            return movements.get_order(order["idempotency_key"])
        return order


def client_if_enabled():
    """Aggregator factory: None unless every gate and host ID exist."""
    if not gates_on() or not os.getenv(RECIPIENT_ENV):
        return None
    return MercuryRtpAdapter()


def status() -> dict:
    return {"mercury_rtp": "modular_default_off", "gates_on": gates_on(),
            "gates": {name: _true(name) for name in GATES},
            "modes": ["approval", "direct"], "currency": "USD",
            "duplicate_check_override_sent": False,
            "ach_fallback": "explicit_policy_pre_write_or_definite_failed",
            "unknown_resend": False, "provider_calls": 0}
