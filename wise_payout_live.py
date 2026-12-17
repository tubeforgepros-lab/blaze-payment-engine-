"""Production-capable Wise client, default off and fail-closed.

Construction requires PAYER_WISE_LIVE_ENABLED, PAYER_WISE_ENABLED and
PAYER_WISE_APPROVED all exactly true, WISE_ENV=production, and host
profile/recipient IDs.  The payer still enforces its own gates, $1
default caps, settled Injector-held Mercury funds, one action per
aggregator cycle, holds, UNKNOWN and return blocking.

A Mercury hold does not fund Wise.  Before a quote and again before
the collapsed create+fund write this client must prove, from Wise
itself, a US BUSINESS profile and a STANDARD, non-invested USD
balance covering the total debit including fee.  Personal-token
balance-list access is unverified, so any unavailable, malformed or
ambiguous profile/balance evidence refuses; it is never assumed.
Top-up is an operator-settled Mercury-to-Wise transfer outside this
code: no method here initiates it or credits any ledger.  The pure
reconcile_topup_evidence() check binds exact settled debit/credit
evidence for operator records, while the live Wise balance read is
the spending authority.  Quote/requirements/recipient binding,
deterministic UUID idempotency, SCA blocking UNKNOWN, COMPLETED-only
BALANCE funding and poll evidence are inherited unchanged from the
reviewed sandbox sequence; only the hard-coded host and pre-checks
differ.  Wise outgoing_payment_sent is never settlement.
"""
from __future__ import annotations

import os

import wise_payout_sandbox as _w
from wise_payout_sandbox import (  # noqa: F401
    WiseApprovalRequired, WiseSandboxError as WiseLiveError,
    WiseSandboxRejected as WiseLiveRejected,
    WiseSandboxUnknown as WiseLiveUnknown)

LIVE_BASE = "https://api.wise.com/2026Q4"
GATE = "PAYER_WISE_LIVE_ENABLED"
_GATES = (GATE, "PAYER_WISE_ENABLED", "PAYER_WISE_APPROVED")
_WEBHOOK = {"transfers#state-change", "transfers#refund",
            "transfers#payout-failure", "balances#update"}


def _true(name):
    return (os.getenv(name) or "").strip().lower() == "true"


def live_gates_on() -> bool:
    return all(_true(n) for n in _GATES)


def _country(row):
    seen, stack = [], [row]
    while stack:
        x = stack.pop()
        if isinstance(x, dict):
            for k, v in x.items():
                if k.lower() in ("country", "countrycode", "country_code",
                                 "registrationcountry") \
                        and isinstance(v, str):
                    seen.append(v.strip().upper())
                elif isinstance(v, (dict, list)):
                    stack.append(v)
        elif isinstance(x, list):
            stack.extend(x)
    return seen


def reconcile_topup_evidence(*, mercury_debit_ref, wise_credit_ref,
                             amount_cents, mercury_status, wise_status,
                             currency="USD") -> dict:
    """Exact settled top-up evidence; creates no money or ledger row."""
    if currency != "USD" or isinstance(amount_cents, bool) \
            or not isinstance(amount_cents, int) or amount_cents <= 0 \
            or not mercury_debit_ref or not wise_credit_ref \
            or str(mercury_status).lower() not in ("settled", "completed", "posted") \
            or str(wise_status).lower() not in ("settled", "completed", "posted"):
        raise WiseLiveError("Top-up evidence is not exact settled USD evidence.")
    return {"status": "reconciled", "amount_cents": amount_cents,
            "currency": "USD", "credits_ledger": False,
            "mercury_debit_ref": _w._ref("wise-topup-mercury", mercury_debit_ref),
            "wise_credit_ref": _w._ref("wise-topup-wise", wise_credit_ref)}


def webhook_evidence(event) -> dict:
    """Normalize a verified-elsewhere webhook as a poll prompt only.

    Signature verification belongs to the HTTPS receiver, which does
    not exist in this slice; therefore this never settles, releases a
    hold, or substitutes for get_transfer polling.
    """
    if not isinstance(event, dict):
        raise WiseLiveError("Webhook event malformed.")
    kind = event.get("event_type") or event.get("eventType")
    if kind not in _WEBHOOK:
        raise WiseLiveError("Webhook event type not recognised.")
    return {"event_type": kind, "action": "poll_only",
            "settlement_claimed": False,
            "occurred_at": (event.get("data") or {}).get("occurred_at")
            if isinstance(event.get("data"), dict) else None}


class LiveWisePayoutClient(_w.SandboxWisePayoutClient):
    def __init__(self, *, transport=None, timeout=15.0):
        if not live_gates_on():
            raise WiseLiveError("Wise live gates are not all true; staying off.")
        if (os.getenv("WISE_ENV") or "").strip().lower() != "production":
            raise WiseLiveError("WISE_ENV must be exactly production for live.")
        self._profile_id = os.getenv("WISE_LIVE_PROFILE_ID") or ""
        self._recipient_id = os.getenv("WISE_LIVE_RECIPIENT_ID") or ""
        if not (self._profile_id and self._recipient_id):
            raise WiseLiveError("Live profile/recipient host env names absent.")
        self._base, self._timeout = LIVE_BASE, timeout
        self._transport = transport or _w._urllib_transport
        self._quotes, self._transfers, self._completed = {}, {}, {}

    def _prove(self, token, amount_cents):
        _w._amount(amount_cents)
        profiles = self._request("GET", "/profiles", None, token,
                                 label="profile_list")
        rows = profiles if isinstance(profiles, list) else profiles.get("profiles", [])
        mine = [r for r in rows if isinstance(r, dict)
                and str(r.get("id")) == self._profile_id] \
            if isinstance(rows, list) else []
        if len(mine) != 1 or str(mine[0].get("type", "")).upper() != "BUSINESS" \
                or not _country(mine[0]) \
                or any(c not in ("US", "USA", "UNITED STATES") for c in _country(mine[0])):
            raise WiseLiveUnknown("US business profile not proven; refusing.")
        body = self._request(
            "GET", f"/profiles/{self._profile_id}/balances?types=STANDARD",
            None, token, label="balance_list")
        rows = body if isinstance(body, list) else body.get("balances", [])
        usd = []
        for r in rows if isinstance(rows, list) else []:
            if not isinstance(r, dict) or r.get("currency") != "USD":
                continue
            if r.get("type", "STANDARD") != "STANDARD" or r.get(
                    "investmentState", "NOT_INVESTED") != "NOT_INVESTED":
                continue
            amt = r.get("amount", r.get("cashAmount", r.get("value")))
            if isinstance(amt, dict):
                if amt.get("currency", "USD") != "USD":
                    continue
                amt = amt.get("value", amt.get("amount"))
            cents = _w._cents(amt)
            if cents is not None:
                usd.append(cents)
        if len(usd) != 1:
            raise WiseLiveUnknown(
                "Actual Wise USD balance not proven (personal-token "
                "balance access unverified); refusing, not assuming.")
        if usd[0] < amount_cents:
            raise WiseLiveRejected(
                "Wise balance does not cover total debit including fee; "
                "a Mercury hold is not Wise funding.")
        return usd[0]

    def authorize(self, **kw):
        self._check_refs(kw.get("wise_profile_ref"), kw.get("wise_recipient_ref"))
        self._prove(self._token(kw.get("token_secret_ref")), kw["amount_cents"])
        return super().authorize(**kw)

    def create_transfer(self, **kw):
        # Re-prove immediately before the write; SCA/ambiguity handling
        # and COMPLETED-only funding stay in the inherited sequence.
        # A cached completed replay still writes nothing, but proving
        # first is harmless and fail-closed.
        self._check_refs(kw.get("wise_profile_ref"), kw.get("wise_recipient_ref"))
        self._prove(self._token(kw.get("token_secret_ref")), kw["amount_cents"])
        return super().create_transfer(**kw)


def client_if_enabled():
    """Aggregator factory: None unless every live gate is true."""
    return LiveWisePayoutClient() if live_gates_on() else None


def status() -> dict:
    return {"wise_payout_live": "production_capable_default_off",
            "live_gate": _true(GATE), "all_gates_on": live_gates_on(),
            "host": LIVE_BASE, "currency": "USD",
            "balance_access_assumed": False,
            "mercury_hold_funds_wise": False,
            "settlement_claimed": False, "provider_calls": 0}
