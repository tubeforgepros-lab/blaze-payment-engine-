"""Production-capable Plaid Transfer ACH **debit** client, default off.

This is the reviewed live client ``plaid_auth_funding.py`` was built
for, and only that: one hard-coded direction (ACH debit, external
bank -> Plaid Ledger), one hard-coded host
(``https://production.plaid.com``), no base-URL or direction
parameter, and no credit, RTP, wire or Ledger-withdrawal method.
Construction requires ``PLAID_TRANSFER_LIVE_ENABLED``,
``PLAID_AUTH_FUNDING_ENABLED``, ``PLAID_TRANSFER_ENABLED`` and
``ACH_ORIGINATOR_APPROVED`` all exactly true, ``PLAID_ENV=production``,
host client/account/legal-name env names and an explicit debit SEC
class (never a default); ``client_if_enabled()`` returns ``None``
otherwise, so the aggregator stays client-less by default. The
adapter still enforces its own gates, $1 default caps, recorded user
consent, Auth/Balance recheck, idempotency, return blocking and
Injector-only seeding exactly as if called directly.

Patterns are the reviewed sandbox client's, reimplemented against
the production host rather than inherited, so no sandbox code, host
or description can ride into production: authorization first
(``/transfer/authorization/create``, deterministic client idempotency
key, max 50 chars), ``/transfer/create`` only for an authorization
this process saw **approved** for the exact amount, whose
``authorization_id`` is itself Plaid's idempotency identifier, then
``/transfer/get`` / bounded ``/transfer/event/sync`` evidence. This
client never retries a write. A definite Plaid 4xx rejection raises
``PlaidLiveRejected``; a timeout, network error, 409, 429, 5xx or
malformed success body raises ``PlaidLiveUnknown`` and the adapter
blocks the cycle with the event left for a human -- never a blind
second debit and never a fresh key by automation.

Honest flow of funds: a settled debit is **Plaid Ledger evidence
only**. It is not Mercury money, this client returns no Mercury
transaction ID, and nothing here seeds, credits or funds the payer.
No Ledger withdrawal API is verified in this repo's approval packet,
so no method initiates a sweep: the operator sweeps Ledger ->
business checking outside this code, the existing Injector credits
the real settled Mercury deposit once by transaction ID, and
``plaid_auth_funding.reconcile_sweep_evidence`` links the settled
event to that CREDITED deposit by hashed reference and exact amount.
Settled-but-unlinked funds nothing.

Secrets exist only at runtime. Client id/secret come from named
host environment variables (never the legacy Plaid secret names
production startup refuses) and travel in Plaid headers; the access
token is resolved per call from the adapter's secret-store NAME and
must be an ``access-production-`` token. Auth numbers are discarded
unread beyond verification status, Balance is normalized to USD
cents, the adapter's hashed account ref must name the configured
account, and raw provider IDs needed to finish a call sequence live
in process memory only, keyed by hashed refs. No real Plaid call has
been made by this code; tests inject a mock transport behind a
socket guard. See ACH_PULL.md for the exact go-live inputs.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import urllib.error
import urllib.request
from decimal import Decimal, InvalidOperation

LIVE_BASE = "https://production.plaid.com"
GATE = "PLAID_TRANSFER_LIVE_ENABLED"
GATES = (GATE, "PLAID_AUTH_FUNDING_ENABLED", "PLAID_TRANSFER_ENABLED",
         "ACH_ORIGINATOR_APPROVED")
_DIRECTION = "ach_debit_to_mercury"  # the adapter's name; Ledger in fact
_ACH_CLASSES = ("ccd", "ppd", "tel", "web")
_SECRET_REF = re.compile(r"[A-Z][A-Z0-9_]{2,80}")
_RETURN_CODE = re.compile(r"R[0-9]{2}")
_STATUSES = {"pending", "posted", "settled", "funds_available",
             "cancelled", "failed", "returned"}
# Definite non-execution only. 409/429/5xx may hide a created object.
_REJECTED_HTTP = {400, 401, 403, 404, 422}
_EVENT_PAGES = 20          # bounded restart scan: 20 x 500 events
_ONE_SHOT = ("PLAID_ACH_PULL_EVENT_ID", "PLAID_ACH_PULL_AMOUNT_CENTS",
             "PLAID_ACH_PULL_ACH_AUTHORIZATION_ID")


class PlaidLiveError(Exception):
    """Refused before any HTTP call (gate, env, refs, direction)."""


class PlaidLiveRejected(Exception):
    """Plaid definitely did not execute (4xx). Code only, no body."""


class PlaidLiveUnknown(Exception):
    """Timeout / network / 409 / 429 / 5xx / malformed: outcome
    unknown. Block and let a human resolve it; never blindly resend."""


def _true(name) -> bool:
    return (os.getenv(name) or "").strip().lower() == "true"


def live_gates_on() -> bool:
    return all(_true(name) for name in GATES)


def _ref(kind: str, value) -> str:
    """The funding adapter's hashed ref for one raw provider ID."""
    return hashlib.sha256(
        f"blaze-plaid-ach:{kind}:{value}".encode()).hexdigest()[:32]


def _provider_key(key) -> str:
    """Deterministic Plaid idempotency key, max 50 chars. The
    adapter's 32-hex event ref already fits; anything longer is
    hashed, never truncated into a possible collision."""
    key = str(key or "")
    if not key:
        raise PlaidLiveError("An idempotency key is required.")
    return key if len(key) <= 50 else hashlib.sha256(
        key.encode()).hexdigest()[:50]


def _amount(cents) -> str:
    if isinstance(cents, bool) or not isinstance(cents, int) or cents <= 0:
        raise PlaidLiveError("amount_cents must be a positive integer.")
    return f"{cents // 100}.{cents % 100:02d}"


def _cents(value) -> int | None:
    try:
        amount = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None
    cents = amount * 100
    return int(cents) if cents == cents.to_integral_value() else None


def _urllib_transport(method, url, headers, payload, timeout):
    request = urllib.request.Request(
        url, method=method, data=json.dumps(payload).encode(),
        headers={**headers, "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, json.loads(response.read() or b"{}")
    except urllib.error.HTTPError as exc:
        try:
            return exc.code, json.loads(exc.read() or b"{}")
        except Exception:
            return exc.code, {}


def one_shot_request() -> dict:
    """The explicit operator debit request, or none, or a refusal.

    All three ``PLAID_ACH_PULL_*`` names set (host env only) name one
    debit: event ID, positive integer cents and the recorded user
    ACH authorization ID. Amounts are never invented or defaulted,
    a partial/malformed request blocks instead of being ignored,
    and the adapter still enforces consent, the $1 default caps and
    idempotency by event ID -- replaying the same env is the same
    debit, never a second one.
    """
    values = {name: (os.getenv(name) or "").strip() for name in _ONE_SHOT}
    if not any(values.values()):
        return {"request": None, "reason": None}
    if not all(values.values()):
        return {"request": None, "reason": "ach_pull_request_incomplete"}
    raw = values["PLAID_ACH_PULL_AMOUNT_CENTS"]
    if not raw.isdigit() or not 0 < int(raw) <= 2**63 - 1:
        return {"request": None, "reason": "ach_pull_request_malformed"}
    return {"request": {
        "event_id": values["PLAID_ACH_PULL_EVENT_ID"],
        "amount_cents": int(raw),
        "ach_authorization_id":
            values["PLAID_ACH_PULL_ACH_AUTHORIZATION_ID"]},
        "reason": None}


class LiveAchDebitClient:
    """ACH debit only: external bank -> Plaid Ledger. One configured
    account, one explicit SEC class, no direction flag anywhere."""

    def __init__(self, *, transport=None, timeout=15.0):
        if not live_gates_on():
            raise PlaidLiveError(
                "Plaid live gates are not all true; staying off.")
        if (os.getenv("PLAID_ENV") or "").strip().lower() != "production":
            raise PlaidLiveError(
                "PLAID_ENV must be exactly production for live.")
        self._client_id = os.getenv("PLAID_TRANSFER_LIVE_CLIENT_ID") or ""
        self._secret = os.getenv("PLAID_TRANSFER_LIVE_SECRET") or ""
        self._account_id = os.getenv("PLAID_TRANSFER_LIVE_ACCOUNT_ID") or ""
        self._legal_name = os.getenv("PLAID_TRANSFER_LIVE_LEGAL_NAME") or ""
        self._ach_class = (os.getenv("PLAID_TRANSFER_LIVE_DEBIT_ACH_CLASS")
                           or "").strip().lower()
        if not all((self._client_id, self._secret, self._account_id,
                    self._legal_name)):
            raise PlaidLiveError(
                "Live client id/secret/account/legal-name host env "
                "names must be set; values are never read here "
                "beyond presence.")
        if self._ach_class not in _ACH_CLASSES:
            raise PlaidLiveError(
                f"PLAID_TRANSFER_LIVE_DEBIT_ACH_CLASS must be one of "
                f"{_ACH_CLASSES}; the SEC class is Plaid's approved "
                "use-case choice, never a default.")
        self._transport = transport or _urllib_transport
        self._timeout = timeout
        # Process memory only: hashed adapter ref -> raw provider ID
        # (and, for authorizations, the approved amount), so create
        # and poll can finish what authorize started. Never persisted
        # or logged; a restart re-finds transfers by bounded event
        # sync and never invents a second authorization.
        self._authorizations: dict[str, tuple[str, int]] = {}
        self._transfers: dict[str, str] = {}

    # -- boundary helpers -------------------------------------------------
    def _token(self, token_secret_ref) -> str:
        if not token_secret_ref or not _SECRET_REF.fullmatch(
                str(token_secret_ref)):
            raise PlaidLiveError(
                "token_secret_ref must be a secret-store/environment "
                "NAME, never a value.")
        token = os.getenv(str(token_secret_ref)) or ""
        if not token.startswith("access-production-"):
            raise PlaidLiveError(
                "The named token is absent or not a production access "
                "token; refusing before any call.")
        return token

    def _account(self, account_ref) -> str:
        if account_ref != _ref("account", self._account_id):
            raise PlaidLiveError(
                "The adapter account ref does not name the configured "
                "live account; refusing rather than guessing.")
        return self._account_id

    def _post(self, path: str, payload: dict, *, write=False) -> dict:
        headers = {"PLAID-CLIENT-ID": self._client_id,
                   "PLAID-SECRET": self._secret,
                   "Plaid-Version": "2020-09-14"}
        try:
            status, body = self._transport(
                "POST", LIVE_BASE + path, headers, payload, self._timeout)
        except Exception as exc:  # timeout/network: may have executed
            raise PlaidLiveUnknown(
                f"{path} outcome unknown ({type(exc).__name__}); "
                "no blind resend.") from None
        if status in _REJECTED_HTTP:
            code = body.get("error_code") if isinstance(body, dict) else None
            raise PlaidLiveRejected(
                f"{path} rejected HTTP {status}"
                + (f" {code}" if isinstance(code, str) else "") + ".")
        if status != 200 or not isinstance(body, dict):
            raise PlaidLiveUnknown(
                f"{path} outcome unknown (HTTP {status}); "
                "no blind resend." if write else
                f"{path} evidence unavailable (HTTP {status}).")
        return body

    def _selected_account(self, body: dict) -> dict | None:
        accounts = body.get("accounts")
        if not isinstance(accounts, list):
            return None
        return next((a for a in accounts if isinstance(a, dict)
                     and a.get("account_id") == self._account_id), None)

    # -- Plaid eyes: Auth / Balance (move no money) -----------------------
    def auth_get(self, *, token_secret_ref=None, account_ref=None, **_refs):
        account_id = self._account(account_ref)
        body = self._post("/auth/get", {
            "access_token": self._token(token_secret_ref),
            "options": {"account_ids": [account_id]}})
        account = self._selected_account(body) or {}
        # Verification status ONLY. Numbers in the response are
        # discarded unread beyond this one field.
        return {"verification_status": account.get("verification_status")}

    def balance_get(self, *, token_secret_ref=None, account_ref=None,
                    **_refs):
        account_id = self._account(account_ref)
        body = self._post("/accounts/balance/get", {
            "access_token": self._token(token_secret_ref),
            "options": {"account_ids": [account_id]}})
        account = self._selected_account(body) or {}
        balances = account.get("balances") or {}
        cents = _cents(balances.get("available"))
        if cents is None or balances.get("iso_currency_code") != "USD":
            return {"available_cents": None, "currency": None}
        return {"available_cents": cents, "currency": "USD"}

    # -- Transfer writes: one attempt each, never retried here ------------
    def authorize(self, *, idempotency_key, amount_cents, direction=None,
                  token_secret_ref=None, account_ref=None, **_refs):
        if direction is not None and direction != _DIRECTION:
            raise PlaidLiveError(
                "Direction does not match this hard-coded debit client.")
        body = self._post("/transfer/authorization/create", {
            "access_token": self._token(token_secret_ref),
            "account_id": self._account(account_ref),
            "type": "debit", "network": "ach",
            "amount": _amount(amount_cents),
            "ach_class": self._ach_class,
            "user": {"legal_name": self._legal_name},
            "idempotency_key": _provider_key(idempotency_key),
        }, write=True)
        auth = body.get("authorization")
        if not isinstance(auth, dict) or auth.get("decision") not in (
                "approved", "declined", "user_action_required") \
                or not isinstance(auth.get("id"), str) or not auth["id"]:
            raise PlaidLiveUnknown(
                "Authorization response malformed; outcome unknown.")
        if auth["decision"] == "approved":
            # Only an approved authorization can ever be created from,
            # bound to the exact amount Plaid approved.
            self._authorizations[_ref("provider-authorization",
                                      auth["id"])] = (auth["id"],
                                                      amount_cents)
        # user_action_required is not approval: the adapter declines it.
        return {"decision": auth["decision"],
                "authorization_id": auth["id"]}

    def create_transfer(self, *, amount_cents, provider_authorization_ref,
                        direction=None, token_secret_ref=None,
                        account_ref=None, idempotency_key=None, **_refs):
        if direction is not None and direction != _DIRECTION:
            raise PlaidLiveError(
                "Direction does not match this hard-coded debit client.")
        approved = self._authorizations.get(provider_authorization_ref)
        if not approved:
            # Never invent a second authorization to get around a
            # restart or a decline: an ambiguous event is a human
            # drill with the same keys, never a fresh debit.
            raise PlaidLiveUnknown(
                "No approved authorization in this process; refusing "
                "to create, never a new authorization by automation.")
        authorization_id, approved_cents = approved
        if amount_cents != approved_cents:
            raise PlaidLiveError(
                "Create amount does not match the approved amount.")
        body = self._post("/transfer/create", {
            "access_token": self._token(token_secret_ref),
            "account_id": self._account(account_ref),
            "authorization_id": authorization_id,
            "amount": _amount(amount_cents),
            "description": "Blaze",
        }, write=True)
        return self._evidence(body.get("transfer"), amount_cents)

    # -- Evidence reads -----------------------------------------------------
    def _evidence(self, transfer, expected_cents=None) -> dict:
        if not isinstance(transfer, dict) \
                or not isinstance(transfer.get("id"), str) \
                or transfer.get("status") not in _STATUSES \
                or transfer.get("type") != "debit" \
                or transfer.get("network") != "ach":
            raise PlaidLiveUnknown(
                "Transfer evidence malformed or wrong direction/network.")
        cents = _cents(transfer.get("amount"))
        if cents is None or (expected_cents is not None
                             and cents != expected_cents):
            raise PlaidLiveUnknown("Transfer amount mismatch.")
        self._transfers[_ref("transfer", transfer["id"])] = transfer["id"]
        reason = transfer.get("failure_reason") or {}
        code = str(reason.get("ach_return_code")
                   or reason.get("failure_code") or "").strip().upper() \
            if isinstance(reason, dict) else ""
        # Plaid Ledger evidence only: deliberately no Mercury
        # transaction ID, so this can never read as Mercury funding.
        out = {"transfer_id": transfer["id"],
               "status": transfer["status"], "amount_cents": cents}
        if _RETURN_CODE.fullmatch(code):
            out["return_code"] = code
        return out

    def event_sync(self, *, after_id=0, count=500) -> dict:
        """Bounded raw event page, reduced to evidence fields only."""
        body = self._post("/transfer/event/sync", {
            "after_id": int(after_id), "count": min(max(int(count), 1), 500)})
        events = body.get("transfer_events")
        if not isinstance(events, list):
            raise PlaidLiveUnknown("Event sync response malformed.")
        reduced = []
        for event in events:
            if not isinstance(event, dict):
                continue
            reason = event.get("failure_reason") or {}
            code = str(reason.get("ach_return_code")
                       or reason.get("failure_code") or "").strip().upper() \
                if isinstance(reason, dict) else ""
            reduced.append({
                "event_id": event.get("event_id"),
                "event_type": event.get("event_type"),
                "transfer_id": event.get("transfer_id") or None,
                "transfer_type": event.get("transfer_type"),
                "amount_cents": _cents(event.get("transfer_amount")),
                "return_code": code if _RETURN_CODE.fullmatch(code) else None})
        return {"transfer_events": reduced,
                "has_more": bool(body.get("has_more"))}

    def _find_transfer_id(self, transfer_ref) -> str | None:
        if transfer_ref in self._transfers:
            return self._transfers[transfer_ref]
        after_id = 0
        for _ in range(_EVENT_PAGES):
            page = self.event_sync(after_id=after_id)
            for event in page["transfer_events"]:
                raw = event.get("transfer_id")
                if isinstance(event.get("event_id"), int):
                    after_id = max(after_id, event["event_id"])
                if raw and transfer_ref == _ref("transfer", raw):
                    self._transfers[transfer_ref] = raw
                    return raw
            if not page["has_more"] or not page["transfer_events"]:
                return None
        return None  # bounded scan exhausted: unknown, never a guess

    def get_transfer(self, *, transfer_ref=None, idempotency_key=None,
                     **_refs):
        transfer_id = self._find_transfer_id(transfer_ref) \
            if transfer_ref else None
        if not transfer_id:
            raise PlaidLiveUnknown(
                "Transfer ref not found in bounded event sync; "
                "evidence unknown, nothing guessed.")
        body = self._post("/transfer/get", {"transfer_id": transfer_id})
        return self._evidence(body.get("transfer"))


def client_if_enabled():
    """Aggregator factory: None unless every live gate is true. All
    gates on with host config missing raises, so the aggregator
    reports a stage error instead of silently staying client-less."""
    return LiveAchDebitClient() if live_gates_on() else None


def status() -> dict:
    """Configuration only; zero provider calls, no values."""
    return {"plaid_transfer_live": "production_capable_default_off",
            "live_gate": _true(GATE), "all_gates_on": live_gates_on(),
            "host": LIVE_BASE, "direction": "ach_debit", "rtp": False,
            "settles_to": "plaid_ledger", "mercury_funded": False,
            "sweep_initiated_by_code": False, "seeds_pool": False,
            "one_shot_configured": one_shot_request()["request"] is not None,
            "provider_calls": 0}
