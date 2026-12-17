"""Plaid Transfer SANDBOX client for the existing default-off adapters.

This is a proof client, not a production rail and not aggregator wiring:

- The host is hard-coded to ``https://sandbox.plaid.com``. There is no
  base-URL or environment parameter to point elsewhere; a non-sandbox
  ``PLAID_ENV``, a production-looking access token, or a missing
  explicit ``PLAID_TRANSFER_SANDBOX_CLIENT_ENABLED=true`` gate refuses
  before any HTTP call. ``worker_aggregator.py`` deliberately does not
  import this module: its production stages stay client-less, every
  existing gate stays false, and the $1 caps are unchanged. A sandbox
  proof injects one of these clients directly, in a throwaway process.
- Debit and credit are separate classes with hard-coded type/network
  (``SandboxAchDebitClient`` / ``SandboxAchCreditClient``, ACH only).
  Direction is never caller- or env-selectable, and a mismatched
  adapter direction refuses. RTP is deliberately absent: the adapters
  are ACH state machines, and RTP eligibility/returns need their own
  reviewed slice after Plaid approval, not a flag here.
- It implements exactly the injectable protocols already in
  ``plaid_auth_funding.py`` and ``payer_injector.py``: ``auth_get``,
  ``balance_get``, ``authorize``, ``create_transfer`` and
  ``get_transfer``, plus ``event_sync`` for restart-safe evidence.
  Plaid shapes follow the official Transfer docs: authorization first
  (``/transfer/authorization/create``, client idempotency key, max 50
  chars, 48-hour key life), then ``/transfer/create`` whose
  ``authorization_id`` is itself the idempotency identifier, then
  ``/transfer/get`` / ``/transfer/event/sync`` evidence.
- Secrets exist only at runtime. Client id/secret come from named
  environment variables and travel in Plaid headers; the access token
  is resolved per call from the adapter's secret-store NAME and must
  be an ``access-sandbox-`` token. Nothing is stored, logged or
  returned except the adapter shapes: verification status only (Auth
  numbers are discarded unread beyond that field), normalized USD
  available cents, decision, and provider IDs the adapters immediately
  hash. Raw provider IDs needed to finish a call sequence are kept in
  process memory only, keyed by the adapters' hashed refs; after a
  restart ``get_transfer`` re-finds a transfer by scanning event sync
  for the hashed ref, never by guessing.
- Failure honesty: a definite Plaid 4xx rejection raises
  ``PlaidSandboxRejected`` (a ``PayerProviderRejected``); a timeout,
  network error, 429, 5xx or malformed success body raises
  ``PlaidSandboxUnknown``. The adapters turn unknown into blocked /
  UNKNOWN with no blind resend. This client itself never retries a
  write: replay safety comes from the same deterministic authorization
  idempotency key and the same authorization_id, proven in tests with
  a mock transport, and still to be proven against real Sandbox once
  Meg enters sandbox credentials securely on the host.

No real Plaid call has been made by this code in this repo; the test
suite injects a mock transport and a socket guard would catch escape.
See PLAID_TRANSFER_APPROVAL.md for the approval packet and proof steps.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import urllib.error
import urllib.request
from decimal import Decimal, InvalidOperation

from payer_injector import PayerProviderRejected

SANDBOX_BASE = "https://sandbox.plaid.com"
GATE = "PLAID_TRANSFER_SANDBOX_CLIENT_ENABLED"
_SECRET_REF = re.compile(r"[A-Z][A-Z0-9_]{2,80}")
_RETURN_CODE = re.compile(r"R[0-9]{2}")
_STATUSES = {"pending", "posted", "settled", "funds_available",
             "cancelled", "failed", "returned"}
# Definite non-execution only. 409/429/5xx may hide a created object.
_REJECTED_HTTP = {400, 401, 403, 404, 422}
_EVENT_PAGES = 20          # bounded restart scan: 20 x 500 events


class PlaidSandboxError(Exception):
    """Refused before any HTTP call (gate, env, refs, direction)."""


class PlaidSandboxRejected(PayerProviderRejected):
    """Plaid definitely did not execute (4xx). Code only, no body."""


class PlaidSandboxUnknown(Exception):
    """Timeout / network / 429 / 5xx / malformed: outcome unknown.
    Callers must block or mark UNKNOWN, never blindly resend."""


def _hash(prefix: str, kind: str, value) -> str:
    return hashlib.sha256(
        f"{prefix}:{kind}:{value}".encode()).hexdigest()[:32]


def _adapter_refs(kind: str, value) -> tuple[str, str]:
    """The funding and payer hashed refs for one raw provider ID."""
    return (_hash("blaze-plaid-ach", kind, value),
            _hash("blaze-payer", kind, value))


def _provider_key(key) -> str:
    """Deterministic Plaid idempotency key, max 50 chars. Adapter keys
    already fit (32-hex event ref; payer-<32>:authorize = 48); anything
    longer is hashed, never truncated into a possible collision."""
    key = str(key or "")
    if not key:
        raise PlaidSandboxError("An idempotency key is required.")
    return key if len(key) <= 50 else hashlib.sha256(
        key.encode()).hexdigest()[:50]


def _amount(cents) -> str:
    if isinstance(cents, bool) or not isinstance(cents, int) or cents <= 0:
        raise PlaidSandboxError("amount_cents must be a positive integer.")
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


class _SandboxAchClient:
    """One sandbox account, one hard-coded direction. Not public:
    instantiate the debit or credit subclass, never a direction flag."""

    _TYPE = _DIRECTION = _ACH_CLASSES = _CLASS_ENV = None

    def __init__(self, *, transport=None, timeout=15.0):
        if (os.getenv(GATE) or "").strip().lower() != "true":
            raise PlaidSandboxError(
                f"{GATE} is not true; the sandbox client stays off.")
        env = (os.getenv("PLAID_ENV") or "sandbox").strip().lower()
        if env != "sandbox":
            raise PlaidSandboxError(
                "PLAID_ENV is not sandbox; this client hard-refuses "
                "every other environment and host.")
        self._client_id = os.getenv("PLAID_TRANSFER_SANDBOX_CLIENT_ID") or ""
        self._secret = os.getenv("PLAID_TRANSFER_SANDBOX_SECRET") or ""
        self._account_id = os.getenv("PLAID_TRANSFER_SANDBOX_ACCOUNT_ID") or ""
        self._legal_name = os.getenv("PLAID_TRANSFER_SANDBOX_LEGAL_NAME") or ""
        self._ach_class = (os.getenv(self._CLASS_ENV) or "").strip().lower()
        if not all((self._client_id, self._secret, self._account_id,
                    self._legal_name)):
            raise PlaidSandboxError(
                "Sandbox client id/secret/account/legal-name env names "
                "must be set on the host; values are never read here "
                "beyond presence.")
        if self._ach_class not in self._ACH_CLASSES:
            raise PlaidSandboxError(
                f"{self._CLASS_ENV} must be one of {self._ACH_CLASSES} "
                "for this direction; the SEC class is an explicit "
                "use-case choice, never a default.")
        self._transport = transport or _urllib_transport
        self._timeout = timeout
        # Process memory only: hashed adapter ref -> raw provider ID,
        # so create/poll can finish what authorize started. Never
        # persisted or logged; a restart re-finds transfers by event
        # sync and authorizations by the same idempotency key.
        self._authorizations: dict[str, str] = {}
        self._transfers: dict[str, str] = {}

    # -- boundary helpers -------------------------------------------------
    def _token(self, token_secret_ref) -> str:
        if not token_secret_ref or not _SECRET_REF.fullmatch(
                str(token_secret_ref)):
            raise PlaidSandboxError(
                "token_secret_ref must be a secret-store/environment "
                "NAME, never a value.")
        token = os.getenv(str(token_secret_ref)) or ""
        if not token.startswith("access-sandbox-"):
            raise PlaidSandboxError(
                "The named token is absent or not a sandbox access "
                "token; refusing before any call.")
        return token

    def _account(self, account_ref) -> str:
        if account_ref is not None and account_ref not in _adapter_refs(
                "account", self._account_id):
            raise PlaidSandboxError(
                "The adapter account ref does not name the configured "
                "sandbox account; refusing rather than guessing.")
        return self._account_id

    def _post(self, path: str, payload: dict, *, write=False) -> dict:
        url = SANDBOX_BASE + path
        headers = {"PLAID-CLIENT-ID": self._client_id,
                   "PLAID-SECRET": self._secret,
                   "Plaid-Version": "2020-09-14"}
        try:
            status, body = self._transport(
                "POST", url, headers, payload, self._timeout)
        except Exception as exc:  # timeout/network: may have executed
            raise PlaidSandboxUnknown(
                f"{path} outcome unknown ({type(exc).__name__}); "
                "no blind resend.") from None
        if status in _REJECTED_HTTP:
            code = body.get("error_code") if isinstance(body, dict) else None
            raise PlaidSandboxRejected(
                f"{path} rejected HTTP {status}"
                + (f" {code}" if isinstance(code, str) else "") + ".")
        if status != 200 or not isinstance(body, dict):
            raise PlaidSandboxUnknown(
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

    # -- Transfer writes ----------------------------------------------------
    def authorize(self, *, idempotency_key, amount_cents, direction=None,
                  token_secret_ref=None, account_ref=None, **_refs):
        if direction is not None and direction != self._DIRECTION:
            raise PlaidSandboxError(
                "Direction does not match this hard-coded client.")
        body = self._post("/transfer/authorization/create", {
            "access_token": self._token(token_secret_ref),
            "account_id": self._account(account_ref),
            "type": self._TYPE, "network": "ach",
            "amount": _amount(amount_cents),
            "ach_class": self._ach_class,
            "user": {"legal_name": self._legal_name},
            "idempotency_key": _provider_key(idempotency_key),
        }, write=True)
        auth = body.get("authorization")
        if not isinstance(auth, dict) or auth.get("decision") not in (
                "approved", "declined", "user_action_required") \
                or not isinstance(auth.get("id"), str) or not auth["id"]:
            raise PlaidSandboxUnknown(
                "Authorization response malformed; outcome unknown.")
        for ref in _adapter_refs("provider-authorization", auth["id"]):
            self._authorizations[ref] = auth["id"]
        # user_action_required is not approval: adapters decline it.
        return {"decision": auth["decision"],
                "authorization_id": auth["id"]}

    def create_transfer(self, *, amount_cents, provider_authorization_ref,
                        direction=None, token_secret_ref=None,
                        account_ref=None, idempotency_key=None, **_refs):
        if direction is not None and direction != self._DIRECTION:
            raise PlaidSandboxError(
                "Direction does not match this hard-coded client.")
        authorization_id = self._authorizations.get(
            provider_authorization_ref)
        if not authorization_id:
            # Never invent a second authorization to get around a
            # restart: the same deterministic authorize key must be
            # replayed by the adapter first (48-hour Plaid key life).
            raise PlaidSandboxUnknown(
                "Authorization not in this process; replay the same "
                "deterministic authorize key, never a new transfer.")
        body = self._post("/transfer/create", {
            "access_token": self._token(token_secret_ref),
            "account_id": self._account(account_ref),
            "authorization_id": authorization_id,
            "amount": _amount(amount_cents),
            "description": "Blaze sandbox",
        }, write=True)
        return self._evidence(body.get("transfer"), amount_cents)

    # -- Evidence reads -----------------------------------------------------
    def _evidence(self, transfer, expected_cents=None) -> dict:
        if not isinstance(transfer, dict) \
                or not isinstance(transfer.get("id"), str) \
                or transfer.get("status") not in _STATUSES \
                or transfer.get("type") != self._TYPE \
                or transfer.get("network") != "ach":
            raise PlaidSandboxUnknown(
                "Transfer evidence malformed or wrong direction/network.")
        cents = _cents(transfer.get("amount"))
        if cents is None or (expected_cents is not None
                             and cents != expected_cents):
            raise PlaidSandboxUnknown("Transfer amount mismatch.")
        for ref in _adapter_refs("transfer", transfer["id"]):
            self._transfers[ref] = transfer["id"]
        reason = transfer.get("failure_reason") or {}
        code = str(reason.get("ach_return_code")
                   or reason.get("failure_code") or "").strip().upper() \
            if isinstance(reason, dict) else ""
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
            raise PlaidSandboxUnknown("Event sync response malformed.")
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
                if raw and transfer_ref in _adapter_refs("transfer", raw):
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
            raise PlaidSandboxUnknown(
                "Transfer ref not found in bounded event sync; "
                "evidence unknown, nothing guessed.")
        body = self._post("/transfer/get", {"transfer_id": transfer_id})
        return self._evidence(body.get("transfer"))


class SandboxAchDebitClient(_SandboxAchClient):
    """ACH debit only: external sandbox account -> Plaid Ledger."""

    _TYPE, _DIRECTION = "debit", "ach_debit_to_mercury"
    _ACH_CLASSES = ("ccd", "ppd", "tel", "web")
    _CLASS_ENV = "PLAID_TRANSFER_SANDBOX_DEBIT_ACH_CLASS"


class SandboxAchCreditClient(_SandboxAchClient):
    """ACH credit only: Plaid Ledger -> external sandbox account."""

    _TYPE, _DIRECTION = "credit", "ach_credit"
    _ACH_CLASSES = ("ccd", "ppd")
    _CLASS_ENV = "PLAID_TRANSFER_SANDBOX_CREDIT_ACH_CLASS"


def status() -> dict:
    """Configuration only; zero provider calls, no values."""
    return {
        "plaid_transfer_sandbox": "sandbox_only_proof_client",
        "enabled": (os.getenv(GATE) or "").strip().lower() == "true",
        "host": SANDBOX_BASE, "production_refused": True,
        "aggregator_wired": False, "directions": ["ach_debit", "ach_credit"],
        "rtp": False, "provider_calls": 0,
        "detail": "Adapter-compatible Sandbox client; production "
                  "stages stay client-less and gates/caps unchanged. "
                  "Real Sandbox proof needs Meg's sandbox credentials "
                  "entered securely on the host."}
