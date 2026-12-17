"""Wise payout SANDBOX client for payer_injector's ``wise_payout`` rail.

A proof client, not a production rail and not aggregator wiring:

- The base is hard-coded to ``https://api.wise-sandbox.com/2026Q4``.
  There is no base-URL or environment parameter to point elsewhere
  (production is ``https://api.wise.com/2026Q4`` and is refused by
  construction); a non-sandbox ``WISE_ENV`` or a missing explicit
  ``WISE_PAYOUT_SANDBOX_CLIENT_ENABLED=true`` gate refuses before any
  HTTP call. ``worker_aggregator.py`` deliberately does not import
  this module: the production payer stage stays client-less, every
  gate stays false, and the $1 caps are unchanged. A sandbox proof
  injects this client directly, in a throwaway process.
- USD to USD only, one configured business profile and one recipient.
  Their raw IDs exist only in host environment names and must
  hash-match the payer authorization's hashed wise-profile/recipient
  refs, or the call refuses rather than guessing. The personal API
  token is resolved per call from the authorization's secret-store
  NAME. No raw ID, token or response body is stored, logged or put in
  an exception; raw provider IDs needed to finish a sequence live in
  process memory keyed by hashed refs, and the only IDs returned are
  the ones payer_injector immediately hashes.
- Official Wise sequence, collapsed into the payer adapter shape:
  ``authorize`` creates a quote (BALANCE payment option, disabled
  check, Decimal fee/total/expiry validation -- floats are refused,
  ``amount_cents`` is the TOTAL source debit including the fee);
  ``create_transfer`` checks transfer requirements, creates the
  transfer under a deterministic UUIDv5 ``customerTransactionId``
  derived from the payer action key, then funds it from BALANCE.
  Funding ``COMPLETED`` is the only success, ``REJECTED`` is a
  definite rejection, and ``CREATED``, a timeout, 429, 5xx, 409 or a
  malformed body is unknown. A 403 on a write (SCA,
  ``x-2fa-approval``) is approval-required: the payer blocks it as
  UNKNOWN, never success and never a blind retry. This client itself
  never retries a write; an in-process replay returns the cached
  result and a restart replay reuses the same UUID, so Wise's own
  idempotency names the same transfer, never a fresh one.
- ``get_transfer`` is evidence only and is honest about what Wise
  knows: ``incoming_payment_waiting`` / ``processing`` /
  ``funds_converted`` / ``outgoing_payment_sent`` / ``bounced_back``
  / ``cancelled`` are all "pending" -- outgoing sent is NOT
  beneficiary settlement, and a cancellation after completed funding
  is not definite failure until the money is back. Only
  ``funds_refunded`` is "returned". This client therefore never says
  "settled"; settlement needs beneficiary/Mercury-side proof that
  does not exist in this slice.

The deployed TubeForge banker Wise code was evidence only and was NOT
transplanted: it ignored funding REJECTED, settled immediately, used
a non-UUID customerTransactionId, retried with fresh quotes, invented
a pool and had no status/SCA handling. Funding-model honesty: Wise
funds from a Wise balance, while the payer's Mercury hold is only an
accounting constraint; live Wise-balance funding/reconciliation and
Mercury top-up accounting must be designed and approved before any
live wiring (WISE_PAYOUT.md). No real Wise call has been made by this
code in this repo; tests inject a mock transport and a socket guard
would catch escape. Exact 2026Q4 path/field spellings below are to be
confirmed by the sandbox proof steps in WISE_PAYOUT.md before any
reliance -- mocks prove our state machine, not Wise.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

from payer_injector import PayerApprovalRequired, PayerProviderRejected

SANDBOX_BASE = "https://api.wise-sandbox.com/2026Q4"
GATE = "WISE_PAYOUT_SANDBOX_CLIENT_ENABLED"
_SECRET_REF = re.compile(r"[A-Z][A-Z0-9_]{2,80}")
# Definite non-execution only. 403 may be SCA, 409/429/5xx may hide a
# created object, so none of those is ever a rejection here.
_REJECTED_HTTP = {400, 401, 404, 422}
_STATUS = {
    "incoming_payment_waiting": "pending", "processing": "pending",
    "funds_converted": "pending",
    # Sent by Wise is not received by the beneficiary.
    "outgoing_payment_sent": "pending",
    # On its way back / stopped, but the money is not proven back yet.
    "bounced_back": "pending", "cancelled": "pending",
    "canceled": "pending",
    "funds_refunded": "returned"}
_LIST_PAGES = 5            # bounded restart scan: 5 x 100 transfers


class WiseSandboxError(Exception):
    """Refused before any HTTP call (gate, env, refs, direction)."""


class WiseSandboxRejected(PayerProviderRejected):
    """Wise definitely did not execute. Label and code only, no body."""


class WiseSandboxUnknown(Exception):
    """Timeout / network / 429 / 5xx / malformed: outcome unknown.
    Callers must block or mark UNKNOWN, never blindly resend."""

    def __init__(self, message="", *, transfer_id=None):
        super().__init__(message)
        self.transfer_id = transfer_id


class WiseApprovalRequired(PayerApprovalRequired):
    """SCA challenge on a write (403, x-2fa-approval). Blocking
    UNKNOWN in the payer; a human approves/resolves, code never does."""


def _ref(kind: str, value) -> str:
    """payer_injector's hashed ref for one raw Wise identifier."""
    return hashlib.sha256(
        f"blaze-payer:{kind}:{value}".encode()).hexdigest()[:32]


def _decimal(value) -> Decimal | None:
    if isinstance(value, (bool, float)) or value is None:
        return None        # money is Decimal/str/int here, never float
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None


def _cents(value) -> int | None:
    amount = _decimal(value)
    if amount is None:
        return None
    cents = amount * 100
    return int(cents) if cents == cents.to_integral_value() else None


def _amount(cents) -> Decimal:
    if isinstance(cents, bool) or not isinstance(cents, int) or cents <= 0:
        raise WiseSandboxError("amount_cents must be a positive integer.")
    return Decimal(cents) / 100


def customer_transaction_id(idempotency_key) -> str:
    """Deterministic UUIDv5 from the payer action key: the same payout
    always names the same Wise transfer, across processes."""
    key = str(idempotency_key or "")
    if not key:
        raise WiseSandboxError("An idempotency key is required.")
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"blaze-wise-payout:{key}"))


def _json_dumps(value) -> str:
    """JSON with Decimal as a raw number (json.dumps cannot, and a
    float round-trip for money is exactly what this module refuses)."""
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, dict):
        return "{" + ",".join(
            f"{json.dumps(str(k))}:{_json_dumps(v)}"
            for k, v in value.items()) + "}"
    if isinstance(value, (list, tuple)):
        return "[" + ",".join(_json_dumps(v) for v in value) + "]"
    return json.dumps(value)


def _urllib_transport(method, url, headers, payload, timeout):
    request = urllib.request.Request(
        url, method=method,
        data=_json_dumps(payload).encode() if payload is not None else None,
        headers={**headers, "Content-Type": "application/json",
                 "Accept": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return (response.status,
                    json.loads(response.read() or b"{}",
                               parse_float=Decimal),
                    {k.lower(): v for k, v in response.headers.items()})
    except urllib.error.HTTPError as exc:
        try:
            body = json.loads(exc.read() or b"{}", parse_float=Decimal)
        except Exception:
            body = {}
        return (exc.code, body,
                {k.lower(): v for k, v in (exc.headers or {}).items()})


class SandboxWisePayoutClient:
    """One sandbox business profile, one recipient, USD to USD.

    Implements exactly payer_injector's Wise adapter protocol:
    ``authorize`` (quote), ``create_transfer`` (requirements + create
    + BALANCE funding, collapsed) and ``get_transfer`` (evidence).
    No balance/verify call is offered: Wise-balance funding and
    reconciliation are the undesigned live blocker, not a method to
    improvise here.
    """

    def __init__(self, *, transport=None, timeout=15.0):
        if (os.getenv(GATE) or "").strip().lower() != "true":
            raise WiseSandboxError(
                f"{GATE} is not true; the sandbox client stays off.")
        env = (os.getenv("WISE_ENV") or "sandbox").strip().lower()
        if env != "sandbox":
            raise WiseSandboxError(
                "WISE_ENV is not sandbox; this client hard-refuses "
                "every other environment and host.")
        self._profile_id = os.getenv("WISE_SANDBOX_PROFILE_ID") or ""
        self._recipient_id = os.getenv("WISE_SANDBOX_RECIPIENT_ID") or ""
        if not (self._profile_id and self._recipient_id):
            raise WiseSandboxError(
                "Sandbox profile/recipient env names must be set on "
                "the host; values are never read here beyond presence "
                "and hash-matching.")
        self._base = SANDBOX_BASE
        self._transport = transport or _urllib_transport
        self._timeout = timeout
        # Process memory only, never persisted or logged: hashed quote
        # ref -> quote, hashed transfer ref -> raw ID, and completed
        # customerTransactionIds so an in-process replay writes zero
        # times. A restart re-quotes before any write (the payer only
        # replays pre-SUBMITTING work) and re-finds transfers by a
        # bounded list scan.
        self._quotes: dict[str, dict] = {}
        self._transfers: dict[str, str] = {}
        self._completed: dict[str, dict] = {}

    # -- boundary helpers -------------------------------------------------
    def _token(self, token_secret_ref) -> str:
        if not token_secret_ref or not _SECRET_REF.fullmatch(
                str(token_secret_ref)):
            raise WiseSandboxError(
                "token_secret_ref must be a secret-store/environment "
                "NAME, never a value.")
        token = os.getenv(str(token_secret_ref)) or ""
        if not token:
            raise WiseSandboxError(
                "The named Wise sandbox token is absent; refusing "
                "before any call.")
        return token

    def _check_refs(self, wise_profile_ref, wise_recipient_ref) -> None:
        if wise_profile_ref is not None and wise_profile_ref != _ref(
                "wise-profile", self._profile_id):
            raise WiseSandboxError(
                "The authorization profile ref does not name the "
                "configured sandbox profile; refusing, not guessing.")
        if wise_recipient_ref is not None and wise_recipient_ref != _ref(
                "wise-recipient", self._recipient_id):
            raise WiseSandboxError(
                "The authorization recipient ref does not name the "
                "configured sandbox recipient; refusing, not guessing.")

    @staticmethod
    def _check_direction(direction, currency) -> None:
        if direction is not None and direction != "wise_payout":
            raise WiseSandboxError("Direction is not this hard-coded rail.")
        if currency is not None and currency != "USD":
            raise WiseSandboxError("This slice is USD to USD only.")

    def _request(self, method, path, payload, token, *, label,
                 write=False):
        # Errors carry the label, never the path: paths contain raw IDs.
        try:
            result = self._transport(
                method, self._base + path,
                {"Authorization": f"Bearer {token}"}, payload,
                self._timeout)
        except Exception as exc:  # timeout/network: may have executed
            raise WiseSandboxUnknown(
                f"{label} outcome unknown ({type(exc).__name__}); "
                "no blind resend.") from None
        status, body = result[0], result[1]
        headers = {str(k).lower(): v for k, v in result[2].items()} \
            if len(result) > 2 and isinstance(result[2], dict) else {}
        if status == 403 and write:
            raise WiseApprovalRequired(
                f"{label} needs SCA/approval (HTTP 403"
                + (", x-2fa-approval" if "x-2fa-approval" in headers
                   else "") + "); blocking, never a blind retry.")
        if status in _REJECTED_HTTP:
            raise WiseSandboxRejected(f"{label} rejected HTTP {status}.")
        if not 200 <= status < 300 or not isinstance(body, (dict, list)):
            raise WiseSandboxUnknown(
                f"{label} outcome unknown (HTTP {status}); "
                "no blind resend." if write else
                f"{label} evidence unavailable (HTTP {status}).")
        return body

    # -- Quote (moves no money) -------------------------------------------
    def authorize(self, *, idempotency_key, amount_cents, direction=None,
                  currency=None, token_secret_ref=None,
                  wise_profile_ref=None, wise_recipient_ref=None, **_refs):
        self._check_direction(direction, currency)
        self._check_refs(wise_profile_ref, wise_recipient_ref)
        total = _amount(amount_cents)
        body = self._request(
            "POST", f"/profiles/{self._profile_id}/quotes",
            {"sourceCurrency": "USD", "targetCurrency": "USD",
             "sourceAmount": total, "payOut": "BANK_TRANSFER",
             "preferredPayIn": "BALANCE"},
            self._token(token_secret_ref), label="quote", write=True)
        if not isinstance(body, dict) \
                or not isinstance(body.get("id"), (str, int)) \
                or body.get("sourceCurrency", "USD") != "USD" \
                or body.get("targetCurrency", "USD") != "USD" \
                or _decimal(body.get("rate", 1)) != 1:
            raise WiseSandboxUnknown("Quote response malformed.")
        options = body.get("paymentOptions")
        option = next((o for o in options if isinstance(o, dict)
                       and o.get("payIn") == "BALANCE"), None) \
            if isinstance(options, list) else None
        if option is None:
            raise WiseSandboxUnknown("Quote has no BALANCE payment option.")
        if option.get("disabled"):
            raise WiseSandboxRejected(
                "BALANCE payment option is disabled for this quote.")
        fee_value = option.get("fee", body.get("fee"))
        if isinstance(fee_value, dict):
            fee_value = fee_value.get("total")
        total_cents = _cents(option.get("sourceAmount",
                                        body.get("sourceAmount")))
        target_cents = _cents(option.get("targetAmount",
                                         body.get("targetAmount")))
        fee_cents = _cents(fee_value)
        if None in (total_cents, target_cents, fee_cents):
            raise WiseSandboxUnknown(
                "Quote amounts malformed or not whole cents.")
        expiry_raw = next((body[k] for k in
                           ("expirationTime", "expiryTime", "expiresAt")
                           if body.get(k)), None)
        try:
            expiry = datetime.fromisoformat(
                str(expiry_raw).replace("Z", "+00:00"))
        except (TypeError, ValueError):
            raise WiseSandboxUnknown("Quote expiry malformed.") from None
        if expiry.tzinfo is None:
            expiry = expiry.replace(tzinfo=timezone.utc)
        if expiry <= datetime.now(timezone.utc):
            raise WiseSandboxRejected("Quote is already expired.")
        if total_cents != amount_cents or fee_cents < 0 \
                or target_cents <= 0 \
                or fee_cents + target_cents != total_cents:
            # amount_cents is the total debit including the fee; a
            # same-currency fee that eats it is a refusal, not a top-up.
            raise WiseSandboxRejected(
                "Quote total/fee/target do not match the exact total "
                "source debit requested.")
        quote = {"id": str(body["id"]), "total_cents": total_cents,
                 "fee_cents": fee_cents, "target_cents": target_cents}
        self._quotes[_ref("provider-authorization", quote["id"])] = quote
        return {"decision": "approved", "authorization_id": quote["id"],
                "currency": "USD", "total_cents": total_cents,
                "fee_cents": fee_cents, "target_cents": target_cents}

    # -- Create + fund, one collapsed write --------------------------------
    def create_transfer(self, *, idempotency_key, amount_cents,
                        provider_authorization_ref, direction=None,
                        currency=None, token_secret_ref=None,
                        wise_profile_ref=None, wise_recipient_ref=None,
                        fee_cents=None, target_cents=None, **_refs):
        self._check_direction(direction, currency)
        self._check_refs(wise_profile_ref, wise_recipient_ref)
        txn_id = customer_transaction_id(idempotency_key)
        if txn_id in self._completed:
            return dict(self._completed[txn_id])  # replay: zero writes
        quote = self._quotes.get(provider_authorization_ref)
        if quote is None:
            raise WiseSandboxUnknown(
                "Quote not in this process; re-quote before any write, "
                "never invent a transfer.")
        if amount_cents != quote["total_cents"] or (
                fee_cents is not None and fee_cents != quote["fee_cents"]) \
                or (target_cents is not None
                    and target_cents != quote["target_cents"]):
            raise WiseSandboxRejected(
                "Transfer amount does not match the validated quote.")
        token = self._token(token_secret_ref)
        recipient = int(self._recipient_id) \
            if self._recipient_id.isdigit() else self._recipient_id
        payload = {"targetAccount": recipient, "quoteUuid": quote["id"],
                   "customerTransactionId": txn_id,
                   "details": {"reference": "Blaze payout"}}
        requirements = self._request(
            "POST", "/transfer-requirements", payload, token,
            label="transfer_requirements")
        items = requirements if isinstance(requirements, list) else \
            requirements.get("requirements", [])
        if not isinstance(items, list):
            raise WiseSandboxUnknown("Requirements response malformed.")
        for item in items:
            if not isinstance(item, dict):
                raise WiseSandboxUnknown("Requirements response malformed.")
            fields = item.get("fields")
            required = [f.get("name") for f in fields
                        if isinstance(f, dict) and f.get("required")] \
                if isinstance(fields, list) else \
                (["<unnamed>"] if item.get("required") else [])
            if [name for name in required if name != "reference"]:
                # Unfilled required fields (purpose, source of funds,
                # ...) are an operator decision, never improvised.
                raise WiseSandboxRejected(
                    "Transfer requirements are not clean; refusing "
                    "before any transfer exists.")
        body = self._request("POST", "/transfers", payload, token,
                             label="transfer_create", write=True)
        if not isinstance(body, dict) \
                or not isinstance(body.get("id"), (str, int)):
            raise WiseSandboxUnknown("Transfer response malformed.")
        transfer_id = str(body["id"])
        self._transfers[_ref("transfer", transfer_id)] = transfer_id
        if _cents(body.get("sourceValue")) != quote["total_cents"] \
                or body.get("sourceCurrency", "USD") != "USD" \
                or str(body.get("status") or "").lower() not in _STATUS:
            raise WiseSandboxUnknown(
                "Created transfer evidence mismatched; not funding it.",
                transfer_id=transfer_id)
        try:
            funding = self._request(
                "POST", f"/profiles/{self._profile_id}/transfers/"
                        f"{transfer_id}/payments",
                {"type": "BALANCE"}, token, label="transfer_fund",
                write=True)
        except (WiseApprovalRequired, WiseSandboxUnknown) as exc:
            exc.transfer_id = transfer_id   # evidence for the human drill
            raise
        funding_status = str(funding.get("status") or "").upper() \
            if isinstance(funding, dict) else ""
        if funding_status == "REJECTED":
            # The unfunded transfer expires at Wise; no money moved.
            raise WiseSandboxRejected("BALANCE funding was REJECTED.")
        if funding_status != "COMPLETED":
            raise WiseSandboxUnknown(
                "Funding is not COMPLETED (CREATED or malformed); "
                "outcome unknown, no blind resend.",
                transfer_id=transfer_id)
        result = {"transfer_id": transfer_id, "status": "pending",
                  "amount_cents": quote["total_cents"]}
        self._completed[txn_id] = result
        return dict(result)

    # -- Evidence reads -----------------------------------------------------
    def _find_transfer_id(self, transfer_ref, token) -> str | None:
        if transfer_ref in self._transfers:
            return self._transfers[transfer_ref]
        for page in range(_LIST_PAGES):
            body = self._request(
                "GET", f"/transfers?profile={self._profile_id}"
                       f"&limit=100&offset={page * 100}", None, token,
                label="transfer_list")
            rows = body if isinstance(body, list) else \
                body.get("transfers", [])
            if not isinstance(rows, list):
                raise WiseSandboxUnknown("Transfer list malformed.")
            for row in rows:
                raw = row.get("id") if isinstance(row, dict) else None
                if isinstance(raw, (str, int)) and _ref(
                        "transfer", str(raw)) == transfer_ref:
                    self._transfers[transfer_ref] = str(raw)
                    return str(raw)
            if len(rows) < 100:
                return None
        return None  # bounded scan exhausted: unknown, never a guess

    def get_transfer(self, *, transfer_ref=None, idempotency_key=None,
                     token_secret_ref=None, wise_profile_ref=None,
                     wise_recipient_ref=None, **_refs):
        self._check_refs(wise_profile_ref, wise_recipient_ref)
        token = self._token(token_secret_ref)
        transfer_id = self._find_transfer_id(transfer_ref, token) \
            if transfer_ref else None
        if not transfer_id:
            raise WiseSandboxUnknown(
                "Transfer ref not found in the bounded list scan; "
                "evidence unknown, nothing guessed.")
        body = self._request("GET", f"/transfers/{transfer_id}", None,
                             token, label="transfer_get")
        wise_status = str(body.get("status") or "").lower() \
            if isinstance(body, dict) else ""
        cents = _cents(body.get("sourceValue")) \
            if isinstance(body, dict) else None
        if not isinstance(body, dict) or str(body.get("id")) != transfer_id \
                or wise_status not in _STATUS or cents is None \
                or body.get("sourceCurrency", "USD") != "USD":
            raise WiseSandboxUnknown("Transfer evidence malformed.")
        return {"transfer_id": transfer_id, "status": _STATUS[wise_status],
                "provider_status": wise_status, "amount_cents": cents}


def status() -> dict:
    """Configuration only; zero provider calls, no values."""
    return {
        "wise_payout_sandbox": "sandbox_only_proof_client",
        "enabled": (os.getenv(GATE) or "").strip().lower() == "true",
        "host": SANDBOX_BASE, "production_refused": True,
        "aggregator_wired": False, "currency": "USD",
        "amount_is_total_source_debit_incl_fee": True,
        "settlement_claimed": False, "provider_calls": 0,
        "detail": "Adapter-compatible Wise Sandbox client; production "
                  "stages stay client-less and gates/caps unchanged. "
                  "Real Sandbox proof needs a business sandbox "
                  "profile/recipient and Meg's token entered securely "
                  "on the host; see WISE_PAYOUT.md."}
