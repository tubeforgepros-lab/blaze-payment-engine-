"""HTTP client for the Lithic API (Payments + Financial Accounts).

Lithic (https://www.lithic.com) is a card-issuing and financial-
accounts platform: a PROGRAM holds financial accounts (OPERATING,
RESERVE, ISSUING) at Lithic's sponsor bank, tracked on Lithic's own
double-entry ledger, and moves money between those accounts and
external bank accounts over ACH through the Payments API. Lithic
is the execution layer and the account holder's bank leg -- it is
not a source of funds: its own ACH quick start funds the OPERATING
account by an ACH debit origination from the program's external
bank account ("prefund"), and pays out by an ACH credit
origination from it (see the README's Lithic section).

This client targets the API as documented at docs.lithic.com
(checked 2026-12-31):

  - Base URL: https://sandbox.lithic.com/v1 (sandbox) or
    https://api.lithic.com/v1 (production); LITHIC_BASE_URL host
    config selects it, defaulting to the sandbox.
  - Auth: the API key as the RAW value of the Authorization
    header -- no "Bearer" prefix, no Basic encoding. The key is
    host-only config (LITHIC_API_KEY) and never appears in code,
    logs, or responses.
  - List responses wrap their payload as {"data": [...],
    "has_more": ...}; single-object responses are the object
    itself (no envelope).

Endpoints used:

  - POST /payments       create one ACH origination between the
                           program's financial account and an
                           external bank account. Body (Create
                           Payment reference): {"type",
                           "method" ("ACH_NEXT_DAY" /
                           "ACH_SAME_DAY"), "method_attributes"
                           ({"sec_code": "CCD"} in the docs'
                           worked examples), "financial_account_token",
                           "external_bank_account_token",
                           "amount" (integer cents, >= 1),
                           "memo", "token"}. The reference
                           documents "token" as a CUSTOMER-PROVIDED
                           uuid that "will serve as an idempotency
                           token; this token will become the
                           transaction token" -- this client always
                           sends it, deterministically derived from
                           the master key (see service.py), AND
                           sends the derived key itself as the
                           Idempotency-Key header, so a replayed
                           create is the same Lithic operation on
                           both mechanisms. "type" is "COLLECTION"
                           for an ACH debit IN (external account ->
                           financial account) and "PAYMENT" for an
                           ACH credit OUT (financial account ->
                           external account), per the current ACH
                           Originations quick start's worked
                           examples (docs updated 2026-12-17).
                           NOTE: the credit type was named
                           "DISBURSEMENT" in older Lithic docs; the
                           current docs' create examples and the
                           API reference use "PAYMENT", and
                           "DISBURSEMENT" survives only inside the
                           unrelated MANAGEMENT_DISBURSEMENT
                           transaction category. This client
                           follows the current docs.
  - GET  /payments/{token}
                           retrieve one payment (the authoritative
                           status read). Payment object: {"token",
                           "status", "result", "amount",
                           "settled_amount", "pending_amount",
                           "currency", "direction", "events",
                           ...}; status is one of DECLINED /
                           EXPIRED / PENDING / SETTLED / VOIDED /
                           RETURNED / REVERSED (ACH Payment API
                           reference); origination events progress
                           ACH_ORIGINATION_INITIATED -> REVIEWED ->
                           SUBMITTED -> PROCESSED -> SETTLED ->
                           RELEASED.
  - POST /external_bank_accounts
                           enroll one external bank account
                           (owner, type, routing + account number,
                           verification_method "MICRO_DEPOSIT").
                           This is the ONE call in the package
                           whose body carries raw bank details, and
                           it is an ENROLLMENT step the host runs
                           deliberately (Meg enrolls her own
                           account); the push path itself only ever
                           sends the resulting token. Lithic then
                           sends two micro-deposits to the account.
  - POST /external_bank_accounts/{token}/micro_deposits
                           verify ownership with the two
                           micro-deposit amounts ({"micro_deposits":
                           ["19", "89"]} shape; in sandbox the
                           amounts are always 19 and 89).
  - GET  /financial_accounts
                           the program's financial accounts
                           ({"token", "type": OPERATING / RESERVE /
                           ISSUING / ..., "status", ...}). The list
                           also carries the program accounts' own
                           bank numbers -- this client never reads
                           or returns them; only token + type are
                           consumed (by the mirror).
  - GET  /financial_accounts/{token}/balances
                           the account's balance object(s):
                           {"available_amount", "pending_amount",
                           "total_amount", "currency",
                           "financial_account_token",
                           "financial_account_type", "created",
                           "updated", "last_transaction_token",
                           "last_transaction_event_token"}.
                           available = settled, released, spendable
                           funds; pending = in-process originations
                           (ACH debits are held in pending, default
                           two business days, before release into
                           available); total = available + pending.
                           Read by injector/lithic/mirror.py only.

Failure semantics match injector/hyperswitch/client.py and
injector/sequence/client.py: a definite 4xx on a write is
ProviderDefinite (the write was rejected; the caller lands
FAILED); timeout / network / 409 / 429 / 5xx / malformed success
on a write is ProviderAmbiguous and the caller blocks in UNKNOWN
-- a payment is never blindly resent (the derived Idempotency-Key
header and the deterministic body token make even a manual
recovery replay the same Lithic operation). Reads fail as
Refusal before any write.
"""
import json, socket, urllib.error, urllib.request

from ..errors import ProviderAmbiguous, ProviderDefinite, Refusal

REJECTED_HTTP = {400, 401, 403, 404, 422}

# Payment lifecycle statuses (ACH Payment API reference, checked
# 2026-12-31).
PAYMENT_STATUSES = {"PENDING", "SETTLED", "DECLINED", "EXPIRED",
                    "VOIDED", "RETURNED", "REVERSED"}


def _default_transport(method, url, body, headers, timeout):
    req = urllib.request.Request(url, method=method, data=body,
                                 headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode(errors="replace")


def _error_text(text):
    """The provider's error message from a JSON error body, else
    the raw body truncated. Carries the provider's message only --
    never request data (a request can hold bank details on the
    enrollment call, and errors are not echoed back into it)."""
    try:
        data = json.loads(text)
    except Exception:
        return text[:200]
    if isinstance(data, dict):
        err = data.get("error")
        if isinstance(err, dict):
            msg = err.get("message") or err.get("code")
            if isinstance(msg, str):
                return msg[:200]
        if isinstance(err, str):
            return err[:200]
        if isinstance(data.get("message"), str):
            return data["message"][:200]
    return text[:200]


class LithicClient:
    def __init__(self, cfg, timeout=15, transport=None):
        self.cfg = cfg
        self.timeout = timeout
        self.base = cfg.lithic_base_url.rstrip("/")
        self._transport = transport or _default_transport

    # -- transport ------------------------------------------------------
    def _call(self, method, path, body=None, write=False,
              idempotency_key=None):
        # Lithic auth: the API key is the RAW Authorization header
        # value -- no Bearer prefix, no Basic encoding.
        hdrs = {"Accept": "application/json",
                "Authorization": self.cfg.lithic_api_key}
        data = None
        if body is not None:
            data = json.dumps(body).encode()
            hdrs["Content-Type"] = "application/json"
        if idempotency_key:
            hdrs["Idempotency-Key"] = idempotency_key
        try:
            status, text = self._transport(method, self.base + path,
                                           data, hdrs, self.timeout)
        except (TimeoutError, socket.timeout, urllib.error.URLError,
                OSError) as e:
            if write:
                raise ProviderAmbiguous(
                    f"network/timeout during Lithic write: "
                    f"{type(e).__name__}")
            raise Refusal("lithic_unreachable",
                          "Lithic read failed before any write", 502)
        if write and status in REJECTED_HTTP:
            raise ProviderDefinite(
                f"Lithic rejected with {status}: "
                f"{_error_text(text)}", status)
        if status < 200 or status >= 300:
            if write:
                raise ProviderAmbiguous(
                    f"Lithic {status} during write")
            raise Refusal("lithic_unreachable",
                          f"Lithic read returned {status} before "
                          f"any write", 502)
        return text

    # -- validation -------------------------------------------------------
    @staticmethod
    def _payment(text, expected_cents=None, write=False):
        """Validate a payment object. Malformed evidence on a
        write is ProviderAmbiguous (the write may exist); on a
        read it is a Refusal before any write."""
        def bad(msg):
            if write:
                raise ProviderAmbiguous(msg)
            raise Refusal("lithic_malformed", msg, 502)
        try:
            data = json.loads(text)
        except Exception:
            bad("Malformed Lithic payment response")
        if (not isinstance(data, dict)
                or not isinstance(data.get("token"), str)
                or not data.get("token")
                or data.get("status") not in PAYMENT_STATUSES
                or data.get("currency") not in (None, "USD")
                or not isinstance(data.get("amount"), int)
                or isinstance(data.get("amount"), bool)):
            bad("Malformed Lithic payment evidence")
        if expected_cents is not None and data["amount"] != expected_cents:
            bad("Lithic payment amount does not match the command")
        return data

    @staticmethod
    def _external_bank_account(text, write=False):
        """Validate an external bank account object (token +
        verification state). The response also carries masked
        account fields; they are never read or propagated."""
        def bad(msg):
            if write:
                raise ProviderAmbiguous(msg)
            raise Refusal("lithic_malformed", msg, 502)
        try:
            data = json.loads(text)
        except Exception:
            bad("Malformed Lithic external bank account response")
        if (not isinstance(data, dict)
                or not isinstance(data.get("token"), str)
                or not data.get("token")):
            bad("Malformed Lithic external bank account evidence")
        return data

    def _data_list(self, text, what):
        """Unwrap a list response {"data": [...], "has_more": ...}
        for a READ. A malformed read is a Refusal before any
        write."""
        try:
            data = json.loads(text)
        except Exception:
            raise Refusal("lithic_malformed",
                          f"Malformed Lithic {what} response", 502)
        if not isinstance(data, dict) \
                or not isinstance(data.get("data"), list):
            raise Refusal("lithic_malformed",
                          f"Lithic {what} response carries no data "
                          f"list", 502)
        return data["data"]

    # -- payments (the push write + its authoritative read) ---------------
    def create_payment(self, body, *, idempotency_key):
        """POST /payments. Returns the validated payment object.
        The Idempotency-Key header carries the stable derived leg
        key, and the body's own "token" field carries the same
        key formatted as a uuid (Lithic's documented idempotency
        token), so a replayed create is the same Lithic operation,
        never a second payment."""
        text = self._call("POST", "/payments", body=body, write=True,
                          idempotency_key=idempotency_key)
        return self._payment(text, expected_cents=body.get("amount"),
                             write=True)

    def get_payment(self, payment_token):
        """GET /payments/{token}: the authoritative status read."""
        text = self._call("GET", f"/payments/{payment_token}")
        return self._payment(text)

    # -- external bank account enrollment (host-run setup writes) ---------
    def create_external_bank_account(self, body):
        """POST /external_bank_accounts with verification_method
        MICRO_DEPOSIT: enroll one external bank account. The body
        carries the account's routing + account number -- the one
        enrollment step where raw bank details exist, run
        deliberately by the host; nothing here logs or returns
        them."""
        text = self._call("POST", "/external_bank_accounts",
                          body=body, write=True)
        return self._external_bank_account(text, write=True)

    def verify_micro_deposits(self, eba_token, micro_deposits):
        """POST /external_bank_accounts/{token}/micro_deposits with
        {"micro_deposits": [<amount>, <amount>]} (integer cents as
        strings, per the docs; sandbox amounts are always 19 and
        89). Returns the account object with its verification
        state."""
        body = {"micro_deposits": [str(a) for a in micro_deposits]}
        text = self._call(
            "POST",
            f"/external_bank_accounts/{eba_token}/micro_deposits",
            body=body, write=True)
        return self._external_bank_account(text, write=True)

    # -- reads (mirror + inspection) --------------------------------------
    def list_financial_accounts(self):
        """GET /financial_accounts -> the raw account dicts. Only
        token + type are consumed by this codebase (the mirror);
        the program accounts' bank numbers in the payload are
        never read."""
        return self._data_list(self._call("GET", "/financial_accounts"),
                               "financial accounts")

    def get_balances(self, financial_account_token):
        """GET /financial_accounts/{token}/balances -> the raw
        balance dicts (available_amount / pending_amount /
        total_amount, integer cents). Read-only; used by the
        mirror."""
        return self._data_list(
            self._call(
                "GET",
                f"/financial_accounts/{financial_account_token}/balances"),
            "balances")
