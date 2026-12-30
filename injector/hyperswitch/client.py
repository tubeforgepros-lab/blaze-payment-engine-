"""HTTP client for the Hyperswitch Payouts API.

Hyperswitch (https://github.com/juspay/hyperswitch) is Juspay's
open-source (Apache License 2.0) payments orchestrator. Blaze runs
or points at its OWN Hyperswitch instance (self-hosted Community
edition, or Hyperswitch's sandbox at https://sandbox.hyperswitch.io)
and drives its Payouts API; Hyperswitch in turn routes each payout
through whichever payout provider account is connected inside it.
Hyperswitch itself never holds or originates funds -- it is the
switch, not the bank leg (see the README's Hyperswitch section).

Endpoints used, per Hyperswitch's Payouts API reference
(api-reference.hyperswitch.io/payouts, checked 2026-12-28):

  - POST /payouts/create   create a payout. With payout method
                           details (here: a payout_token for the
                           destination) plus "confirm": true,
                           Hyperswitch starts processing; with
                           "auto_fulfill": true it also fulfills
                           automatically once the payout reaches
                           requires_fulfillment, so the whole
                           create -> confirm -> fulfill lifecycle is
                           one call. The Idempotency-Key header
                           carries the caller's stable key:
                           Hyperswitch's own retry guidance is to
                           retrieve the payout before ever creating
                           another one for the same operation.
  - GET  /payouts/{payout_id}
                           retrieve one payout (the authoritative
                           status read; webhooks are notifications
                           only and route into this read).

Authentication is the merchant "api-key" header; the key is
host-only config (HYPERSWITCH_API_KEY) and never appears in code,
logs, or responses. Amounts are integer cents (Hyperswitch's
"amount" is in the currency's minor units). The destination is a
payout_token held in Hyperswitch's vault: raw bank account/routing
numbers never pass through this client.

Failure semantics match injector/straddle.py and injector/plaid.py:
a definite 4xx on a write is ProviderDefinite (the payout was
rejected; the caller lands FAILED); timeout / network / 409 / 429 /
5xx / malformed success on a write is ProviderAmbiguous and the
caller blocks in UNKNOWN -- a payout is never blindly resent (the
Idempotency-Key header carries the stable leg key derived from the
master key, so even a manual recovery replays the same Hyperswitch
operation). Reads fail as Refusal before any write.
"""
import json, socket, urllib.error, urllib.request

from ..errors import ProviderAmbiguous, ProviderDefinite, Refusal

# Hyperswitch payout lifecycle statuses (Payouts API reference,
# "Payout Lifecycle" + "Final Statuses", checked 2026-12-28).
PAYOUT_STATUSES = {
    "requires_payout_method_data", "requires_confirmation",
    "requires_fulfillment", "requires_review", "initiated",
    "pending", "processing",
    "success", "failed", "cancelled", "expired", "reversed",
    "not_permitted",
}
REJECTED_HTTP = {400, 401, 403, 404, 422}


def _default_transport(method, url, body, headers, timeout):
    req = urllib.request.Request(url, method=method, data=body,
                                 headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode(errors="replace")


def _error_text(text):
    """Hyperswitch's error message from a JSON error body, else the
    raw body truncated. Carries the provider's code/message only --
    never request data (the request holds a vault token reference,
    and errors are not echoed back into it anyway)."""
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


class HyperswitchClient:
    def __init__(self, cfg, timeout=15, transport=None):
        self.cfg = cfg
        self.timeout = timeout
        self.base = cfg.hyperswitch_base_url.rstrip("/")
        self._transport = transport or _default_transport

    # -- transport ------------------------------------------------------
    def _call(self, method, path, body=None, write=False,
              idempotency_key=None):
        hdrs = {"Accept": "application/json",
                "api-key": self.cfg.hyperswitch_api_key}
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
                    f"network/timeout during Hyperswitch write: "
                    f"{type(e).__name__}")
            raise Refusal("hyperswitch_unreachable",
                          "Hyperswitch read failed before any write", 502)
        if write and status in REJECTED_HTTP:
            raise ProviderDefinite(
                f"Hyperswitch rejected with {status}: "
                f"{_error_text(text)}", status)
        if status < 200 or status >= 300:
            if write:
                raise ProviderAmbiguous(
                    f"Hyperswitch {status} during write")
            raise Refusal("hyperswitch_unreachable",
                          f"Hyperswitch read returned {status} before "
                          f"any write", 502)
        return text

    @staticmethod
    def _payout(text, expected_cents=None, write=False):
        """Validate a payout object. Malformed evidence on a write is
        ProviderAmbiguous (the write may exist); on a read it is a
        Refusal before any write."""
        def bad(msg):
            if write:
                raise ProviderAmbiguous(msg)
            raise Refusal("hyperswitch_malformed", msg, 502)
        try:
            data = json.loads(text)
        except Exception:
            bad("Malformed Hyperswitch payout response")
        if (not isinstance(data, dict)
                or not isinstance(data.get("payout_id"), str)
                or data.get("status") not in PAYOUT_STATUSES
                or data.get("currency") not in (None, "USD")
                or not isinstance(data.get("amount"), int)
                or isinstance(data.get("amount"), bool)):
            bad("Malformed Hyperswitch payout evidence")
        if expected_cents is not None and data["amount"] != expected_cents:
            bad("Hyperswitch payout amount does not match the command")
        return data

    # -- payouts ---------------------------------------------------------
    def create_payout(self, body, *, idempotency_key):
        """POST /payouts/create. Returns the validated payout object.
        The Idempotency-Key header carries the stable derived leg
        key, so a replayed create is the same Hyperswitch operation,
        never a second payout."""
        text = self._call("POST", "/payouts/create", body=body,
                          write=True, idempotency_key=idempotency_key)
        return self._payout(text, expected_cents=body.get("amount"),
                            write=True)

    def get_payout(self, payout_id):
        """GET /payouts/{payout_id}: the authoritative status read."""
        text = self._call("GET", f"/payouts/{payout_id}")
        return self._payout(text)
