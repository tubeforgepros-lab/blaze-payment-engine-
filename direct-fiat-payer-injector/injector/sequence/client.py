"""HTTP client for the Sequence API.

Sequence (https://www.getsequence.io) is an API for money
movement built for agents: the account holder describes how money
should flow as RULES inside Sequence, and an agent triggers those
rules over Sequence's API; Sequence executes the transfer on real
banking rails (external transfers run over ACH) and enforces the
rule's caps server-side. Sequence is the execution layer, not the
brain and not the bank (see the README's Sequence section).

Endpoints used:

  - POST /api/v1/rules/{rule_id}/trigger
                           fire one rule NOW (a MANUAL trigger).
                           This rail never waits for an
                           incoming-funds event: the push happens
                           when the injector calls the trigger.
                           The Idempotency-Key header carries the
                           caller's stable key, derived from the
                           master key, so a replayed trigger is the
                           same Sequence operation.
  - GET  /api/v1/accounts, GET /api/v1/accounts/{id}/transactions
                           READ-ONLY account mirror reads (used by
                           injector/sequence/mirror.py only).

Authentication is a scoped API key in the Authorization header
("Bearer <key>"); the key is host-only config (SEQUENCE_API_KEY)
and never appears in code, logs, or responses. The destination is
configured INSIDE the Sequence rule (the linked Chase ••9804
account); this client sends no bank account or routing number in
any request -- the destination travels as a label only.

Failure semantics match injector/hyperswitch/client.py and
injector/straddle.py: a definite 4xx on a write is
ProviderDefinite (the trigger was rejected; the caller lands
FAILED); timeout / network / 409 / 429 / 5xx / malformed success
on a write is ProviderAmbiguous and the caller blocks in UNKNOWN
-- a trigger is never blindly resent. Reads fail as Refusal
before any write.
"""
import json, socket, urllib.error, urllib.request

from ..errors import ProviderAmbiguous, ProviderDefinite, Refusal

REJECTED_HTTP = {400, 401, 403, 404, 422}

# Response fields that can carry the trigger run's identifier. The
# run id is the provider transaction id the adapter reports; a
# success body without one is malformed evidence (ambiguous on a
# write: the trigger may have fired).
RUN_ID_FIELDS = ("id", "run_id", "rule_run_id", "execution_id",
                 "transfer_id")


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
    the raw body truncated. Carries the provider's code/message
    only -- never request data."""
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


class SequenceClient:
    def __init__(self, cfg, timeout=15, transport=None):
        self.cfg = cfg
        self.timeout = timeout
        self.base = cfg.sequence_base_url.rstrip("/")
        self._transport = transport or _default_transport

    # -- transport ------------------------------------------------------
    def _call(self, method, path, body=None, write=False,
              idempotency_key=None):
        hdrs = {"Accept": "application/json",
                "Authorization": f"Bearer {self.cfg.sequence_api_key}"}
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
                    f"network/timeout during Sequence write: "
                    f"{type(e).__name__}")
            raise Refusal("sequence_unreachable",
                          "Sequence read failed before any write", 502)
        if write and status in REJECTED_HTTP:
            raise ProviderDefinite(
                f"Sequence rejected with {status}: "
                f"{_error_text(text)}", status)
        if status < 200 or status >= 300:
            if write:
                raise ProviderAmbiguous(
                    f"Sequence {status} during write")
            raise Refusal("sequence_unreachable",
                          f"Sequence read returned {status} before "
                          f"any write", 502)
        return text

    # -- rule trigger (the write) ---------------------------------------
    def trigger_rule(self, body, *, idempotency_key):
        """POST /api/v1/rules/{rule_id}/trigger. Returns the
        validated run object. The Idempotency-Key header carries the
        stable derived leg key, so a replayed trigger is the same
        Sequence operation, never a second rule firing."""
        text = self._call(
            "POST", f"/api/v1/rules/{self.cfg.sequence_rule_id}/trigger",
            body=body, write=True, idempotency_key=idempotency_key)
        try:
            data = json.loads(text)
        except Exception:
            raise ProviderAmbiguous(
                "Malformed Sequence trigger response")
        run_id = None
        if isinstance(data, dict):
            for field in RUN_ID_FIELDS:
                if isinstance(data.get(field), str) and data[field]:
                    run_id = data[field]
                    break
        if run_id is None:
            raise ProviderAmbiguous(
                "Malformed Sequence trigger evidence: no run id")
        return data

    # -- reads (mirror only) ---------------------------------------------
    def get_json(self, path):
        """GET one Sequence API path and return the parsed JSON.
        Read-only; a failure is a Refusal before any write."""
        text = self._call("GET", path)
        try:
            return json.loads(text)
        except Exception:
            raise Refusal("sequence_malformed",
                          "Malformed Sequence read response", 502)
