"""HTTP client for the Sequence Platform API.

Sequence (https://www.getsequence.io) is an API for money
movement built for agents: the account holder describes how money
should flow as RULES inside Sequence, and an agent triggers those
rules over Sequence's API; Sequence executes the transfer on real
banking rails (external transfers run over ACH) and enforces the
rule's caps server-side. Sequence is the execution layer, not the
brain and not the bank (see the README's Sequence section).

This client targets the VERIFIED Platform API (re-pointed
2026-12-31 from the earlier unverified /api/v1 surface, after a
live read-only verification against Meg's real account):

  - Base URL: https://api.getsequence.io/platform/v1
    (SEQUENCE_BASE_URL host config; the path layout below is
    relative to that base).
  - Auth: a scoped API key in the Authorization header
    ("Bearer <key>"); the key is host-only config
    (SEQUENCE_API_KEY) and never appears in code, logs, or
    responses.
  - Every response wraps its payload in an envelope:
    {"data": ..., "requestId": ...}. List endpoints return
    data = {"items": [...], "pagination": {...}}.

Endpoints used:

  - POST /rules/{rule_id}/trigger
                           fire one rule NOW (a manual trigger).
                           This rail never waits for an
                           incoming-funds event: the push happens
                           when the injector calls the trigger.
                           Per the public OpenAPI spec
                           (GET /platform/openapi.json), the
                           request body is a TriggerRuleRequest:
                           {"executeAmount": <cents>} injects the
                           amount as the execution's
                           TRANSFER_AMOUNT; the rule's own actions
                           decide what actually moves. Success is
                           202 with data = {"executionId",
                           "status", "holdReason"}; execution
                           statuses are EXECUTED / PARTIAL /
                           IN_PROGRESS / FAILED / APPROVAL_PENDING
                           / ON_HOLD / APPROVAL_DENIED. The
                           Idempotency-Key header (spec: at most
                           36 chars, returned as the original
                           response when replayed within 24 hours)
                           carries the caller's stable key, derived
                           from the master key, so a replayed
                           trigger is the same Sequence operation.
                           A 400 with IDEMPOTENCY_KEY_MISMATCH and
                           the other definite 4xx are rejections; a
                           409 means an execution with the same key
                           is still in flight (ambiguous here,
                           never blindly resent).
  - POST /transfers      create one transfer between two of the
                           account holder's own Sequence accounts.
                           Body (OpenAPI CreateTransferRequest):
                           {"sourceAccountId", "destinationAccountId",
                           "amountInCents" (integer, minimum 100),
                           optional "description" (a <=10-char ACH
                           label -- never sent by this client),
                           optional "simulation" (boolean dry-run
                           flag)}. This is the push rail's DIRECT
                           path, used when no rule id is configured:
                           the source is the configured source pod
                           and the destination is the configured
                           destination account id (host config only;
                           no default, no fallback). Same failure
                           semantics as the trigger: definite 4xx is
                           ProviderDefinite, timeout / 409 / 429 /
                           5xx / malformed success is
                           ProviderAmbiguous, and the
                           Idempotency-Key header carries the same
                           derived, 36-char-capped leg key.
  - GET  /accounts       account summaries (no balances).
    GET  /accounts/{id}  one account WITH its balance object:
                           balance = {"balanceInCents",
                           "availableBalanceInCents",
                           "holdInCents", ...} (balanceInCents
                           can be null when balance data is in an
                           error state -- the mirror refuses such
                           a snapshot rather than guessing).
    GET  /accounts/{id}/history
                           READ-ONLY account history (evidence).
    GET  /rules          rule summaries: {"id", "name",
                           "description", "status" ("ENABLED" /
                           "DISABLED"), "isSupported", ...}.
                           Reads used by injector/sequence/
                           mirror.py only, plus rule inspection.

For the rule trigger, the destination is configured INSIDE the
Sequence rule (the linked Chase account). For a direct transfer,
the source and destination are Sequence account ids held in host
config -- the destination id has no default and no fallback, and
is the Chase ••9804 account's id once that account is linked.
Either way this client sends no bank account or routing number
in any request -- the Platform API only ever returns those
masked, and nothing here reads them.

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

# Response fields that can carry the trigger execution's
# identifier. On the Platform API the id is data.executionId;
# trigger_rule() normalizes it into every alias below, and a
# success body without one is malformed evidence (ambiguous on a
# write: the trigger may have fired).
RUN_ID_FIELDS = ("executionId", "execution_id", "id", "run_id",
                 "rule_run_id", "transfer_id")

# Response fields that can carry a created transfer's identifier.
# create_transfer() normalizes it into every alias below, and a
# success body without one is malformed evidence (ambiguous on a
# write: the transfer may exist).
TRANSFER_ID_FIELDS = ("id", "transferId", "transfer_id")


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


def _envelope_data(text, what):
    """Unwrap the Platform envelope {"data": ..., "requestId": ...}
    for a READ. A malformed read is a Refusal before any write."""
    try:
        data = json.loads(text)
    except Exception:
        raise Refusal("sequence_malformed",
                      f"Malformed Sequence {what} response", 502)
    if not isinstance(data, dict) or "data" not in data:
        raise Refusal("sequence_malformed",
                      f"Sequence {what} response carries no data "
                      f"envelope", 502)
    return data["data"]


def _items(text, what):
    data = _envelope_data(text, what)
    if not isinstance(data, dict) \
            or not isinstance(data.get("items"), list):
        raise Refusal("sequence_malformed",
                      f"Sequence {what} response carries no item "
                      f"list", 502)
    return data["items"]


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
        """POST /rules/{rule_id}/trigger on the Platform base.
        Returns the run object normalized to
        {"id", "execution_id", "executionId", "status"} from the
        202 envelope's data. The Idempotency-Key header carries the
        stable derived leg key, so a replayed trigger is the same
        Sequence operation, never a second rule firing. The spec
        caps the header at 36 characters while core.derive_key
        returns 50, so the header carries the derived key's first
        36 characters -- still a stable, deterministic function of
        the master key."""
        text = self._call(
            "POST", f"/rules/{self.cfg.sequence_rule_id}/trigger",
            body=body, write=True,
            idempotency_key=idempotency_key[:36])
        try:
            payload = json.loads(text)
        except Exception:
            raise ProviderAmbiguous(
                "Malformed Sequence trigger response")
        data = payload.get("data") if isinstance(payload, dict) \
            else None
        if not isinstance(data, dict):
            raise ProviderAmbiguous(
                "Malformed Sequence trigger evidence: no data "
                "envelope")
        execution_id = data.get("executionId")
        if not isinstance(execution_id, str) or not execution_id:
            raise ProviderAmbiguous(
                "Malformed Sequence trigger evidence: no execution "
                "id")
        status = data.get("status")
        return {"id": execution_id,
                "execution_id": execution_id,
                "executionId": execution_id,
                "status": status if isinstance(status, str) else ""}

    # -- direct transfer (the other write) ------------------------------
    def create_transfer(self, body, *, idempotency_key):
        """POST /transfers on the Platform base. Returns the
        transfer object normalized to {"id", "transfer_id",
        "status"} from the envelope's data. The Idempotency-Key
        header carries the stable derived leg key under the same
        36-character spec cap as the rule trigger, so a replayed
        create is the same Sequence operation, never a second
        transfer."""
        text = self._call("POST", "/transfers", body=body,
                          write=True,
                          idempotency_key=idempotency_key[:36])
        try:
            payload = json.loads(text)
        except Exception:
            raise ProviderAmbiguous(
                "Malformed Sequence transfer response")
        data = payload.get("data") if isinstance(payload, dict) \
            else None
        if not isinstance(data, dict):
            raise ProviderAmbiguous(
                "Malformed Sequence transfer evidence: no data "
                "envelope")
        transfer_id = next(
            (data[f] for f in TRANSFER_ID_FIELDS
             if isinstance(data.get(f), str) and data[f]), None)
        if transfer_id is None:
            raise ProviderAmbiguous(
                "Malformed Sequence transfer evidence: no transfer "
                "id")
        status = data.get("status")
        return {"id": transfer_id,
                "transfer_id": transfer_id,
                "status": status if isinstance(status, str) else ""}

    # -- reads (mirror + inspection) --------------------------------------
    def get_json(self, path):
        """GET one Platform API path and return the parsed JSON.
        Read-only; a failure is a Refusal before any write."""
        text = self._call("GET", path)
        try:
            return json.loads(text)
        except Exception:
            raise Refusal("sequence_malformed",
                          "Malformed Sequence read response", 502)

    def list_account_summaries(self):
        """GET /accounts -> the raw account summary dicts
        (id, name, type, institutionName, beneficiaryName,
        canBeSource, canBeDestination, externalAccountType,
        createdAt, updatedAt). Summaries carry NO balance; use
        get_account() for the balance-bearing detail."""
        return _items(self._call("GET", "/accounts"), "accounts")

    def get_account(self, account_id):
        """GET /accounts/{id} -> the full account dict, including
        its balance object ({"balanceInCents",
        "availableBalanceInCents", "holdInCents", ...}) or a null
        balance when Sequence has no balance data for it."""
        data = _envelope_data(
            self._call("GET", f"/accounts/{account_id}"), "account")
        if not isinstance(data, dict):
            raise Refusal("sequence_malformed",
                          "Sequence account response is not an "
                          "object", 502)
        return data

    def list_rules(self):
        """GET /rules -> the raw rule summary dicts (id, name,
        description, status, isSupported, createdAt, updatedAt).
        Read-only inspection; triggering stays in trigger_rule()."""
        return _items(self._call("GET", "/rules"), "rules")
