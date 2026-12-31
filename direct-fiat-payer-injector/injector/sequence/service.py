"""Sequence push service: fire once per master key, never resend.

This service is the Blaze-side half of the Sequence push rail. A
push executes through ONE of two Platform API writes, chosen by
host configuration (push() is the dispatcher):

  (a) RULE TRIGGER -- when SEQUENCE_RULE_ID is configured, the
      push fires that rule once per master idempotency key
      (POST /rules/{rule_id}/trigger). The trigger is a MANUAL
      trigger by design: the push fires on demand when the
      injector calls it -- it does NOT wait for any
      incoming-funds event in Sequence or anywhere else. The rule
      itself (its source account, its Chase ••9804 destination,
      its caps) is configured inside Sequence by the account
      holder; this service names the rule by its host-configured
      id and passes only the amount (the spec's executeAmount).
  (b) DIRECT TRANSFER -- when no rule id is configured, the push
      creates one transfer (POST /transfers) from the configured
      source pod account (SEQUENCE_SOURCE_ACCOUNT_ID) to the
      configured destination external account
      (SEQUENCE_DESTINATION_ACCOUNT_ID). The destination account
      id comes ONLY from that configuration: it has no default
      and no fallback, and it is set by the host to the Sequence
      id of the Chase ••9804 account once that account is linked.
      (The Chase account linked in Sequence today is a different
      account; nothing here may substitute it.)

SIMULATION (SEQUENCE_SIMULATION, default OFF): when on, both
writes carry the Platform API's simulation flag -- a dry run in
which Sequence moves no real money -- and the record is marked
simulation=True.

No bank account or routing number exists anywhere in this module,
its tests, or its fixtures.

Status mapping (Sequence Platform execution status -> this
codebase's status vocabulary). The trigger answers 202 with the
execution's status; the full enum (OpenAPI RuleExecutionStatus)
is EXECUTED / PARTIAL / IN_PROGRESS / FAILED / APPROVAL_PENDING
/ ON_HOLD / APPROVAL_DENIED:

  EXECUTED                                           -> SUCCEEDED (final)
  FAILED / APPROVAL_DENIED                           -> FAILED (final)
  PARTIAL (some transfers moved, some failed -- NOT a
    clean failure: money may have partly moved, so it
    is never reported as a definite failure),
  IN_PROGRESS / ON_HOLD / APPROVAL_PENDING, and
  anything else (including no status in the trigger
    response: the trigger was accepted and the
    execution is in flight)                          -> PENDING

Gates (injector/config.py, all default OFF/false):
  - SEQUENCE_ENABLED is the rail master gate and
    SEQUENCE_PUSH_ENABLED is the write gate. While either is
    false, EVERY entry point here refuses ("sequence_disabled" /
    "sequence_push_disabled", 403) before any config is read or
    any HTTP call is made.
  - Configuration (base URL, scoped api key, and either the rule
    id or BOTH transfer account ids) is host-only; while any
    piece the selected path needs is missing, entry points
    refuse ("sequence_not_configured", 500) before any HTTP call.

Idempotency: one push per master key. The record store holds
one record per master key, whichever path executed it; a repeat
call returns the stored record and makes NO new HTTP call (a
same-key/different-amount repeat is the codebase's 409 hash
mismatch). The Idempotency-Key header sent to Sequence derives
deterministically from the master key (core.derive_key, leg
"sequence-rule-trigger" or "sequence-transfer"), so even a cold
restart replays the same Sequence operation instead of pushing
twice.

Failure semantics: the client raises ProviderDefinite /
ProviderAmbiguous (see client.py); this service lets both
propagate untouched -- the ledger orchestrator turns a definite
rejection into FAILED and an ambiguous outcome into UNKNOWN, and
an UNKNOWN push is never resent (manual recovery only). A push
Sequence answers synchronously with a final FAILED status is
recorded FAILED and returned; the rail adapter
(injector/sequence/adapter.py) converts that record into
ProviderDefinite for the orchestrator.

Audit: each fresh push is recorded with store.audit() (the same
injection_audit trail the other rails use) as
"sequence_rule_triggered" or "sequence_transfer_created" with
the run/transfer id and raw Sequence status in the detail.
"""
import threading
from copy import deepcopy
from datetime import datetime, timezone

from ..core import derive_key
from ..errors import Refusal
from .client import RUN_ID_FIELDS, SequenceClient

RECORD_FIELDS = ("master_key", "run_id", "amount_cents", "state",
                 "sequence_status", "destination_label", "mode",
                 "simulation", "source_account_id",
                 "destination_account_id",
                 "created_at", "updated_at")

# The Platform API's floor for POST /transfers (OpenAPI
# CreateTransferRequest: amountInCents, minimum 100). A transfer
# below it is refused locally, before any HTTP call; the rule
# trigger has no such floor (the rule's own caps govern it).
TRANSFER_MIN_CENTS = 100

TERMINAL_SUCCESS = {"executed",
                    # legacy words kept for safety; the Platform
                    # enum's only success status is EXECUTED.
                    "succeeded", "success", "completed", "complete",
                    "transferred", "settled"}
TERMINAL_FAILED = {"failed", "approval_denied",
                   "failure", "error", "rejected",
                   "cancelled", "canceled", "declined"}
# Deliberately NOT terminal: "partial" (PARTIAL -- some transfers
# completed, some failed; the execution is not a clean failure and
# must stay PENDING for manual review, never a definite FAILED),
# "in_progress", "on_hold", "approval_pending".


def map_status(sequence_status):
    """Sequence run status -> PENDING / SUCCEEDED / FAILED."""
    s = str(sequence_status or "").strip().lower()
    if s in TERMINAL_SUCCESS:
        return "SUCCEEDED"
    if s in TERMINAL_FAILED:
        return "FAILED"
    return "PENDING"


TRANSFER_TERMINAL_SUCCESS = {"completed", "complete", "succeeded",
                             "success", "executed", "settled",
                             "transferred", "paid", "processed"}
TRANSFER_TERMINAL_FAILED = {"failed", "failure", "error", "rejected",
                            "cancelled", "canceled", "declined",
                            "returned", "reversed", "approval_denied"}


def map_transfer_status(sequence_status):
    """Sequence transfer status -> PENDING / SUCCEEDED / FAILED.
    Anything not provably final (including an in-flight or absent
    status) stays PENDING: a transfer is never reported as a clean
    failure or a success on unclear evidence."""
    s = str(sequence_status or "").strip().lower()
    if s in TRANSFER_TERMINAL_SUCCESS:
        return "SUCCEEDED"
    if s in TRANSFER_TERMINAL_FAILED:
        return "FAILED"
    return "PENDING"


def sequence_transfer_configured(cfg):
    """Health-safe boolean: the direct-transfer path's host config
    is present -- base URL, scoped api key, source account id AND
    destination account id. The destination id has no default and
    no fallback; while it (or the source id) is unset, the
    transfer path is simply not configured. Never exposes
    values."""
    return bool(cfg.sequence_base_url and cfg.sequence_api_key
                and cfg.sequence_source_account_id
                and cfg.sequence_destination_account_id)


def sequence_configured(cfg):
    """Health-safe boolean: the Sequence push rail can execute --
    base URL and scoped api key are present AND at least one push
    path is fully configured (the rule trigger's rule id, or the
    direct transfer's source + destination account ids). Never
    exposes values."""
    return bool(cfg.sequence_base_url and cfg.sequence_api_key
                and (cfg.sequence_rule_id
                     or sequence_transfer_configured(cfg)))


class InMemorySequenceRecords:
    """One trigger record per master idempotency key."""

    def __init__(self):
        self.records = {}
        self.lock = threading.Lock()

    def get(self, master_key):
        r = self.records.get(master_key)
        return deepcopy(r) if r else None

    def by_run_id(self, run_id):
        for r in self.records.values():
            if r.get("run_id") == run_id:
                return deepcopy(r)
        return None

    def put(self, record):
        with self.lock:
            existing = self.records.get(record["master_key"])
            if existing is not None:
                return deepcopy(existing), False
            self.records[record["master_key"]] = deepcopy(record)
            return deepcopy(record), True


class SequenceRuleService:
    def __init__(self, cfg, client=None, records=None, audit_store=None):
        self.cfg = cfg
        self.client = client or SequenceClient(cfg)
        self.records = records or InMemorySequenceRecords()
        self.audit_store = audit_store

    # -- gate + config ------------------------------------------------
    def _require_gates(self):
        cfg = self.cfg
        if not cfg.sequence_enabled:
            raise Refusal("sequence_disabled",
                          "SEQUENCE_ENABLED is off; no Sequence "
                          "call is made", 403)
        if not cfg.sequence_push_enabled:
            raise Refusal("sequence_push_disabled",
                          "SEQUENCE_PUSH_ENABLED is off; no Sequence "
                          "push is made", 403)

    def _require_ready(self):
        """Gates + the RULE TRIGGER path's configuration."""
        self._require_gates()
        cfg = self.cfg
        missing = [name for name, ok in (
            ("SEQUENCE_BASE_URL", bool(cfg.sequence_base_url)),
            ("SEQUENCE_API_KEY", bool(cfg.sequence_api_key)),
            ("SEQUENCE_RULE_ID", bool(cfg.sequence_rule_id)),
        ) if not ok]
        if missing:
            raise Refusal("sequence_not_configured",
                          "Sequence rail is not configured: "
                          + ", ".join(missing), 500)

    def _require_transfer_ready(self):
        """Gates + the DIRECT TRANSFER path's configuration. The
        destination account id is required exactly as configured:
        no default is substituted and no other account is ever
        used in its place."""
        self._require_gates()
        cfg = self.cfg
        missing = [name for name, ok in (
            ("SEQUENCE_BASE_URL", bool(cfg.sequence_base_url)),
            ("SEQUENCE_API_KEY", bool(cfg.sequence_api_key)),
            ("SEQUENCE_SOURCE_ACCOUNT_ID",
             bool(cfg.sequence_source_account_id)),
            ("SEQUENCE_DESTINATION_ACCOUNT_ID",
             bool(cfg.sequence_destination_account_id)),
        ) if not ok]
        if missing:
            raise Refusal("sequence_not_configured",
                          "Sequence transfer path is not configured: "
                          + ", ".join(missing), 500)

    def _audit(self, event, key, detail=""):
        if self.audit_store is not None:
            self.audit_store.audit(event, key, detail)

    # -- trigger ---------------------------------------------------------
    def _trigger_body(self, master_key, amount_cents):
        """The Platform TriggerRuleRequest body. The rule inside
        Sequence owns the source, the destination and the caps;
        per the OpenAPI spec the body carries ONLY executeAmount
        (the amount, in cents, injected as the execution's
        TRANSFER_AMOUNT) -- no destination label, no metadata, and
        never bank details -- plus, only in simulation mode, the
        spec's simulation flag. The destination label stays a
        local record field, and the master key travels only as
        the derived Idempotency-Key header."""
        body = {"executeAmount": amount_cents}
        if self.cfg.sequence_simulation:
            body["simulation"] = True
        return body

    def trigger_push(self, record):
        """Trigger the rule for one injection record
        ({"idempotency_key", "amount_cents"}). Idempotent: a repeat
        call for the same master key returns the original record and
        makes NO new HTTP call."""
        self._require_ready()
        master_key = record["idempotency_key"]
        amount_cents = record["amount_cents"]
        existing = self.records.get(master_key)
        if existing is not None:
            if existing["amount_cents"] != amount_cents:
                raise Refusal("idempotency_hash_mismatch",
                              "Idempotency key was used with a different "
                              "request", 409)
            return existing
        run = self.client.trigger_rule(
            self._trigger_body(master_key, amount_cents),
            idempotency_key=derive_key(master_key, "sequence-rule-trigger"))
        run_id = next(run[f] for f in RUN_ID_FIELDS
                      if isinstance(run.get(f), str) and run[f])
        raw_status = run.get("status")
        raw_status = raw_status if isinstance(raw_status, str) else ""
        now = datetime.now(timezone.utc).isoformat()
        rec = {"master_key": master_key,
               "run_id": run_id,
               "amount_cents": amount_cents,
               "state": map_status(raw_status),
               "sequence_status": raw_status,
               "destination_label": self.cfg.sequence_destination_label,
               "mode": "rule_trigger",
               "simulation": bool(self.cfg.sequence_simulation),
               "source_account_id": None,
               "destination_account_id": None,
               "created_at": now, "updated_at": now}
        rec, fresh = self.records.put(rec)
        if fresh:
            self._audit("sequence_rule_triggered", master_key,
                        f"run_id:{rec['run_id']} "
                        f"status:{rec['sequence_status']} "
                        f"amount_cents:{amount_cents}")
        return rec

    # -- direct transfer ---------------------------------------------------
    def _transfer_body(self, master_key, amount_cents):
        """The Platform CreateTransferRequest body: the configured
        source pod account id, the configured destination account
        id, and the amount -- nothing else (the optional <=10-char
        ACH description label is never sent, and bank details
        never exist here). The destination id is read from host
        config at call time, exactly as configured; plus, only in
        simulation mode, the spec's simulation flag."""
        body = {"sourceAccountId": self.cfg.sequence_source_account_id,
                "destinationAccountId":
                    self.cfg.sequence_destination_account_id,
                "amountInCents": amount_cents}
        if self.cfg.sequence_simulation:
            body["simulation"] = True
        return body

    def transfer_push(self, record):
        """Create the direct transfer for one injection record
        ({"idempotency_key", "amount_cents"}). Idempotent, exactly
        like trigger_push: a repeat call for the same master key
        returns the original record and makes NO new HTTP call.
        Amounts below the Platform API's transfer floor are
        refused locally, before any HTTP call."""
        self._require_transfer_ready()
        master_key = record["idempotency_key"]
        amount_cents = record["amount_cents"]
        existing = self.records.get(master_key)
        if existing is not None:
            if existing["amount_cents"] != amount_cents:
                raise Refusal("idempotency_hash_mismatch",
                              "Idempotency key was used with a different "
                              "request", 409)
            return existing
        if amount_cents < TRANSFER_MIN_CENTS:
            raise Refusal("sequence_transfer_below_minimum",
                          f"Sequence transfers require at least "
                          f"{TRANSFER_MIN_CENTS} cents; nothing is "
                          f"sent", 400)
        created = self.client.create_transfer(
            self._transfer_body(master_key, amount_cents),
            idempotency_key=derive_key(master_key, "sequence-transfer"))
        transfer_id = created["id"]
        raw_status = created.get("status")
        raw_status = raw_status if isinstance(raw_status, str) else ""
        now = datetime.now(timezone.utc).isoformat()
        rec = {"master_key": master_key,
               "run_id": transfer_id,
               "amount_cents": amount_cents,
               "state": map_transfer_status(raw_status),
               "sequence_status": raw_status,
               "destination_label": self.cfg.sequence_destination_label,
               "mode": "transfer",
               "simulation": bool(self.cfg.sequence_simulation),
               "source_account_id": self.cfg.sequence_source_account_id,
               "destination_account_id":
                   self.cfg.sequence_destination_account_id,
               "created_at": now, "updated_at": now}
        rec, fresh = self.records.put(rec)
        if fresh:
            self._audit("sequence_transfer_created", master_key,
                        f"transfer_id:{rec['run_id']} "
                        f"status:{rec['sequence_status']} "
                        f"amount_cents:{amount_cents}")
        return rec

    # -- the push entry point ------------------------------------------------
    def push(self, record):
        """Execute ONE push for an injection record, through the
        path host configuration selects: the rule trigger when a
        rule id is configured, else the direct transfer when both
        transfer account ids are configured, else a
        sequence_not_configured refusal before any HTTP call. A
        master key that already has a record returns it untouched,
        whichever path created it -- one push per master key,
        never two."""
        self._require_gates()
        master_key = record["idempotency_key"]
        existing = self.records.get(master_key)
        if existing is not None:
            if existing["amount_cents"] != record["amount_cents"]:
                raise Refusal("idempotency_hash_mismatch",
                              "Idempotency key was used with a different "
                              "request", 409)
            return existing
        if self.cfg.sequence_rule_id:
            return self.trigger_push(record)
        if sequence_transfer_configured(self.cfg):
            return self.transfer_push(record)
        raise Refusal("sequence_not_configured",
                      "Sequence rail is not configured: no rule id "
                      "and no complete transfer account pair "
                      "(SEQUENCE_SOURCE_ACCOUNT_ID + "
                      "SEQUENCE_DESTINATION_ACCOUNT_ID)", 500)

    def get(self, master_key):
        """The stored record, no HTTP call (gates still apply: while
        the rail is off, nothing about it is served). Either push
        path's configuration suffices to serve records."""
        self._require_gates()
        if not sequence_configured(self.cfg):
            raise Refusal("sequence_not_configured",
                          "Sequence rail is not configured", 500)
        rec = self.records.get(master_key)
        if rec is None:
            raise Refusal("not_found", "Sequence push not found", 404)
        return rec
