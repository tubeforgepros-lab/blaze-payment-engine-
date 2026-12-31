"""Sequence rule-trigger service: fire once per master key, never resend.

This service is the Blaze-side half of the Sequence push rail. It
fires ONE Sequence rule trigger per master idempotency key through
the API client (injector/sequence/client.py). The trigger is a
MANUAL trigger by design: the push fires on demand when the
injector calls it -- it does NOT wait for any incoming-funds event
in Sequence or anywhere else. The rule itself (its source account,
its Chase ••9804 destination, its caps) is configured inside
Sequence by the account holder; this service names the rule by its
host-configured id and passes only the amount, a destination
LABEL, and the master key as metadata. No bank account or routing
number exists anywhere in this module, its tests, or its fixtures.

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
  - Configuration (base URL, scoped api key, rule id) is
    host-only; while any piece is missing, entry points refuse
    ("sequence_not_configured", 500) before any HTTP call.

Idempotency: one trigger per master key. The record store holds
one record per master key; a repeat call returns the stored record
and makes NO new HTTP call (a same-key/different-amount repeat is
the codebase's 409 hash mismatch). The Idempotency-Key header sent
to Sequence derives deterministically from the master key
(core.derive_key, leg "sequence-rule-trigger"), so even a cold
restart replays the same Sequence operation instead of firing the
rule twice.

Failure semantics: the client raises ProviderDefinite /
ProviderAmbiguous (see client.py); this service lets both
propagate untouched -- the ledger orchestrator turns a definite
rejection into FAILED and an ambiguous outcome into UNKNOWN, and
an UNKNOWN trigger is never resent (manual recovery only). A
trigger Sequence answers synchronously with a final FAILED status
is recorded FAILED and returned; the rail adapter
(injector/sequence/adapter.py) converts that record into
ProviderDefinite for the orchestrator.

Audit: each fresh trigger is recorded with store.audit() (the same
injection_audit trail the other rails use) as
"sequence_rule_triggered" with the run id and raw Sequence status
in the detail.
"""
import threading
from copy import deepcopy
from datetime import datetime, timezone

from ..core import derive_key
from ..errors import Refusal
from .client import RUN_ID_FIELDS, SequenceClient

RECORD_FIELDS = ("master_key", "run_id", "amount_cents", "state",
                 "sequence_status", "destination_label",
                 "created_at", "updated_at")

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


def sequence_configured(cfg):
    """Health-safe boolean: the Sequence base URL, scoped api key
    and rule id are present in host config. Never exposes values."""
    return bool(cfg.sequence_base_url and cfg.sequence_api_key
                and cfg.sequence_rule_id)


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
    def _require_ready(self):
        cfg = self.cfg
        if not cfg.sequence_enabled:
            raise Refusal("sequence_disabled",
                          "SEQUENCE_ENABLED is off; no Sequence "
                          "call is made", 403)
        if not cfg.sequence_push_enabled:
            raise Refusal("sequence_push_disabled",
                          "SEQUENCE_PUSH_ENABLED is off; no Sequence "
                          "rule is triggered", 403)
        missing = [name for name, ok in (
            ("SEQUENCE_BASE_URL", bool(cfg.sequence_base_url)),
            ("SEQUENCE_API_KEY", bool(cfg.sequence_api_key)),
            ("SEQUENCE_RULE_ID", bool(cfg.sequence_rule_id)),
        ) if not ok]
        if missing:
            raise Refusal("sequence_not_configured",
                          "Sequence rail is not configured: "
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
        never bank details. The destination label stays a local
        record field, and the master key travels only as the
        derived Idempotency-Key header."""
        return {"executeAmount": amount_cents}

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
               "created_at": now, "updated_at": now}
        rec, fresh = self.records.put(rec)
        if fresh:
            self._audit("sequence_rule_triggered", master_key,
                        f"run_id:{rec['run_id']} "
                        f"status:{rec['sequence_status']} "
                        f"amount_cents:{amount_cents}")
        return rec

    def get(self, master_key):
        """The stored record, no HTTP call (gates still apply: while
        the rail is off, nothing about it is served)."""
        self._require_ready()
        rec = self.records.get(master_key)
        if rec is None:
            raise Refusal("not_found", "Sequence trigger not found", 404)
        return rec
