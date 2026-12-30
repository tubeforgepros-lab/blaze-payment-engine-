"""Hyperswitch payout service: create, track, never resend.

This service is the Blaze-side half of the Hyperswitch rail. It
creates ONE payout per master idempotency key through the Payouts
API client (injector/hyperswitch/client.py), tracks that payout's
status through the authoritative retrieve read, and routes
Hyperswitch webhook notifications into that same read -- a webhook
is a notification, never evidence: the GET decides the state,
exactly as with the Straddle rail (injector/webhooks.py).

Status mapping (Hyperswitch payout lifecycle -> this codebase's
status vocabulary):

  success                                          -> SUCCEEDED (final)
  failed / cancelled / expired / not_permitted /
    reversed                                       -> FAILED (final)
  requires_payout_method_data / requires_confirmation /
    requires_fulfillment / requires_review /
    initiated / pending / processing               -> PENDING

("reversed" is final and lands FAILED: the payout went out and was
then reversed, so the destination does not hold the money; the
ledger layer treats the record as a definite failure.)

Gates (injector/config.py, all default OFF/false):
  - HYPERSWITCH_ENABLED is the rail master gate and
    HYPERSWITCH_PUSH_ENABLED is the write gate. While either is
    false, EVERY entry point here (create, refresh, webhook
    routing) refuses ("hyperswitch_disabled" /
    "hyperswitch_push_disabled", 403) before any config is read or
    any HTTP call is made.
  - Configuration (base URL, api key, destination payout token) is
    host-only; while any piece is missing, entry points refuse
    ("hyperswitch_not_configured", 500) before any HTTP call.

Idempotency: one payout per master key. The record store holds one
record per master key; a repeat create returns the stored record
and makes NO new HTTP call (a same-key/different-amount repeat is
the codebase's 409 hash mismatch). The Idempotency-Key header sent
to Hyperswitch derives deterministically from the master key
(core.derive_key), so even a cold restart replays the same
Hyperswitch operation instead of creating a second payout.

The destination is the Chase ••9804 destination record, referenced
ONLY by its Hyperswitch payout_token (a vault reference created
inside Hyperswitch) plus a human label from config. No bank account
or routing number exists anywhere in this module, its tests, or its
fixtures.

Failure semantics: the client raises ProviderDefinite /
ProviderAmbiguous (see client.py); this service lets both
propagate untouched -- the ledger orchestrator turns a definite
rejection into FAILED and an ambiguous outcome into UNKNOWN, and an
UNKNOWN payout is never resent (manual recovery only). A create
that Hyperswitch answers synchronously with a final FAILED status
is recorded FAILED and returned; the rail adapter
(injector/hyperswitch/adapter.py) converts that record into
ProviderDefinite for the orchestrator.

Audit: payout creation and every status change are recorded with
store.audit() (the same injection_audit trail the other rails use)
as "hyperswitch_payout_created" / "hyperswitch_payout_status" with
the payout id and raw Hyperswitch status in the detail.
"""
import threading
from copy import deepcopy
from datetime import datetime, timezone

from ..core import derive_key
from ..errors import Refusal
from .client import HyperswitchClient

RECORD_FIELDS = ("master_key", "payout_id", "amount_cents", "state",
                 "hyperswitch_status", "destination_label",
                 "created_at", "updated_at")

TERMINAL_SUCCESS = {"success"}
TERMINAL_FAILED = {"failed", "cancelled", "expired", "not_permitted",
                   "reversed"}


def map_status(hyperswitch_status):
    """Hyperswitch payout status -> PENDING / SUCCEEDED / FAILED."""
    if hyperswitch_status in TERMINAL_SUCCESS:
        return "SUCCEEDED"
    if hyperswitch_status in TERMINAL_FAILED:
        return "FAILED"
    return "PENDING"


def hyperswitch_configured(cfg):
    """Health-safe boolean: the Hyperswitch endpoint, api key and
    destination payout token are present in host config. Never
    exposes values."""
    return bool(cfg.hyperswitch_base_url and cfg.hyperswitch_api_key
                and cfg.hyperswitch_destination_token)


class InMemoryHyperswitchRecords:
    """One payout record per master idempotency key."""

    def __init__(self):
        self.records = {}
        self.lock = threading.Lock()

    def get(self, master_key):
        r = self.records.get(master_key)
        return deepcopy(r) if r else None

    def by_payout_id(self, payout_id):
        for r in self.records.values():
            if r.get("payout_id") == payout_id:
                return deepcopy(r)
        return None

    def put(self, record):
        with self.lock:
            existing = self.records.get(record["master_key"])
            if existing is not None:
                return deepcopy(existing), False
            self.records[record["master_key"]] = deepcopy(record)
            return deepcopy(record), True

    def update(self, record):
        with self.lock:
            self.records[record["master_key"]] = deepcopy(record)
        return deepcopy(record)


class HyperswitchPayoutService:
    def __init__(self, cfg, client=None, records=None, audit_store=None):
        self.cfg = cfg
        self.client = client or HyperswitchClient(cfg)
        self.records = records or InMemoryHyperswitchRecords()
        self.audit_store = audit_store

    # -- gate + config ------------------------------------------------
    def _require_ready(self):
        cfg = self.cfg
        if not cfg.hyperswitch_enabled:
            raise Refusal("hyperswitch_disabled",
                          "HYPERSWITCH_ENABLED is off; no Hyperswitch "
                          "call is made", 403)
        if not cfg.hyperswitch_push_enabled:
            raise Refusal("hyperswitch_push_disabled",
                          "HYPERSWITCH_PUSH_ENABLED is off; no "
                          "Hyperswitch payout is written", 403)
        missing = [name for name, ok in (
            ("HYPERSWITCH_BASE_URL", bool(cfg.hyperswitch_base_url)),
            ("HYPERSWITCH_API_KEY", bool(cfg.hyperswitch_api_key)),
            ("HYPERSWITCH_DESTINATION_TOKEN",
             bool(cfg.hyperswitch_destination_token)),
        ) if not ok]
        if missing:
            raise Refusal("hyperswitch_not_configured",
                          "Hyperswitch rail is not configured: "
                          + ", ".join(missing), 500)

    def _audit(self, event, key, detail=""):
        if self.audit_store is not None:
            self.audit_store.audit(event, key, detail)

    # -- create ---------------------------------------------------------
    def _create_body(self, master_key, amount_cents):
        """The Payouts - Create body. The destination travels as a
        payout_token (Hyperswitch vault reference) -- never bank
        details. confirm + auto_fulfill collapse the documented
        create -> confirm -> fulfill lifecycle into this one call."""
        cfg = self.cfg
        body = {"amount": amount_cents,
                "currency": "USD",
                "payout_type": "bank",
                "payout_token": cfg.hyperswitch_destination_token,
                "confirm": True,
                "auto_fulfill": True,
                "description": "1 Push and Go payout",
                "entity_type": "Individual",
                "metadata": {"blaze_master_key": master_key}}
        if cfg.hyperswitch_customer_id:
            body["customer_id"] = cfg.hyperswitch_customer_id
        if cfg.hyperswitch_profile_id:
            body["profile_id"] = cfg.hyperswitch_profile_id
        return body

    def create_payout(self, record):
        """Create the payout for one injection record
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
        payout = self.client.create_payout(
            self._create_body(master_key, amount_cents),
            idempotency_key=derive_key(master_key, "hyperswitch-payout"))
        now = datetime.now(timezone.utc).isoformat()
        rec = {"master_key": master_key,
               "payout_id": payout["payout_id"],
               "amount_cents": amount_cents,
               "state": map_status(payout["status"]),
               "hyperswitch_status": payout["status"],
               "destination_label": self.cfg.hyperswitch_destination_label,
               "created_at": now, "updated_at": now}
        rec, fresh = self.records.put(rec)
        if fresh:
            self._audit("hyperswitch_payout_created", master_key,
                        f"payout_id:{rec['payout_id']} "
                        f"status:{rec['hyperswitch_status']} "
                        f"amount_cents:{amount_cents}")
        return rec

    # -- status ---------------------------------------------------------
    def refresh_status(self, master_key):
        """Refresh one payout's state from the authoritative GET.
        A record already in a final state (SUCCEEDED / FAILED) is
        returned as-is with NO HTTP call: Hyperswitch's final
        statuses never change again."""
        self._require_ready()
        rec = self.records.get(master_key)
        if rec is None:
            raise Refusal("not_found", "Hyperswitch payout not found", 404)
        if rec["state"] in ("SUCCEEDED", "FAILED"):
            return rec
        payout = self.client.get_payout(rec["payout_id"])
        if payout["amount"] != rec["amount_cents"]:
            raise Refusal("hyperswitch_malformed",
                          "Hyperswitch payout amount does not match "
                          "the record", 502)
        new_state = map_status(payout["status"])
        if new_state != rec["state"] \
                or payout["status"] != rec["hyperswitch_status"]:
            rec = dict(rec, state=new_state,
                       hyperswitch_status=payout["status"],
                       updated_at=datetime.now(timezone.utc).isoformat())
            rec = self.records.update(rec)
            self._audit("hyperswitch_payout_status", master_key,
                        f"payout_id:{rec['payout_id']} "
                        f"status:{rec['hyperswitch_status']}")
        return rec

    def get(self, master_key):
        """The stored record, no HTTP call (gates still apply: while
        the rail is off, nothing about it is served)."""
        self._require_ready()
        rec = self.records.get(master_key)
        if rec is None:
            raise Refusal("not_found", "Hyperswitch payout not found", 404)
        return rec

    # -- webhooks ---------------------------------------------------------
    def handle_webhook_event(self, payload):
        """Route one Hyperswitch webhook delivery into the status
        refresh path. Hyperswitch payout webhooks carry
        {"event_type": "payout_*", "content": {"type": "payout",
        "object": {<payout>}}}; only the payout_id is read from the
        payload -- the state itself is decided by the authoritative
        GET inside refresh_status, never by the payload."""
        self._require_ready()
        payout_id = None
        if isinstance(payload, dict):
            content = payload.get("content")
            if isinstance(content, dict):
                obj = content.get("object")
                if isinstance(obj, dict):
                    payout_id = obj.get("payout_id")
            if not payout_id and isinstance(payload.get("object"), dict):
                payout_id = payload["object"].get("payout_id")
        if not payout_id:
            raise Refusal("hyperswitch_webhook_malformed",
                          "Webhook payload carries no payout_id")
        rec = self.records.by_payout_id(str(payout_id))
        if rec is None:
            raise Refusal("hyperswitch_webhook_unknown_payout",
                          "Webhook names a payout this service did "
                          "not create", 404)
        refreshed = self.refresh_status(rec["master_key"])
        return {"handled": True,
                "event_type": str(payload.get("event_type") or "")[:100],
                "master_key": rec["master_key"],
                "payout_id": rec["payout_id"],
                "state": refreshed["state"],
                "hyperswitch_status": refreshed["hyperswitch_status"]}
