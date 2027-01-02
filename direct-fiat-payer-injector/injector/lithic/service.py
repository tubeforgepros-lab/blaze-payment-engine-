"""Lithic push service: create once per master key, never resend.

This service is the Blaze-side half of the Lithic push rail. A
push is ONE Lithic payment: an ACH credit origination
(POST /payments, type "PAYMENT" in the current docs -- the credit
type named "DISBURSEMENT" in older Lithic docs; see client.py)
out of the program's OPERATING financial account
(LITHIC_OPERATING_ACCOUNT_TOKEN) to the configured external bank
account (LITHIC_EXTERNAL_BANK_ACCOUNT_TOKEN -- the Chase ••9804
destination record, enrolled and micro-deposit-verified inside
Lithic). Both accounts are named by Lithic tokens held in host
config ONLY: the external token has no default and no fallback,
and no bank account or routing number exists anywhere in this
module, its tests, or its fixtures.

Status is tracked through the authoritative retrieve read
(GET /payments/{token}), exactly as with the Hyperswitch rail --
a webhook, if one is ever wired, would be a notification routed
into that same read, never evidence itself.

Status mapping (Lithic payment status -> this codebase's status
vocabulary; the status enum is the ACH Payment API reference's):

  SETTLED                                          -> SUCCEEDED (final)
  DECLINED / EXPIRED / VOIDED / RETURNED /
    REVERSED, and any payment whose result is
    DECLINED                                       -> FAILED (final)
  PENDING (and anything not provably final)        -> PENDING

("RETURNED" / "REVERSED" are final and land FAILED: the credit
went out and came back, so the destination does not hold the
money; the ledger layer treats the record as a definite failure.)

Gates (injector/config.py, all default OFF/false):
  - LITHIC_ENABLED is the rail master gate and
    LITHIC_PUSH_ENABLED is the write gate. While either is false,
    EVERY entry point here (create, refresh, get) refuses
    ("lithic_disabled" / "lithic_push_disabled", 403) before any
    config is read or any HTTP call is made.
  - Configuration (base URL, api key, OPERATING account token,
    external bank account token) is host-only; while any piece is
    missing, entry points refuse ("lithic_not_configured", 500)
    before any HTTP call.

Idempotency: one payment per master key. The record store holds
one record per master key; a repeat create returns the stored
record and makes NO new HTTP call (a same-key/different-amount
repeat is the codebase's 409 hash mismatch). The Idempotency-Key
header sent to Lithic derives deterministically from the master
key (core.derive_key, leg "lithic-payment"), and the payment
body's own "token" field -- Lithic's documented customer-provided
idempotency token, which becomes the transaction token -- is the
SAME derived key formatted as a uuid, so even a cold restart
replays the same Lithic operation instead of creating a second
payment.

Failure semantics: the client raises ProviderDefinite /
ProviderAmbiguous (see client.py); this service lets both
propagate untouched -- the ledger orchestrator turns a definite
rejection into FAILED and an ambiguous outcome into UNKNOWN, and
an UNKNOWN payment is never resent (manual recovery only). A
create Lithic answers synchronously with a final FAILED status is
recorded FAILED and returned; the rail adapter
(injector/lithic/adapter.py) converts that record into
ProviderDefinite for the orchestrator.

Audit: payment creation and every status change are recorded
with store.audit() (the same injection_audit trail the other
rails use) as "lithic_payment_created" / "lithic_payment_status"
with the payment token and raw Lithic status in the detail.
"""
import threading
from copy import deepcopy
from datetime import datetime, timezone

from ..core import derive_key
from ..errors import Refusal
from .client import LithicClient

RECORD_FIELDS = ("master_key", "payment_id", "amount_cents", "state",
                 "lithic_status", "destination_label",
                 "created_at", "updated_at")

TERMINAL_SUCCESS = {"settled"}
TERMINAL_FAILED = {"declined", "expired", "voided", "returned",
                   "reversed"}


def map_status(lithic_status, lithic_result=None):
    """Lithic payment status (+ result) -> PENDING / SUCCEEDED /
    FAILED. A DECLINED result is a definite failure even while a
    status lags at PENDING; anything not provably final stays
    PENDING."""
    if str(lithic_result or "").strip().lower() == "declined":
        return "FAILED"
    s = str(lithic_status or "").strip().lower()
    if s in TERMINAL_SUCCESS:
        return "SUCCEEDED"
    if s in TERMINAL_FAILED:
        return "FAILED"
    return "PENDING"


def lithic_configured(cfg):
    """Health-safe boolean: the Lithic base URL, api key, OPERATING
    financial account token and external bank account token are
    present in host config. Never exposes values."""
    return bool(cfg.lithic_base_url and cfg.lithic_api_key
                and cfg.lithic_operating_account_token
                and cfg.lithic_external_bank_account_token)


def payment_token_for(master_key):
    """The payment body's "token" field for one master key:
    Lithic's documented customer-provided idempotency token (a
    uuid, which becomes the transaction token), derived
    deterministically from the master key -- the same derived leg
    key the Idempotency-Key header carries, formatted as a uuid.
    Same master key, same token, forever: a replayed create names
    the same Lithic payment instead of creating a second one."""
    h = derive_key(master_key, "lithic-payment")
    return (f"{h[0:8]}-{h[8:12]}-{h[12:16]}-{h[16:20]}-{h[20:32]}")


class InMemoryLithicRecords:
    """One payment record per master idempotency key."""

    def __init__(self):
        self.records = {}
        self.lock = threading.Lock()

    def get(self, master_key):
        r = self.records.get(master_key)
        return deepcopy(r) if r else None

    def by_payment_id(self, payment_id):
        for r in self.records.values():
            if r.get("payment_id") == payment_id:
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


class LithicPaymentService:
    def __init__(self, cfg, client=None, records=None, audit_store=None):
        self.cfg = cfg
        self.client = client or LithicClient(cfg)
        self.records = records or InMemoryLithicRecords()
        self.audit_store = audit_store

    # -- gate + config ------------------------------------------------
    def _require_ready(self):
        cfg = self.cfg
        if not cfg.lithic_enabled:
            raise Refusal("lithic_disabled",
                          "LITHIC_ENABLED is off; no Lithic call "
                          "is made", 403)
        if not cfg.lithic_push_enabled:
            raise Refusal("lithic_push_disabled",
                          "LITHIC_PUSH_ENABLED is off; no Lithic "
                          "payment is written", 403)
        missing = [name for name, ok in (
            ("LITHIC_BASE_URL", bool(cfg.lithic_base_url)),
            ("LITHIC_API_KEY", bool(cfg.lithic_api_key)),
            ("LITHIC_OPERATING_ACCOUNT_TOKEN",
             bool(cfg.lithic_operating_account_token)),
            ("LITHIC_EXTERNAL_BANK_ACCOUNT_TOKEN",
             bool(cfg.lithic_external_bank_account_token)),
        ) if not ok]
        if missing:
            raise Refusal("lithic_not_configured",
                          "Lithic rail is not configured: "
                          + ", ".join(missing), 500)

    def _audit(self, event, key, detail=""):
        if self.audit_store is not None:
            self.audit_store.audit(event, key, detail)

    # -- create (the push) ------------------------------------------------
    def _create_body(self, master_key, amount_cents):
        """The Create Payment body for the push: an ACH credit
        origination (type "PAYMENT" in the current docs) from the
        configured OPERATING financial account to the configured
        external bank account, both named by Lithic tokens --
        never bank details. method_attributes carries the docs'
        worked-example sec_code "CCD". The body's "token" is
        Lithic's own idempotency token: the derived leg key as a
        uuid (see payment_token_for)."""
        cfg = self.cfg
        return {"type": "PAYMENT",
                "method": "ACH_NEXT_DAY",
                "method_attributes": {"sec_code": "CCD"},
                "financial_account_token":
                    cfg.lithic_operating_account_token,
                "external_bank_account_token":
                    cfg.lithic_external_bank_account_token,
                "amount": amount_cents,
                "memo": "1 Push and Go payout",
                "token": payment_token_for(master_key)}

    def push(self, record):
        """Create the payment for one injection record
        ({"idempotency_key", "amount_cents"}). Idempotent: a repeat
        call for the same master key returns the original record
        and makes NO new HTTP call."""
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
        payment = self.client.create_payment(
            self._create_body(master_key, amount_cents),
            idempotency_key=derive_key(master_key, "lithic-payment"))
        now = datetime.now(timezone.utc).isoformat()
        rec = {"master_key": master_key,
               "payment_id": payment["token"],
               "amount_cents": amount_cents,
               "state": map_status(payment["status"],
                                   payment.get("result")),
               "lithic_status": payment["status"],
               "destination_label": self.cfg.lithic_destination_label,
               "created_at": now, "updated_at": now}
        rec, fresh = self.records.put(rec)
        if fresh:
            self._audit("lithic_payment_created", master_key,
                        f"payment_id:{rec['payment_id']} "
                        f"status:{rec['lithic_status']} "
                        f"amount_cents:{amount_cents}")
        return rec

    # -- status ---------------------------------------------------------
    def refresh_status(self, master_key):
        """Refresh one payment's state from the authoritative GET.
        A record already in a final state (SUCCEEDED / FAILED) is
        returned as-is with NO HTTP call: Lithic's final statuses
        never change again."""
        self._require_ready()
        rec = self.records.get(master_key)
        if rec is None:
            raise Refusal("not_found", "Lithic payment not found", 404)
        if rec["state"] in ("SUCCEEDED", "FAILED"):
            return rec
        payment = self.client.get_payment(rec["payment_id"])
        if payment["amount"] != rec["amount_cents"]:
            raise Refusal("lithic_malformed",
                          "Lithic payment amount does not match "
                          "the record", 502)
        new_state = map_status(payment["status"], payment.get("result"))
        if new_state != rec["state"] \
                or payment["status"] != rec["lithic_status"]:
            rec = dict(rec, state=new_state,
                       lithic_status=payment["status"],
                       updated_at=datetime.now(timezone.utc).isoformat())
            rec = self.records.update(rec)
            self._audit("lithic_payment_status", master_key,
                        f"payment_id:{rec['payment_id']} "
                        f"status:{rec['lithic_status']}")
        return rec

    def get(self, master_key):
        """The stored record, no HTTP call (gates still apply: while
        the rail is off, nothing about it is served)."""
        self._require_ready()
        rec = self.records.get(master_key)
        if rec is None:
            raise Refusal("not_found", "Lithic payment not found", 404)
        return rec
