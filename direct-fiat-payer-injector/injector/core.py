"""1 Push and Go: no-prefunding, idempotency-key-driven, end to end.

One command (amount + Idempotency-Key) does the whole operation:
the system pulls Meg's own authorized money itself by ACH (no manual
prefunding of Mercury), waits for settlement evidence, then makes one
direct push to Chase ••9804.

What the idempotency key does: it IDENTIFIES and CONTROLS one
operation. The master key derives two stable leg keys (pull, push),
each sent to its provider, so a replay at any stage returns the
original record and never makes a second debit or a second push.
What it does not do: it does not create bank money. A real Chase
credit is matched by a real debit of Meg's authorized account; if
that account is short, or the pull returns, nothing is pushed.

The background worker (injector/worker.py, default OFF) is the
AUTHORITATIVE SEEDER: only it can create a seed, exactly once per
master key, and only a seed justified by settled provider evidence
(settled pull + sweep reference + real Mercury balance, with an audit
justification record). No manual or unbacked seeding exists: there is
no seed endpoint and Injector.seed() refuses. The API advance call
only reads settlement evidence and records a sweep reference; it
never seeds and never pushes. A push happens only after a justified
seed and only if the existing gates allow it.
"""
import hashlib, json
from datetime import datetime, timezone
from .assigned import AssignedAccountPusher
from .dwolla import CREDIT_DONE
from .errors import ProviderAmbiguous, ProviderDefinite, Refusal
from .mercury import balance_cents, exposed_last4
from .straddle import FUNDING_DONE

SETTLED = {"settled", "funds_available", "processed", "paid"}
# "processed" = Dwolla's settled; "paid" = Straddle's funded charge
RETURNED = {"returned", "failed", "cancelled", "reversed"}
# "reversed" = a Straddle charge returned after funding

def derive_key(master_key, leg):
    """Stable leg key from the master key: same master, same leg key,
    forever. 50 hex chars fits Plaid's idempotency limit."""
    return hashlib.sha256(f"1-push-and-go:{leg}:{master_key}".encode()).hexdigest()[:50]

class Injector:
    def __init__(self, cfg, store, mercury, plaid=None, ledger=None, dwolla=None,
                 straddle=None, moov=None):
        self.cfg = cfg; self.store = store; self.mercury = mercury; self.plaid = plaid
        self.ledger = ledger  # Plaid Ledger client for the worker's Ledger stage
        self.dwolla = dwolla  # Dwolla client for the alternative pull rail
        self.straddle = straddle  # Straddle client for the Quiltt + Straddle rail
        self.moov = moov  # Moov client for the Moov money-movement rail
        # Assigned account + rail-token push (injector/assigned.py):
        # Meg's settled push design, gate ASSIGNED_ACCOUNT_ENABLED.
        self.assigned = AssignedAccountPusher(cfg, store, dwolla=dwolla,
                                              plaid=plaid, straddle=straddle,
                                              moov=moov)
    def _provider_name(self):
        name = self.cfg.pull_provider
        return name if name in {"plaid", "dwolla", "straddle", "moov"} else "plaid"
    def _provider_for(self, record=None):
        name = (record or {}).get("pull_provider") or self._provider_name()
        return {"dwolla": self.dwolla, "straddle": self.straddle,
                "moov": self.moov}.get(name, self.plaid)
    def _master_on(self, provider_name):
        return {"dwolla": self.cfg.dwolla_enabled,
                "straddle": self.cfg.straddle_enabled,
                "moov": self.cfg.moov_enabled}.get(
                    provider_name, self.cfg.enabled)
    def _hash(self, amount_cents):
        raw = json.dumps({"amount_cents": amount_cents, "method": self.cfg.private_push_method,
          "provider": self._provider_name(),
          "pull_account": self.cfg.plaid_account_id, "consent": self.cfg.ach_authorization_ref,
          "dwolla_source": self.cfg.dwolla_funding_source_id or self.cfg.dwolla_customer_id,
          "straddle_customer": self.cfg.straddle_customer_id,
          "moov_account": self.cfg.moov_account_id,
          "source": self.cfg.mercury_source_account_id, "recipient": self.cfg.mercury_own_recipient_id},
          sort_keys=True, separators=(",", ":")).encode()
        return hashlib.sha256(raw).hexdigest()
    def public(self, r):
        return {"structure": "1 Push and Go", "account": "Chase ••9804",
                **{k: r.get(k) for k in ("idempotency_key", "amount_cents", "state",
                   "pull_idempotency_key", "push_idempotency_key", "pull_transaction_id",
                   "pull_status", "sweep_reference", "unknown_stage", "settled_observed_at",
                   "ledger_available_cents", "ledger_observed_at", "ledger_sweep_id",
                   "ledger_sweep_status", "pull_provider",
                   "dwolla_balance_cents", "dwolla_observed_at", "dwolla_credit_id",
                   "dwolla_credit_status",
                   "straddle_funding_event_id", "straddle_funding_status",
                   "straddle_funding_observed_at",
                   "moov_balance_cents", "moov_observed_at",
                   "provider_transaction_id", "provider_status", "error", "created_date")},
                "seed": self.store.get_seed(r["idempotency_key"])}
    def seed(self, *a, **k):
        raise Refusal("authoritative_seeder_only",
            "Only the background worker can seed, from settled provider evidence; "
            "there is no manual or API seed", 403)
    def create_assigned_account(self, provider, enrollment=None, *, idempotency_key):
        """Enrollment entry point for the assigned account (operator
        path, gated by ASSIGNED_ACCOUNT_ENABLED): creation goes
        through the provider client interface; see injector/assigned.py."""
        return self.assigned.create_assigned_account(
            provider, enrollment, idempotency_key=idempotency_key)
    def straddle_configured(self):
        """Health-safe boolean: a Straddle API key is present in host
        config. Never exposes the key itself."""
        return bool(self.cfg.straddle_api_key)
    def moov_configured(self):
        """Health-safe boolean: a Moov API key pair is present in host
        config. Never exposes the keys themselves."""
        return bool(self.cfg.moov_api_key_id and self.cfg.moov_api_secret)
    def assigned_account_configured(self):
        """Health-safe boolean for the active pull provider: an active
        assigned account exists and its rail-token binding is
        configured. Never exposes identifiers or token material."""
        try:
            return self.assigned.configured(self._provider_name())
        except Exception:
            return False
    def _replay(self, existing, request_hash):
        if existing["request_hash"] != request_hash:
            raise Refusal("idempotency_hash_mismatch", "Idempotency key was used with a different request", 409)
        return self.public(existing)  # original record; never a second write
    def dwolla_sandbox_mode(self):
        """Test-only Dwolla sandbox mode: the host flag is on AND the
        Dwolla environment is sandbox. In production this is always
        False, whatever the flag says, and every behavior below falls
        back to the production Mercury binding exactly as before."""
        return bool(self.cfg.dwolla_sandbox_mode
                    and self.cfg.dwolla_env != "production")
    def straddle_sandbox_mode(self):
        """Test-only Straddle sandbox mode: the host flag is on AND
        the Straddle environment is not production. In production
        this is always False, whatever the flag says, and every
        behavior below falls back to the production Mercury binding
        exactly as before."""
        return bool(self.cfg.straddle_sandbox_mode
                    and self.cfg.straddle_env != "production")
    def _check_destination_sandbox(self):
        """Sandbox-mode destination check (Dwolla reads only, never
        Mercury): the stand-in external funding source wired into
        DWOLLA_MERCURY_FUNDING_SOURCE_ID exists, is a verified bank
        funding source, and -- when the stand-in Customer is
        configured -- belongs to that Customer. Returns a marker dict;
        sandbox callers never pass it to the Mercury balance helpers."""
        if self.dwolla is None:
            raise Refusal("binding_missing", "No Dwolla client configured", 500)
        fs = self.dwolla.funding_source(self.cfg.dwolla_mercury_funding_source_id)
        if fs.get("type") != "bank" or fs.get("status") != "verified":
            raise Refusal("sandbox_destination_ineligible",
                          "Sandbox stand-in destination is not a verified bank funding source")
        customer_id = self.cfg.dwolla_sandbox_destination_customer_id
        if customer_id:
            ids = {item.get("id") for item in self.dwolla.funding_sources(customer_id)}
            if fs.get("id") not in ids:
                raise Refusal("sandbox_destination_ineligible",
                              "Sandbox stand-in destination does not belong to the stand-in Customer")
        return {"id": "dwolla-sandbox-destination", "sandbox": True}
    def sandbox_destination_evidence(self, record):
        """Sandbox-mode seed evidence (Dwolla reads only): the amount
        of the PROCESSED credit transfer to the stand-in destination,
        in cents -- the sandbox analog of the real-Mercury-balance
        recheck. None until the credit reads processed with a legible
        amount; the worker holds the seed meanwhile."""
        credit_id = (record or {}).get("dwolla_credit_id")
        if not credit_id or self.dwolla is None: return None
        ev = self.dwolla.credit_evidence(credit_id)
        if ev.get("credit_status") not in CREDIT_DONE: return None
        return ev.get("amount_cents")
    def _check_destination_straddle_sandbox(self):
        """Sandbox-mode destination check (Straddle reads only, never
        Mercury): Meg's configured Straddle Customer reads back with
        the configured id and a legible status (get_customer enforces
        both). Returns a marker dict; sandbox callers never pass it
        to the Mercury balance helpers."""
        if self.straddle is None:
            raise Refusal("binding_missing", "No Straddle client configured", 500)
        customer = self.straddle.get_customer(self.cfg.straddle_customer_id)
        return {"id": "straddle-sandbox-destination", "sandbox": True,
                "customer_status": customer.get("status")}
    def straddle_sandbox_evidence(self, record):
        """Sandbox-mode seed evidence (Straddle reads only): the
        amount of the PAID charge_deposit funding event for this
        record's charge, in cents -- the sandbox analog of the
        real-Mercury-balance recheck. None until the funding event
        reads paid with a legible amount; the worker holds the seed
        meanwhile."""
        charge_id = (record or {}).get("pull_transaction_id")
        if not charge_id or self.straddle is None: return None
        ev = self.straddle.funding_evidence(charge_id)
        if ev.get("funding_status") not in FUNDING_DONE: return None
        return ev.get("funding_amount_cents")
    def moov_sandbox_mode(self):
        """Test-only Moov sandbox mode: the host flag alone governs.
        Moov has ONE API host for test and production -- which world
        the keys act on is decided by which account they belong to
        (test account vs production account), so there is no env value
        to cross-check the way the Dwolla/Straddle modes do. In a
        production deployment the flag must be set false; the rail
        gates and the signed-contract requirement still apply."""
        return bool(self.cfg.moov_sandbox_mode)
    def _check_destination_moov_sandbox(self):
        """Sandbox-mode destination check (Moov reads only, never
        Mercury): Meg's configured Moov account reads back with the
        configured id (get_account enforces the match). Returns a
        marker dict; sandbox callers never pass it to the Mercury
        balance helpers."""
        if self.moov is None:
            raise Refusal("binding_missing", "No Moov client configured", 500)
        self.moov.get_account(self.cfg.moov_account_id)
        return {"id": "moov-sandbox-destination", "sandbox": True}
    def moov_wallet_balance(self, record):
        """Moov wallet balance evidence: the available cents in Meg's
        Moov wallet right now (settled funds only). None when no Moov
        client is configured."""
        if self.moov is None: return None
        return self.moov.balance()["available_cents"]
    def moov_sandbox_evidence(self, record):
        """Sandbox-mode seed evidence (Moov reads only): the Moov
        wallet balance once this record's pull transfer reads settled
        -- the sandbox analog of the real-Mercury-balance recheck.
        None until the pull is settled; the worker holds the seed
        meanwhile."""
        transfer_id = (record or {}).get("pull_transaction_id")
        if not transfer_id or self.moov is None: return None
        ev = self.moov.pull_evidence(transfer_id)
        if ev.get("pull_status") not in SETTLED: return None
        return self.moov_wallet_balance(record)
    def _check_destination(self):
        """Pre-write Mercury reads: bound own Chase ••9804, active, eligible."""
        account = self.mercury.source_account(); recipient = self.mercury.recipient()
        if recipient.get("id") != self.cfg.mercury_own_recipient_id:
            raise Refusal("wrong_recipient", "Recipient does not match the bound own account", 403)
        if str(recipient.get("status") or "active").lower() not in {"active", "enabled"}:
            raise Refusal("recipient_inactive", "Bound recipient is not active")
        last4 = exposed_last4(recipient)
        if last4 and last4 != self.cfg.expected_destination_last4:
            raise Refusal("wrong_recipient", "Recipient last4 does not match the bound own account", 403)
        if self.cfg.private_push_method == "rtp":
            if account.get("canSendRealTimePayments") is not True or not recipient.get("realTimePaymentRoutingInfo"):
                raise Refusal("rtp_ineligible", "RTP not eligible; no ACH fallback")
        elif not (recipient.get("electronicRoutingInfo") or recipient.get("achRoutingInfo")):
            raise Refusal("ach_ineligible", "Recipient has no ACH routing info on file; no RTP fallback")
        return account
    def one_push_and_go(self, *, amount_cents, idempotency_key):
        """Start (or replay) one end-to-end operation. Sends only the pull;
        the push happens in advance() after settlement evidence."""
        if not isinstance(amount_cents, int) or isinstance(amount_cents, bool) or amount_cents <= 0:
            raise Refusal("invalid_amount", "amount_cents must be a positive integer")
        if self.cfg.private_push_method not in {"rtp", "ach"}:
            raise Refusal("invalid_method", "PRIVATE_PUSH_METHOD must be 'rtp' or 'ach'; no fallback", 500)
        if not idempotency_key or len(str(idempotency_key)) < 8 or len(str(idempotency_key)) > 200:
            raise Refusal("invalid_idempotency_key", "Explicit Idempotency-Key (8-200 chars) required")
        key = str(idempotency_key); request_hash = self._hash(amount_cents)
        existing = self.store.get(key)
        if existing: return self._replay(existing, request_hash)
        if self.cfg.push_only_mode:
            # Push-only mode (PUSH_ONLY_MODE): this command starts a
            # pull, and the injector never pulls in this mode. Refused
            # before any record is created or any provider is called;
            # the push leg runs only through the ledger orchestrator
            # against the settled pool balance (see double_entry).
            raise Refusal("push_only_mode",
                "Push-only mode is ON (PUSH_ONLY_MODE): the injector pushes "
                "only and never initiates a pull", 403)
        provider_name = self._provider_name()
        if self.cfg.pull_provider not in {"plaid", "dwolla", "straddle", "moov"}:
            raise Refusal("invalid_provider", "PULL_PROVIDER must be 'plaid', 'dwolla', 'straddle' or 'moov'", 500)
        if provider_name == "dwolla":
            if not self.cfg.dwolla_enabled: raise Refusal("disabled", "Dwolla rail gate is OFF", 403)
            if not self.cfg.dwolla_pull_enabled: raise Refusal("pull_disabled", "Dwolla pull gate is OFF", 403)
        elif provider_name == "straddle":
            if not self.cfg.straddle_enabled: raise Refusal("disabled", "Straddle rail gate is OFF", 403)
            if not self.cfg.straddle_pull_enabled: raise Refusal("pull_disabled", "Straddle pull gate is OFF", 403)
        elif provider_name == "moov":
            if not self.cfg.moov_enabled: raise Refusal("disabled", "Moov rail gate is OFF", 403)
            if not self.cfg.moov_pull_enabled: raise Refusal("pull_disabled", "Moov pull gate is OFF", 403)
            if self.cfg.moov_push_method not in {"ach", "rtp"}:
                raise Refusal("invalid_push_method", "MOOV_PUSH_METHOD must be 'ach' or 'rtp'", 500)
        else:
            if not self.cfg.enabled: raise Refusal("disabled", "1 Push and Go gate is OFF", 403)
            if not self.cfg.ach_pull_enabled: raise Refusal("pull_disabled", "ACH pull gate is OFF", 403)
        if self.cfg.per_transfer_cap_cents <= 0 or self.cfg.daily_cap_cents <= 0:
            raise Refusal("caps_invalid", "Caps must be positive", 500)
        if amount_cents > self.cfg.per_transfer_cap_cents:
            raise Refusal("per_transfer_cap_exceeded", "Per-transfer cap exceeded")
        if amount_cents > self.cfg.daily_cap_cents:
            raise Refusal("daily_cap_exceeded", "Daily cap exceeded")
        if provider_name == "dwolla":
            if self.dwolla_sandbox_mode():
                # Sandbox mode: the Mercury binding and the recorded
                # consent reference are satisfied by the Dwolla
                # sandbox stand-ins (test fixtures only; no real
                # account is debited, so no real consent exists to
                # record). The Dwolla binding itself is still required
                # in full.
                if not (self.cfg.dwolla_key and self.cfg.dwolla_secret
                        and self.cfg.dwolla_customer_id
                        and (self.cfg.dwolla_funding_source_id
                             or self.cfg.dwolla_plaid_processor_token)
                        and self.cfg.dwolla_mercury_funding_source_id
                        and self.dwolla is not None):
                    raise Refusal("binding_missing", "Host Dwolla sandbox binding is not configured", 500)
            elif not (self.cfg.mercury_api_token and self.cfg.mercury_source_account_id
                    and self.cfg.mercury_own_recipient_id and self.cfg.dwolla_key
                    and self.cfg.dwolla_secret and self.cfg.dwolla_customer_id
                    and (self.cfg.dwolla_funding_source_id
                         or self.cfg.dwolla_plaid_processor_token)
                    and self.cfg.dwolla_mercury_funding_source_id
                    and self.cfg.ach_authorization_ref and self.dwolla is not None):
                raise Refusal("binding_missing", "Host Dwolla pull/push binding or recorded ACH consent is not configured", 500)
        elif provider_name == "straddle":
            if self.straddle_sandbox_mode():
                # Sandbox mode: the Mercury binding and the recorded
                # consent reference are satisfied by the Straddle
                # sandbox stand-ins (test fixtures only; no real
                # account is debited, so no real consent exists to
                # record). The Straddle binding itself is still
                # required in full.
                if not (self.cfg.straddle_api_key
                        and self.cfg.straddle_customer_id
                        and self.cfg.straddle_paykey
                        and self.straddle is not None):
                    raise Refusal("binding_missing", "Host Straddle sandbox binding is not configured", 500)
            elif not (self.cfg.mercury_api_token and self.cfg.mercury_source_account_id
                    and self.cfg.mercury_own_recipient_id and self.cfg.straddle_api_key
                    and self.cfg.straddle_customer_id and self.cfg.straddle_paykey
                    and self.cfg.ach_authorization_ref and self.straddle is not None):
                raise Refusal("binding_missing", "Host Straddle pull/push binding or recorded ACH consent is not configured", 500)
        elif provider_name == "moov":
            if self.moov_sandbox_mode():
                # Sandbox mode: the Mercury binding and the recorded
                # consent reference are satisfied by the Moov test
                # account's stand-ins (test fixtures only; no real
                # account is debited, so no real consent exists to
                # record). The Moov binding itself is still required
                # in full.
                if not (self.cfg.moov_api_key_id and self.cfg.moov_api_secret
                        and self.cfg.moov_account_id
                        and self.cfg.moov_source_payment_method_id
                        and self.moov is not None):
                    raise Refusal("binding_missing", "Host Moov sandbox binding is not configured", 500)
            elif not (self.cfg.mercury_api_token and self.cfg.mercury_source_account_id
                    and self.cfg.mercury_own_recipient_id and self.cfg.moov_api_key_id
                    and self.cfg.moov_api_secret and self.cfg.moov_account_id
                    and self.cfg.moov_source_payment_method_id
                    and self.cfg.ach_authorization_ref and self.moov is not None):
                raise Refusal("binding_missing", "Host Moov pull/push binding or recorded ACH consent is not configured", 500)
        elif not (self.cfg.mercury_api_token and self.cfg.mercury_source_account_id
                and self.cfg.mercury_own_recipient_id and self.cfg.plaid_client_id
                and self.cfg.plaid_secret and self.cfg.plaid_access_token
                and self.cfg.plaid_account_id and self.cfg.plaid_legal_name
                and self.cfg.ach_authorization_ref and self.plaid is not None):
            raise Refusal("binding_missing", "Host pull/push binding or recorded ACH consent is not configured", 500)
        if provider_name == "dwolla" and self.dwolla_sandbox_mode():
            self._check_destination_sandbox()  # Dwolla reads only; never Mercury
        elif provider_name == "straddle" and self.straddle_sandbox_mode():
            self._check_destination_straddle_sandbox()  # Straddle reads only; never Mercury
        elif provider_name == "moov" and self.moov_sandbox_mode():
            self._check_destination_moov_sandbox()  # Moov reads only; never Mercury
        else:
            self._check_destination()  # never pull toward a wrong/ineligible destination
        provider = self._provider_for()
        if provider_name == "plaid":
            available = provider.available_cents()
            if available is None:
                raise Refusal("balance_unavailable", "Authorized account balance unavailable", 502)
            if available < amount_cents:
                # Refused before any record or write: the same key may be
                # presented again when Meg's authorized account has the money.
                raise Refusal("insufficient_balance", "Authorized account balance is below the command amount; nothing pulled or pushed")
        # Dwolla, Straddle and Moov rails: no pre-pull balance check
        # exists (none can read the external account's balance). An
        # underfunded debit returns as a failed transfer/charge ->
        # PULL_RETURNED; it never seeds or pushes.
        record = {"idempotency_key": key, "request_hash": request_hash, "amount_cents": amount_cents,
          "method": self.cfg.private_push_method, "state": "PULL_SUBMITTING",
          "destination_last4": self.cfg.expected_destination_last4,
          "pull_idempotency_key": derive_key(key, "pull"),
          "push_idempotency_key": derive_key(key, "push"),
          "pull_transaction_id": None, "pull_status": None, "sweep_reference": None,
          "ledger_available_cents": None, "ledger_observed_at": None,
          "ledger_sweep_id": None, "ledger_sweep_status": None,
          "ledger_sweep_idempotency_key": None,
          "pull_provider": provider_name,
          "dwolla_balance_cents": None, "dwolla_observed_at": None,
          "dwolla_credit_id": None, "dwolla_credit_status": None,
          "dwolla_credit_idempotency_key": None,
          "straddle_funding_event_id": None, "straddle_funding_status": None,
          "straddle_funding_observed_at": None,
          "moov_balance_cents": None, "moov_observed_at": None,
          "unknown_stage": None, "provider_transaction_id": None, "provider_status": None,
          "error": None, "created_date": datetime.now(timezone.utc).date().isoformat(),
          "settled_observed_at": None, "claim_owner": None, "claim_expires_at": None,
          "next_attempt_at": None, "attempts": 0}
        record, created = self.store.insert(record, self.cfg.daily_cap_cents)
        if not created: return self._replay(record, request_hash)
        self.store.audit("pull_submitting", key, record["pull_idempotency_key"])
        try:
            result = provider.pull(amount_cents=amount_cents,
                                   idempotency_key=record["pull_idempotency_key"])
        except ProviderDefinite as e:
            r = self.store.update(key, state="REJECTED", error=str(e)[:300])
            self.store.audit("pull_rejected", key, str(e)[:200]); return self.public(r)
        except ProviderAmbiguous as e:
            r = self.store.update(key, state="UNKNOWN", unknown_stage="pull", error=str(e)[:300])
            self.store.audit("unknown", key, f"pull: {str(e)[:200]}"); return self.public(r)
        r = self.store.update(key, state="PULL_PENDING", error=None, **result)
        self.store.audit("pull_pending", key, result["pull_status"]); return self.public(r)
    def poll_settlement(self, r):
        """Read-only settlement evidence for a PULL_PENDING record, read
        from the record's own pull provider (Plaid Transfer, Dwolla,
        Straddle or Moov)."""
        key = r["idempotency_key"]
        provider = self._provider_for(r)
        evidence = (provider.pull_evidence(r["pull_transaction_id"])
                    if hasattr(provider, "pull_evidence")
                    else {"pull_status": provider.pull_status(r["pull_transaction_id"])})
        status = evidence["pull_status"]
        if status in RETURNED:
            r = self.store.update(key, state="PULL_RETURNED", pull_status=status,
                                  error="ACH pull returned/failed; never seeded or pushed")
            self.store.audit("pull_returned", key, status); return r
        if status not in SETTLED:
            return self.store.update(key, pull_status=status)
        r = self.store.update(key, state="PULL_SETTLED", pull_status=status, error=None,
            settled_observed_at=evidence.get("settled_at")
                or datetime.now(timezone.utc).isoformat())
        self.store.audit("pull_settled", key, status); return r
    def advance(self, key, *, sweep_reference=None):
        """API progress call: reads settlement evidence and records a sweep
        reference only. It NEVER seeds and NEVER pushes -- the background
        worker is the authoritative seeder. UNKNOWN/terminal never resend."""
        r = self.store.get(key)
        if not r: raise Refusal("not_found", "Operation not found", 404)
        if r["state"] in {"PULL_SUBMITTING", "PUSH_SUBMITTING"}:
            stage = "pull" if r["state"] == "PULL_SUBMITTING" else "push"
            r = self.store.update(key, state="UNKNOWN", unknown_stage=stage,
                                  error=f"interrupted during {stage} write")
            self.store.audit("unknown", key, f"{stage}: interrupted"); return self.public(r)
        if r["state"] == "PULL_PENDING":
            r = self.poll_settlement(r)
        if r["state"] == "PULL_SETTLED" and sweep_reference and not r.get("sweep_reference"):
            r = self.store.update(key, sweep_reference=str(sweep_reference)[:200],
                                  next_attempt_at=None)  # worker may act at once
            self.store.audit("sweep_recorded", key, r["sweep_reference"])
        if r["state"] == "SUBMITTED" and r.get("provider_transaction_id"):
            return self.public(self.store.update(
                key, provider_status=self.mercury.transaction_status(r["provider_transaction_id"])))
        return self.public(r)
    def push_seeded(self, key):
        """The single push, called by the worker only after a justified seed
        exists. Holds (no write) if gates are off or Mercury is short."""
        r = self.store.get(key)
        if not r or r["state"] != "SEEDED" or not self.store.get_seed(key):
            return r  # no justified seed, no push -- ever
        if not (self._master_on(r.get("pull_provider")) and self.cfg.push_enabled):
            return r
        if r.get("pull_provider") == "dwolla" and self.dwolla_sandbox_mode():
            # Sandbox mode: the push leg is a Dwolla transfer between
            # the sandbox stand-ins (see DwollaPullClient.sandbox_push);
            # production Mercury is never called. Destination is
            # rechecked against Dwolla first, exactly like the Mercury
            # path rechecks its recipient before writing.
            self._check_destination_sandbox()
            r = self.store.update(key, state="PUSH_SUBMITTING")
            self.store.audit("push_submitting", key, r["push_idempotency_key"])
            try:
                result = self.dwolla.sandbox_push(
                    amount_cents=r["amount_cents"],
                    idempotency_key=r["push_idempotency_key"])
            except ProviderDefinite as e:
                r = self.store.update(key, state="REJECTED", error=str(e)[:300])
                self.store.audit("push_rejected", key, str(e)[:200]); return r
            except ProviderAmbiguous as e:
                r = self.store.update(key, state="UNKNOWN", unknown_stage="push", error=str(e)[:300])
                self.store.audit("unknown", key, f"push: {str(e)[:200]}"); return r
            r = self.store.update(key, state="SUBMITTED", error=None,
                                  provider_transaction_id=result["provider_transaction_id"],
                                  provider_status=result["provider_status"])
            self.store.audit("submitted", key, "dwolla-sandbox"); return r
        if r.get("pull_provider") == "straddle" and self.straddle_sandbox_mode():
            # Sandbox mode: the push leg is ONE Straddle payout to
            # the configured paykey (see StraddleClient.sandbox_push);
            # production Mercury is never called. Destination is
            # rechecked against Straddle first, exactly like the
            # Mercury path rechecks its recipient before writing.
            self._check_destination_straddle_sandbox()
            r = self.store.update(key, state="PUSH_SUBMITTING")
            self.store.audit("push_submitting", key, r["push_idempotency_key"])
            try:
                result = self.straddle.sandbox_push(
                    amount_cents=r["amount_cents"],
                    idempotency_key=r["push_idempotency_key"])
            except ProviderDefinite as e:
                r = self.store.update(key, state="REJECTED", error=str(e)[:300])
                self.store.audit("push_rejected", key, str(e)[:200]); return r
            except ProviderAmbiguous as e:
                r = self.store.update(key, state="UNKNOWN", unknown_stage="push", error=str(e)[:300])
                self.store.audit("unknown", key, f"push: {str(e)[:200]}"); return r
            r = self.store.update(key, state="SUBMITTED", error=None,
                                  provider_transaction_id=result["provider_transaction_id"],
                                  provider_status=result["provider_status"])
            self.store.audit("submitted", key, "straddle-sandbox"); return r
        if r.get("pull_provider") == "moov" and self.moov_sandbox_mode():
            # Sandbox mode: the push leg is ONE Moov transfer out of
            # the test account's wallet (see MoovClient.sandbox_push);
            # production Mercury is never called. Destination is
            # rechecked against Moov first, exactly like the Mercury
            # path rechecks its recipient before writing.
            self._check_destination_moov_sandbox()
            r = self.store.update(key, state="PUSH_SUBMITTING")
            self.store.audit("push_submitting", key, r["push_idempotency_key"])
            try:
                result = self.moov.sandbox_push(
                    amount_cents=r["amount_cents"],
                    idempotency_key=r["push_idempotency_key"])
            except ProviderDefinite as e:
                r = self.store.update(key, state="REJECTED", error=str(e)[:300])
                self.store.audit("push_rejected", key, str(e)[:200]); return r
            except ProviderAmbiguous as e:
                r = self.store.update(key, state="UNKNOWN", unknown_stage="push", error=str(e)[:300])
                self.store.audit("unknown", key, f"push: {str(e)[:200]}"); return r
            r = self.store.update(key, state="SUBMITTED", error=None,
                                  provider_transaction_id=result["provider_transaction_id"],
                                  provider_status=result["provider_status"])
            self.store.audit("submitted", key, "moov-sandbox"); return r
        if r.get("pull_provider") == "moov":
            # Production Moov: the push leg is a Moov transfer out of
            # Meg's Moov wallet, executed ONLY through the assigned
            # account's rail-token binding. There is NO Mercury
            # fallback on this rail -- Moov money never touches
            # Mercury. Without the assigned gate the operation holds
            # at SEEDED, exactly like a gate being off.
            if self.cfg.assigned_account_enabled:
                return self.assigned.execute_push(r)
            return r
        if self.cfg.assigned_account_enabled:
            # Meg's settled push design: the push runs ONLY through the
            # assigned account's rail-token binding. The executor
            # refuses (no provider write) without an assigned account,
            # a token binding, or within caps; a Refusal here surfaces
            # to the worker as a hold, never a Mercury fallback push.
            return self.assigned.execute_push(r)
        account = self._check_destination()
        if balance_cents(account) < r["amount_cents"]:
            return r  # never push short, seed or not
        r = self.store.update(key, state="PUSH_SUBMITTING")
        self.store.audit("push_submitting", key, r["push_idempotency_key"])
        try:
            result = self.mercury.send(amount_cents=r["amount_cents"], method=r["method"],
                                       idempotency_key=r["push_idempotency_key"])
        except ProviderDefinite as e:
            r = self.store.update(key, state="REJECTED", error=str(e)[:300])
            self.store.audit("push_rejected", key, str(e)[:200]); return r
        except ProviderAmbiguous as e:
            r = self.store.update(key, state="UNKNOWN", unknown_stage="push", error=str(e)[:300])
            self.store.audit("unknown", key, f"push: {str(e)[:200]}"); return r
        r = self.store.update(key, state="SUBMITTED", error=None,
                              provider_transaction_id=result["provider_transaction_id"],
                              provider_status=result["provider_status"])
        self.store.audit("submitted", key, r["method"]); return r
    def get(self, key):
        r = self.store.get(key)
        if not r: raise Refusal("not_found", "Operation not found", 404)
        return self.public(r)
    def recover(self, key, *, outcome, evidence, provider_transaction_id=None, pull_transaction_id=None):
        """Manual UNKNOWN recovery only, from provider dashboard/support
        evidence. Never resends a write."""
        r = self.store.get(key)
        if not r: raise Refusal("not_found", "Operation not found", 404)
        if r["state"] != "UNKNOWN": raise Refusal("not_unknown", "Only UNKNOWN operations can be manually recovered", 409)
        if not evidence or len(str(evidence)) < 10:
            raise Refusal("evidence_required", "evidence (>=10 chars) required")
        if outcome == "rejected":
            fields = {"state": "REJECTED", "error": "manual_recovery: confirmed not created"}
        elif outcome == "pull_pending" and r.get("unknown_stage") == "pull" and pull_transaction_id:
            fields = {"state": "PULL_PENDING", "pull_transaction_id": str(pull_transaction_id),
                      "pull_status": "pending", "unknown_stage": None, "error": None}
        elif outcome == "submitted" and r.get("unknown_stage") == "push" and provider_transaction_id:
            fields = {"state": "SUBMITTED", "provider_transaction_id": str(provider_transaction_id),
                      "provider_status": "manual_recovery", "unknown_stage": None, "error": None}
        else:
            raise Refusal("evidence_required",
                "outcome must match the unknown stage: pull_pending+pull_transaction_id, submitted+provider_transaction_id, or rejected")
        out = self.store.update(key, **fields)
        self.store.audit("manual_recovery", key, f"{outcome}: {str(evidence)[:200]}")
        return self.public(out)
