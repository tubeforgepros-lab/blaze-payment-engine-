"""Assigned account + rail-token push: Meg's settled push design.

In Meg's own terms: an ASSIGNED ACCOUNT is created, and the RAIL TOKEN
bound to that assigned account is what pushes the money.

  - One assigned account per rail, held in the store as identifiers
    only (provider, provider customer/account id, funding-source id,
    status, timestamps). For Dwolla it is the TubeForge Digital
    Verified Customer plus its funding source; for Plaid it is the
    authorized linked account slot; for Straddle it is Meg's own
    Straddle Customer plus her paykey (the store holds the paykey id);
    for Moov it is Meg's own Moov account (the store holds the
    account id).
  - The rail token itself lives ONLY in private host config: Dwolla's
    key/secret (the client fetches, caches and refreshes the OAuth
    access token), Plaid's access token for the linked account, or
    Straddle's API key plus the paykey token value, or Moov's API key
    pair (the client fetches, caches and refreshes the OAuth access
    token).
    Token values are never hardcoded, logged, stored in the database
    or returned; status surfaces answer only whether a binding is
    configured (bool).
  - Creation goes through the provider client interface, gated by
    ASSIGNED_ACCOUNT_ENABLED (default OFF).
  - The push leg, when ASSIGNED_ACCOUNT_ENABLED is on, runs ONLY
    through the assigned account's token binding (see
    Injector.push_seeded). The executor refuses -- clear error, no
    provider write -- when there is no assigned account, no token
    binding, a gate is off, or the amount exceeds the per-transfer
    cap. One master Idempotency-Key authorizes at most one push: the
    provider write carries the stable push key derived from the
    master key, and a replay returns the original record with no
    second provider write. An ambiguous provider outcome blocks the
    operation in UNKNOWN (stage "push") and is never blindly resent,
    exactly like the pull leg.

The push draws on settled pool funds only: the executor runs solely
on a SEEDED record, i.e. after the background worker's justified seed
from settled provider evidence. It changes nothing about the pull,
Ledger, sweep or seeder logic.
"""
from datetime import datetime, timezone

from .errors import ProviderAmbiguous, ProviderDefinite, Refusal

ACTIVE_STATUSES = {"active", "verified"}
PROVIDERS = ("dwolla", "plaid", "straddle", "moov")


def _now():
    return datetime.now(timezone.utc).isoformat()


class AssignedAccountPusher:
    def __init__(self, cfg, store, dwolla=None, plaid=None, straddle=None,
                 moov=None):
        self.cfg = cfg; self.store = store
        self._clients = {"dwolla": dwolla, "plaid": plaid,
                         "straddle": straddle, "moov": moov}

    # -- binding / account state (booleans and identifiers only) ----------
    def client_for(self, provider):
        return self._clients.get(provider)

    def token_binding_configured(self, provider):
        """Whether the rail token for the assigned account is present
        in host config. Delegates to the provider client when it can
        answer; the token value itself is never touched here."""
        client = self.client_for(provider)
        if client is not None and hasattr(client, "token_configured"):
            return bool(client.token_configured())
        if provider == "dwolla":
            return bool(self.cfg.dwolla_key and self.cfg.dwolla_secret)
        if provider == "plaid":
            return bool(self.cfg.plaid_client_id and self.cfg.plaid_secret
                        and self.cfg.plaid_access_token)
        if provider == "straddle":
            return bool(self.cfg.straddle_api_key)
        if provider == "moov":
            return bool(self.cfg.moov_api_key_id and self.cfg.moov_api_secret)
        return False

    def get_account(self, provider):
        return self.store.get_assigned_account(provider)

    def configured(self, provider):
        """True only when an active assigned account exists AND its
        rail-token binding is configured. Health-safe: booleans only,
        no identifiers, no token material."""
        account = self.get_account(provider)
        return bool(account and account.get("status") in ACTIVE_STATUSES
                    and self.token_binding_configured(provider))

    # -- creation (enrollment, through the provider client interface) -----
    def create_assigned_account(self, provider, enrollment=None, *,
                                idempotency_key):
        if provider not in PROVIDERS:
            raise Refusal("invalid_provider",
                          "Assigned account provider must be 'dwolla', 'plaid', 'straddle' or 'moov'", 500)
        if not self.cfg.assigned_account_enabled:
            raise Refusal("assigned_account_disabled",
                          "Assigned account gate is OFF", 403)
        if not idempotency_key or len(str(idempotency_key)) < 8:
            raise Refusal("invalid_idempotency_key",
                          "Explicit enrollment Idempotency-Key required")
        client = self.client_for(provider)
        if client is None or not hasattr(client, "create_assigned_account"):
            raise Refusal("assigned_client_missing",
                          f"No {provider} client configured for assigned account creation", 500)
        if not self.token_binding_configured(provider):
            raise Refusal("token_binding_missing",
                          "Rail token binding is not configured in host settings", 500)
        result = client.create_assigned_account(
            enrollment or {}, idempotency_key=str(idempotency_key))
        now = _now()
        existing = self.get_account(provider)
        record = {"provider": provider,
                  "provider_customer_id": result.get("provider_customer_id"),
                  "funding_source_id": result.get("funding_source_id"),
                  "status": result.get("status") or "pending",
                  "created_at": (existing or {}).get("created_at") or now,
                  "updated_at": now}
        record = self.store.put_assigned_account(record)
        self.store.audit("assigned_account_created", provider,
                         str(record["provider_customer_id"]))
        return record

    # -- the push executor --------------------------------------------------
    def execute_push(self, record):
        """The single push for one SEEDED operation, executed through
        the assigned account's token binding. Refusals happen before
        any provider write; provider failure semantics match the pull
        leg (definite -> REJECTED, ambiguous -> UNKNOWN, never resent)."""
        key = record["idempotency_key"]
        if record["state"] == "SUBMITTED" and record.get("provider_transaction_id"):
            return record  # replay: original result, no second write
        if record["state"] != "SEEDED":
            raise Refusal("not_seeded",
                          "Push requires a justified seed from settled funds", 409)
        provider = record.get("pull_provider") or "plaid"
        master_on = {"dwolla": self.cfg.dwolla_enabled,
                     "straddle": self.cfg.straddle_enabled,
                     "moov": self.cfg.moov_enabled}.get(
                         provider, self.cfg.enabled)
        if not master_on:
            raise Refusal("disabled", "1 Push and Go gate is OFF", 403)
        if not self.cfg.assigned_account_enabled:
            raise Refusal("assigned_account_disabled",
                          "Assigned account gate is OFF", 403)
        if not self.cfg.push_enabled:
            raise Refusal("push_disabled", "Push gate is OFF", 403)
        account = self.get_account(provider)
        if not account:
            raise Refusal("assigned_account_missing",
                          "No assigned account exists for this rail", 500)
        if account.get("status") not in ACTIVE_STATUSES:
            raise Refusal("assigned_account_inactive",
                          "Assigned account is not active/verified", 500)
        client = self.client_for(provider)
        if client is None or not hasattr(client, "push"):
            raise Refusal("assigned_client_missing",
                          f"No {provider} client configured for the assigned push", 500)
        if not self.token_binding_configured(provider):
            raise Refusal("token_binding_missing",
                          "Rail token binding is not configured in host settings", 500)
        if record["amount_cents"] > self.cfg.per_transfer_cap_cents:
            raise Refusal("per_transfer_cap_exceeded", "Per-transfer cap exceeded")
        r = self.store.update(key, state="PUSH_SUBMITTING")
        self.store.audit("assigned_push_submitting", key,
                         record["push_idempotency_key"])
        try:
            result = client.push(assigned_account=account,
                                 amount_cents=record["amount_cents"],
                                 idempotency_key=record["push_idempotency_key"])
        except ProviderDefinite as e:
            r = self.store.update(key, state="REJECTED", error=str(e)[:300])
            self.store.audit("push_rejected", key, str(e)[:200]); return r
        except ProviderAmbiguous as e:
            r = self.store.update(key, state="UNKNOWN", unknown_stage="push",
                                  error=str(e)[:300])
            self.store.audit("unknown", key, f"push: {str(e)[:200]}"); return r
        r = self.store.update(key, state="SUBMITTED", error=None,
                              provider_transaction_id=result["provider_transaction_id"],
                              provider_status=result["provider_status"])
        self.store.audit("submitted", key, f"assigned:{provider}")
        return r
