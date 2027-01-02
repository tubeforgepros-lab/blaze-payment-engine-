"""Rail adapters for the parallel push router.

One adapter per push-capable rail that genuinely exists in this
codebase, each exposing the ledger orchestrator's RailExecutor
shape -- push(*, amount_cents, idempotency_key) -- plus the two
optional capabilities the router uses when a rail offers them:

  - accepts_method: the adapter can execute a router-chosen
    transfer method (only Moov today: its push method is a config
    value, so the adapter rebuilds its client from a replaced
    config carrying the chosen method -- the method recorded for a
    push is always the method that actually executes).
  - status(*, idempotency_key, provider_transaction_id): a
    read-only status query for the router's refresh pass, offered
    only by rails whose client has an authoritative status read
    (Hyperswitch, Moov, Lithic). Rails without one simply do not
    offer it; their accepted pushes are never re-queried.

Every adapter here is a PUSH-ONLY rail: pull() refuses
unconditionally, exactly like the Hyperswitch adapter.
"""
from dataclasses import replace
from datetime import datetime, timedelta, timezone

from ..double_entry.orchestrator import RailExecutor
from ..errors import ProviderAmbiguous, ProviderDefinite, Refusal
from ..hyperswitch.adapter import HyperswitchRailAdapter
from ..lithic.adapter import LithicRailAdapter
from ..sequence.adapter import SequenceRailAdapter


class AssignedRailAdapter(RailExecutor):
    """Wraps a provider client whose push executes through the
    assigned account's rail-token binding -- the Straddle, Moov and
    Plaid clients all share that shape:
    push(assigned_account=..., amount_cents=..., idempotency_key=...).
    The assigned account is looked up at push time (a local store
    read, never a network call); a missing account is a definite
    failure -- nothing was sent."""

    accepts_method = False

    def __init__(self, provider, client, account_lookup=None):
        self.provider = provider
        self.client = client
        self.account_lookup = account_lookup

    def pull(self, *, amount_cents, idempotency_key):
        raise Refusal("push_only_rail",
                      f"The {self.provider} router adapter is a "
                      f"push-only rail; it never pulls", 403)

    def _client_for(self, method):
        return self.client

    def push(self, *, amount_cents, idempotency_key, method=None):
        account = self.account_lookup(self.provider) \
            if self.account_lookup is not None else None
        if not account:
            raise ProviderDefinite(
                f"No assigned account exists for the {self.provider} rail")
        return self._client_for(method).push(
            assigned_account=account, amount_cents=amount_cents,
            idempotency_key=idempotency_key)


class MoovRailAdapter(AssignedRailAdapter):
    """Moov, with genuine method selection. Moov's push method
    (MOOV_PUSH_METHOD: ach | rtp) is a config value the client reads
    at push time, so when the router chooses a method the adapter
    rebuilds its client from a replaced config carrying that method
    (client construction is network-free; the OAuth token is fetched
    lazily by the client itself). Without a client factory the
    adapter executes only the config-pinned method, and that is
    also all its registration declares."""

    accepts_method = True

    def __init__(self, client, account_lookup=None, cfg=None,
                 client_factory=None):
        super().__init__("moov", client, account_lookup)
        self.cfg = cfg
        self.client_factory = client_factory

    def _client_for(self, method):
        if method and self.cfg is not None \
                and self.client_factory is not None \
                and method != self.cfg.moov_push_method:
            return self.client_factory(
                replace(self.cfg, moov_push_method=method))
        return self.client

    def status(self, *, idempotency_key, provider_transaction_id):
        """Authoritative read: Moov's transfer evidence (GET only).
        Returns the rail's own status vocabulary; the router
        normalizes it."""
        ev = self.client.transfer_evidence(provider_transaction_id)
        return {"provider_status": ev["status"], "effective_date": None}


class HyperswitchRouterAdapter(RailExecutor):
    """The Hyperswitch payout rail for the router: push delegates to
    the existing HyperswitchRailAdapter (orchestrator -> service ->
    Payouts API), and the status hook is the service's authoritative
    GET refresh, keyed by the same key the payout was created with."""

    accepts_method = False

    def __init__(self, service):
        self.service = service
        self._delegate = HyperswitchRailAdapter(service)

    def pull(self, *, amount_cents, idempotency_key):
        return self._delegate.pull(amount_cents=amount_cents,
                                   idempotency_key=idempotency_key)

    def push(self, *, amount_cents, idempotency_key):
        return self._delegate.push(amount_cents=amount_cents,
                                   idempotency_key=idempotency_key)

    def status(self, *, idempotency_key, provider_transaction_id):
        rec = self.service.refresh_status(idempotency_key)
        return {"provider_status": rec["state"].lower(),
                "effective_date": None}


class LithicRouterAdapter(RailExecutor):
    """The Lithic push rail for the router: push delegates to the
    existing LithicRailAdapter (orchestrator -> service ->
    POST /payments, the ACH credit origination out of the
    OPERATING account), and the status hook is the service's
    authoritative GET refresh, keyed by the same key the payment
    was created with (the same shape as the Hyperswitch router
    adapter)."""

    accepts_method = False

    def __init__(self, service):
        self.service = service
        self._delegate = LithicRailAdapter(service)

    def pull(self, *, amount_cents, idempotency_key):
        return self._delegate.pull(amount_cents=amount_cents,
                                   idempotency_key=idempotency_key)

    def push(self, *, amount_cents, idempotency_key):
        return self._delegate.push(amount_cents=amount_cents,
                                   idempotency_key=idempotency_key)

    def status(self, *, idempotency_key, provider_transaction_id):
        rec = self.service.refresh_status(idempotency_key)
        return {"provider_status": rec["state"].lower(),
                "effective_date": None}


class SequenceRouterAdapter(RailExecutor):
    """The Sequence push rail for the router: push delegates to
    the existing SequenceRailAdapter (orchestrator -> service ->
    the configured Platform API write: POST /rules/{rule_id}/
    trigger when a rule id is configured, else the direct
    POST /transfers). The adapter offers NO status hook: no
    authoritative Sequence run-status read is wired in this
    codebase, so an accepted push is never re-queried by the
    router's refresh pass (the same discipline as the Nacha rail,
    which offers none either)."""

    accepts_method = False

    def __init__(self, service):
        self.service = service
        self._delegate = SequenceRailAdapter(service)

    def pull(self, *, amount_cents, idempotency_key):
        return self._delegate.pull(amount_cents=amount_cents,
                                   idempotency_key=idempotency_key)

    def push(self, *, amount_cents, idempotency_key):
        return self._delegate.push(amount_cents=amount_cents,
                                   idempotency_key=idempotency_key)


# Nacha generate() refusals, split by what they mean for a routed
# push. Pre-write refusals (gate off, config missing, key reuse)
# happen before the moov-ach service is touched: nothing was built,
# so the failure is DEFINITE and the router may fall through.
_NACHA_PRE_WRITE = {"nacha_disabled", "nacha_not_configured",
                    "idempotency_hash_mismatch", "nacha_test_mode_off"}
# Transport refusals from the self-hosted moov-ach service mean the
# create/validate/read may or may not have landed server-side: the
# state is unclear, so they are AMBIGUOUS and the router stops --
# the deterministic file id makes a later manual replay safe, but
# no other rail may fire behind an unclear Nacha outcome.
_NACHA_TRANSPORT = {"moov_ach_unreachable", "moov_ach_malformed",
                    "moov_ach_file_missing"}


def _next_business_day(now=None):
    """Mirror of injector/nacha/service.py's rule (tomorrow, skipping
    Saturday/Sunday), in the Nacha YYMMDD format. The adapter passes
    the date INTO generate(), so the date it reports back is the
    date the file itself carries -- rail-reported, never assumed."""
    d = (now or datetime.now(timezone.utc)).date() + timedelta(days=1)
    while d.weekday() >= 5:  # Saturday/Sunday -> Monday
        d += timedelta(days=1)
    return d.strftime("%y%m%d")


class NachaRailAdapter(RailExecutor):
    """The Nacha credit leg for the router: a push composes,
    validates and STAGES the credit-only Nacha file (in push-only
    mode) through NachaOriginator.generate(). Staging is the rail's
    acceptance -- the file moves money only when an ODFI submits it,
    which is outside this code (see the README's Nacha section) --
    so a staged file is this rail's final state and the adapter
    offers no status hook. The result carries the file's effective
    entry date as the rail-reported effective date."""

    accepts_method = False

    def __init__(self, originator):
        self.originator = originator

    def pull(self, *, amount_cents, idempotency_key):
        raise Refusal("push_only_rail",
                      "The Nacha router adapter is a push-only rail; "
                      "it never pulls", 403)

    def push(self, *, amount_cents, idempotency_key):
        effective = _next_business_day()
        try:
            record = self.originator.generate(
                {"idempotency_key": idempotency_key,
                 "amount_cents": amount_cents},
                effective_entry_date=effective)
        except Refusal as e:
            if e.code in _NACHA_TRANSPORT:
                raise ProviderAmbiguous(str(e)) from e
            if e.code in _NACHA_PRE_WRITE:
                raise ProviderDefinite(str(e)) from e
            # An unclassified refusal from this rail: the file state
            # is not provably untouched, so treat it as unclear and
            # stop (never risk a second rail behind it).
            raise ProviderAmbiguous(str(e)) from e
        return {"provider_transaction_id": record["file_id"],
                "provider_status": record["state"].lower(),
                "effective_date": effective}
