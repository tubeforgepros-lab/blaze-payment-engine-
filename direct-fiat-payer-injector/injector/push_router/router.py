"""Parallel push router: no single blocked rail stops the machine.

Meg's design instruction (2026-12-28): "Gawin mo parallel ang
disenyo para wala nang hadlang sa pagpapatakbo" -- make the push
design parallel so nothing blocks it from running. The router is
the push path the ledger orchestrator's settled push runs through
when PUSH_ONLY_MODE and PUSH_ROUTER_ENABLED are both on (see
select_push_rail); with the router gate off, the previous
single-rail behavior is unchanged.

Every push-capable rail that genuinely exists in this codebase
registers here -- Straddle, Moov, Plaid (the assigned-account push
clients), Hyperswitch (the payout adapter), Nacha (the credit leg),
Sequence (the rule-trigger adapter), Lithic (the Payments API
adapter) -- the post-default rails registered AFTER the default
order so they never displace an existing rail -- with three
declarations:

  - readiness: its gates are on AND its host config is present,
    evaluated from config/store state only, NEVER a network call;
  - methods: the transfer methods/speeds it can actually execute
    for a push under current config, fastest first;
  - limits: its per-transfer min/max (from its own config where it
    has any; otherwise the codebase's global per-transfer cap).

Routing, for one settled push under one master idempotency key:

  1. Rails are tried in PUSH_RAIL_ORDER (blank = DEFAULT_RAIL_ORDER).
  2. A rail that is not ready, whose limits do not fit the amount,
     or that does not offer the configured PUSH_PREFERRED_METHOD is
     SKIPPED -- recorded in the audit trail -- and never blocks.
  3. A DEFINITE failure (ProviderDefinite: a refusal/decline before
     or at submission) falls through to the next ready rail.
  4. An AMBIGUOUS outcome (ProviderAmbiguous: the submission state
     is unclear) STOPS the routing immediately. No other rail fires
     for that key; the orchestrator lands the record UNKNOWN, as
     everywhere else in this codebase. Parallel NEVER double-sends.
  5. The first success wins. The result (and, through the
     orchestrator, the transfer record) stores which rail carried
     the push, the method it executed, and the rail-reported
     effective/settlement date when the rail reports one -- a slower
     settlement is recorded as the date the rail gave, never
     presented as instant.
  6. If no rail can take the push, ONE refusal
     ("no_ready_rail", 503) lists every rail and why it was
     skipped, raised before any provider call. If every ready rail
     declined, the outcome is ProviderDefinite (the orchestrator
     lands FAILED with nothing posted).

The refresh pass (refresh_carried_records) extends the codebase's
status-refresh pattern to router-carried records: for each
non-final record whose carrying rail offers a status read, it
queries that rail once, applies the transition to the record
exactly once (a second pass never re-queries a record that reached
a final status), and mirrors a rail-reported effective date onto
the record. The journal is append-only and is NEVER rewritten by a
refresh: a payout a refresh learns has FAILED after acceptance is
flagged on the record and in the audit trail for manual recovery,
exactly the discipline UNKNOWN outcomes already follow.
"""
from ..errors import ProviderAmbiguous, ProviderDefinite, Refusal
from ..hyperswitch import hyperswitch_configured
from ..lithic import lithic_configured
from ..moov import MoovClient
from ..nacha import nacha_configured
from ..sequence import sequence_configured
from .adapters import (AssignedRailAdapter, HyperswitchRouterAdapter,
                       LithicRouterAdapter, MoovRailAdapter,
                       NachaRailAdapter, SequenceRouterAdapter)

# Fastest first. Instant rails (RTP / FedNow) outrank same-day ACH,
# which outranks standard ACH.
METHOD_SPEED = {"fednow": 0, "rtp": 0, "instant": 0,
                "same_day_ach": 1, "ach": 2}
DEFAULT_RAIL_ORDER = ("straddle", "moov", "plaid", "hyperswitch", "nacha")

_FINAL_SUCCESS = {"succeeded", "success", "processed", "paid",
                  "settled", "completed", "staged"}
_FINAL_FAILURE = {"failed", "cancelled", "canceled", "reversed",
                  "returned", "expired", "not_permitted"}


def normalize_status(raw):
    """A rail's provider_status vocabulary -> PENDING / SUCCEEDED /
    FAILED, for refresh finality decisions."""
    s = str(raw or "").strip().lower()
    if s in _FINAL_SUCCESS:
        return "SUCCEEDED"
    if s in _FINAL_FAILURE:
        return "FAILED"
    return "PENDING"


def parse_rail_order(cfg, available=None):
    """The routing order: PUSH_RAIL_ORDER names first (in the given
    order), then any remaining known rails in DEFAULT_RAIL_ORDER,
    then any other registered rail in registration order -- so a
    partial order never silently disables a registered rail."""
    raw = [p.strip().lower()
           for p in (cfg.push_rail_order or "").split(",")]
    order = []
    for name in [p for p in raw if p] + list(DEFAULT_RAIL_ORDER):
        if name not in order and (available is None or name in available):
            order.append(name)
    for name in (available or []):
        if name not in order:
            order.append(name)
    return order


class RailRegistration:
    """One rail's router registration: its adapter, its readiness
    (two zero-arg callables evaluated WITHOUT any network call),
    its executable methods (fastest first), its per-transfer
    limits, and optionally a status hook for the refresh pass."""

    def __init__(self, name, adapter=None, *, enabled_fn, configured_fn,
                 methods_fn=None, min_cents=1, max_cents=None,
                 status_fn=None):
        self.name = name
        self.adapter = adapter
        self._enabled_fn = enabled_fn
        self._configured_fn = configured_fn
        self._methods_fn = methods_fn or (lambda: ("ach",))
        self.min_cents = min_cents
        self.max_cents = max_cents
        self.status_fn = status_fn

    def readiness(self):
        enabled = bool(self._enabled_fn())
        configured = bool(self._configured_fn()) if enabled else False
        ready = enabled and configured
        reason = None if ready else ("gate_off" if not enabled
                                     else "not_configured")
        return {"rail": self.name, "enabled": enabled,
                "configured": configured, "ready": ready,
                "reason": reason}

    def methods(self):
        """Executable methods under current config, fastest first."""
        return tuple(sorted(self._methods_fn(),
                            key=lambda m: METHOD_SPEED.get(m, 99)))

    def effective_max(self, cfg):
        return self.max_cents if self.max_cents is not None \
            else cfg.per_transfer_cap_cents

    def fits(self, amount_cents, cfg):
        """(fits, reason) for the amount-aware skip: a rail whose
        limits do not fit the push is skipped, never attempted."""
        hi = self.effective_max(cfg)
        if amount_cents < self.min_cents:
            return False, f"amount {amount_cents} below the rail " \
                          f"minimum {self.min_cents}"
        if amount_cents > hi:
            return False, f"amount {amount_cents} above the rail " \
                          f"maximum {hi}"
        return True, ""


class PushRouter:
    """The RailExecutor the ledger orchestrator pushes through when
    the router is composed in (push-only mode + router gate on)."""

    def __init__(self, cfg, registrations, audit_store=None):
        self.cfg = cfg
        self.audit_store = audit_store
        self.registrations = {r.name: r for r in registrations}
        self.order = parse_rail_order(
            cfg, [r.name for r in registrations])

    # -- helpers ------------------------------------------------------
    def _audit(self, event, key, detail=""):
        if self.audit_store is not None:
            self.audit_store.audit(event, key, detail)

    def _ordered(self):
        return [self.registrations[n] for n in self.order]

    def readiness_table(self):
        """Per-rail readiness for /health and worker status.
        Config/store state only -- no network call is ever made."""
        return [r.readiness() for r in self._ordered()]

    # -- the push -------------------------------------------------------
    def pull(self, *, amount_cents, idempotency_key):
        raise Refusal("push_only_rail",
                      "The parallel push router is a push-only rail; "
                      "it never pulls", 403)

    def _skip(self, key, reg, reason, attempts, detail=""):
        self._audit("push_rail_skipped", key,
                    f"{reg.name}: {reason}"
                    + (f" ({detail})" if detail else ""))
        attempts.append({"rail": reg.name, "outcome": "skipped",
                         "reason": reason,
                         **({"detail": detail} if detail else {})})

    def push(self, *, amount_cents, idempotency_key):
        attempts = []
        attempted = False
        preference = (self.cfg.push_preferred_method
                      or "fastest").strip().lower()
        for reg in self._ordered():
            rd = reg.readiness()
            if not rd["ready"]:
                self._skip(idempotency_key, reg, rd["reason"], attempts)
                continue
            fits, fit_reason = reg.fits(amount_cents, self.cfg)
            if not fits:
                self._skip(idempotency_key, reg, "amount_out_of_range",
                           attempts, detail=fit_reason)
                continue
            methods = reg.methods()
            if preference != "fastest":
                if preference not in methods:
                    self._skip(idempotency_key, reg,
                               "method_not_offered", attempts,
                               detail=f"rail offers "
                                      f"{', '.join(methods) or 'none'}; "
                                      f"preference is {preference}")
                    continue
                chosen = preference
            else:
                chosen = methods[0] if methods else "ach"
            attempted = True
            try:
                if getattr(reg.adapter, "accepts_method", False):
                    result = reg.adapter.push(
                        amount_cents=amount_cents,
                        idempotency_key=idempotency_key, method=chosen)
                else:
                    result = reg.adapter.push(
                        amount_cents=amount_cents,
                        idempotency_key=idempotency_key)
            except ProviderAmbiguous as e:
                # STOP. The submission state is unclear; no other
                # rail may fire for this key. The orchestrator lands
                # the record UNKNOWN (manual recovery only).
                self._audit("push_rail_ambiguous", idempotency_key,
                            f"{reg.name}: {str(e)[:200]}")
                raise
            except ProviderDefinite as e:
                self._audit("push_rail_failed", idempotency_key,
                            f"{reg.name}: {str(e)[:200]}")
                attempts.append({"rail": reg.name, "outcome": "failed",
                                 "error": str(e)[:300]})
                continue
            except Refusal as e:
                # A refusal at this seam is, by this codebase's
                # construction, raised before any provider write
                # (gate/config/binding validation): nothing was
                # sent, so the failure is definite.
                self._audit("push_rail_failed", idempotency_key,
                            f"{reg.name}: refused before any provider "
                            f"write ({e.code})")
                attempts.append({"rail": reg.name, "outcome": "failed",
                                 "error": f"{e.code}: {e.message}"[:300]})
                continue
            self._audit("push_rail_succeeded", idempotency_key,
                        f"{reg.name}: method {chosen}; "
                        f"{(result or {}).get('provider_transaction_id') or ''}")
            out = dict(result or {})
            out["rail"] = reg.name
            out["method"] = chosen
            out["attempts"] = attempts + [
                {"rail": reg.name, "outcome": "succeeded",
                 "method": chosen}]
            return out
        if not attempted:
            detail = "; ".join(
                f"{a['rail']} skipped ({a['reason']})"
                for a in attempts if a["outcome"] == "skipped")
            raise Refusal("no_ready_rail",
                          "No push rail could take this push: "
                          + (detail or "no rails registered"), 503)
        raise ProviderDefinite(
            "Every ready push rail declined this push: " + "; ".join(
                f"{a['rail']}: {a.get('error', '')}"
                for a in attempts if a["outcome"] == "failed"))

    # -- status refresh pass -------------------------------------------
    def refresh_carried_records(self, orchestrator):
        """One refresh pass over the orchestrator's router-carried
        push-only records. For each record that is not final and
        whose carrying rail offers a status read, the rail is
        queried ONCE; a status transition is applied to the record
        exactly once (provider_status, plus the rail-reported
        effective date when one arrives), and a record that reached
        a final status is never re-queried by a later pass. Records
        in UNKNOWN are manual-recovery only and are never queried.
        The journal is append-only and never rewritten here: a
        payout learned to have FAILED after acceptance is flagged
        (record["refresh_failed"] + audit) for manual recovery.
        Returns a per-record summary list."""
        summary = []
        for r in list(orchestrator.records.values()):
            if r.get("mode") != "push_only" or not r.get("carried_by"):
                continue
            key = r["idempotency_key"]
            if r["state"] in ("FAILED", "COMPLETED", "UNKNOWN"):
                continue
            if normalize_status(r.get("provider_status")) != "PENDING":
                continue  # already final: never re-queried
            reg = self.registrations.get(r["carried_by"])
            if reg is None or reg.status_fn is None:
                summary.append({"key": key, "rail": r["carried_by"],
                                "outcome": "no_status_read"})
                continue
            try:
                res = reg.status_fn(
                    idempotency_key=r["push_idempotency_key"],
                    provider_transaction_id=r.get("provider_transaction_id"))
            except (ProviderDefinite, ProviderAmbiguous, Refusal) as e:
                self._audit("push_refresh_read_failed", key,
                            f"{reg.name}: {str(e)[:200]}")
                summary.append({"key": key, "rail": reg.name,
                                "outcome": "read_failed"})
                continue
            new = normalize_status((res or {}).get("provider_status"))
            changed = False
            if new != "PENDING":
                r["provider_status"] = (res or {}).get("provider_status")
                changed = True
            eff = (res or {}).get("effective_date")
            if eff and eff != r.get("effective_date"):
                r["effective_date"] = eff
                changed = True
            if changed:
                self._audit("push_status_refreshed", key,
                            f"{reg.name}: PENDING -> {new}"
                            + (f"; effective_date {eff}" if eff else ""))
                if new == "FAILED":
                    r["refresh_failed"] = True
                    self._audit("push_refresh_failed", key,
                                f"{reg.name}: payout reported FAILED "
                                f"after acceptance; journal postings "
                                f"are append-only and are not rewritten "
                                f"here -- manual recovery")
            summary.append({"key": key, "rail": reg.name,
                            "outcome": "updated" if changed else "unchanged",
                            "status": new})
        return summary


# -- registration specs / factory --------------------------------------

def _nacha_push_configured(cfg):
    """The Nacha credit leg's full live configuration, mirroring
    NachaOriginator._require_live_ready's field list (the pull leg's
    fields are required only outside push-only mode, exactly as
    there). Booleans only."""
    if not nacha_configured(cfg):
        return False
    fields = [cfg.nacha_company_name, cfg.nacha_sec_code,
              cfg.nacha_outbound_dir, cfg.nacha_push_routing,
              cfg.nacha_push_account]
    if not cfg.push_only_mode:
        fields += [cfg.nacha_pull_routing, cfg.nacha_pull_account]
    return all(fields)


def _moov_methods(cfg):
    """The Moov methods that can actually execute: a method is
    offered only when its destination payment method is configured
    (ach -> MOOV_DESTINATION_PAYMENT_METHOD_ID, rtp ->
    MOOV_RTP_DESTINATION_PAYMENT_METHOD_ID). With neither set, the
    rail will attempt exactly the config-pinned method and fail
    definitely at the client if its payment method is missing, so
    that one method is declared."""
    methods = []
    if cfg.moov_rtp_destination_payment_method_id:
        methods.append("rtp")
    if cfg.moov_destination_payment_method_id:
        methods.append("ach")
    return tuple(methods) or (cfg.moov_push_method or "ach",)


def _specs(cfg, assigned=None):
    """(name, enabled_fn, configured_fn, methods_fn) for every rail:
    the five default rails in DEFAULT_RAIL_ORDER, then "sequence"
    and "lithic" appended after them, in that order (parse_rail_order
    keeps them last unless PUSH_RAIL_ORDER names them explicitly).
    `assigned` is the AssignedAccountPusher; without it, the
    assigned-account rails fall back to host-config presence (the
    account itself is then checked at push time by the adapter,
    definitely, before any provider write)."""
    def assigned_configured(provider, fallback):
        if assigned is not None:
            return lambda: assigned.configured(provider)
        return fallback
    return [
        ("straddle",
         lambda: cfg.straddle_enabled,
         assigned_configured(
             "straddle",
             lambda: bool(cfg.straddle_api_key and cfg.straddle_paykey)),
         lambda: ("ach",)),
        ("moov",
         lambda: cfg.moov_enabled,
         assigned_configured(
             "moov",
             lambda: bool(cfg.moov_api_key_id and cfg.moov_api_secret)),
         lambda: _moov_methods(cfg)),
        ("plaid",
         lambda: cfg.enabled,
         assigned_configured(
             "plaid",
             lambda: bool(cfg.plaid_client_id and cfg.plaid_secret
                          and cfg.plaid_access_token)),
         lambda: ("ach",)),
        ("hyperswitch",
         lambda: cfg.hyperswitch_enabled and cfg.hyperswitch_push_enabled,
         lambda: hyperswitch_configured(cfg),
         lambda: ("ach",)),
        ("nacha",
         lambda: cfg.nacha_enabled,
         lambda: _nacha_push_configured(cfg),
         lambda: ("ach",)),
        ("sequence",
         lambda: cfg.sequence_enabled and cfg.sequence_push_enabled,
         lambda: sequence_configured(cfg),
         lambda: ("ach",)),
        ("lithic",
         lambda: cfg.lithic_enabled and cfg.lithic_push_enabled,
         lambda: lithic_configured(cfg),
         lambda: ("ach",)),
    ]


def build_push_router(cfg, *, straddle=None, moov=None, plaid=None,
                      assigned=None, hyperswitch_service=None,
                      nacha_originator=None, sequence_service=None,
                      lithic_service=None,
                      audit_store=None, extra_registrations=()):
    """Build the router with an adapter for every rail component the
    caller supplies. Rails whose component is not supplied are not
    registered (they cannot be attempted); their readiness still
    shows in push_rail_readiness, which needs no components."""
    account_lookup = assigned.get_account if assigned is not None else None
    adapters = {}
    if straddle is not None:
        adapters["straddle"] = AssignedRailAdapter(
            "straddle", straddle, account_lookup)
    if moov is not None:
        adapters["moov"] = MoovRailAdapter(
            moov, account_lookup, cfg=cfg,
            client_factory=lambda c: MoovClient(c))
    if plaid is not None:
        adapters["plaid"] = AssignedRailAdapter(
            "plaid", plaid, account_lookup)
    if hyperswitch_service is not None:
        adapters["hyperswitch"] = HyperswitchRouterAdapter(
            hyperswitch_service)
    if nacha_originator is not None:
        adapters["nacha"] = NachaRailAdapter(nacha_originator)
    if sequence_service is not None:
        adapters["sequence"] = SequenceRouterAdapter(sequence_service)
    if lithic_service is not None:
        adapters["lithic"] = LithicRouterAdapter(lithic_service)
    status_fns = {}
    for name, adapter in adapters.items():
        fn = getattr(adapter, "status", None)
        if fn is not None:
            status_fns[name] = fn
    registrations = [
        RailRegistration(name, adapters.get(name), enabled_fn=en,
                          configured_fn=cf, methods_fn=mf,
                          status_fn=status_fns.get(name))
        for name, en, cf, mf in _specs(cfg, assigned)]
    registrations = [r for r in registrations if r.adapter is not None]
    registrations += list(extra_registrations)
    return PushRouter(cfg, registrations, audit_store=audit_store)


def push_rail_readiness(cfg, assigned=None):
    """The per-rail readiness table (rail, enabled, configured,
    ready, reason) in routing order. Needs no rail components and
    makes no network call -- safe for /health and worker status."""
    regs = [RailRegistration(name, None, enabled_fn=en, configured_fn=cf,
                             methods_fn=mf)
            for name, en, cf, mf in _specs(cfg, assigned)]
    by_name = {r.name: r for r in regs}
    return [by_name[n].readiness()
            for n in parse_rail_order(cfg, [r.name for r in regs])]


def select_push_rail(cfg, single_rail, router):
    """The composition rule: the orchestrator's settled push runs
    through the parallel router only when push-only mode AND the
    router gate are both on; otherwise the single rail is used
    exactly as before."""
    if cfg.push_only_mode and cfg.push_router_enabled \
            and router is not None:
        return router
    return single_rail
