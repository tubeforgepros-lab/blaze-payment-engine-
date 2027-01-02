"""Parallel push router (default OFF).

Meg's design instruction (2026-12-28): make the push design
PARALLEL so no single blocked rail can stop the machine from
running. This package is the registry + router for every
push-capable rail that genuinely exists in this codebase:

  - Straddle, Moov, Plaid -- the assigned-account push clients
    (injector/straddle.py, injector/moov.py, injector/plaid.py),
    wrapped by push_router/adapters.py;
  - Hyperswitch -- the payout adapter (injector/hyperswitch/),
    wrapped with its authoritative status refresh;
  - Nacha -- the credit leg (injector/nacha/), wrapped around
    NachaOriginator.generate();
  - Sequence -- the rule-trigger adapter (injector/sequence/),
    registered after the default order so it never displaces an
    existing rail;
  - Lithic -- the Payments API adapter (injector/lithic/),
    registered after Sequence, last, with its authoritative
    status refresh.

Routing rules (push_router/router.py has the full statement):
rails are tried in PUSH_RAIL_ORDER; a rail that is not ready, whose
amount limits do not fit, or that does not offer the configured
PUSH_PREFERRED_METHOD is SKIPPED and recorded, never blocking; a
definite failure falls through to the next ready rail; an
ambiguous (UNKNOWN) outcome stops everything -- parallel never
double-sends; the first success wins and the record stores the
carrying rail, the executed method, and the rail-reported
effective date.

Composition: the ledger orchestrator's settled push runs through
the router only when PUSH_ONLY_MODE and PUSH_ROUTER_ENABLED are
both on (select_push_rail); with the router gate off, the previous
single-rail behavior is unchanged. All gates default OFF.
"""
from .adapters import (AssignedRailAdapter, HyperswitchRouterAdapter,
                       LithicRouterAdapter, MoovRailAdapter,
                       NachaRailAdapter, SequenceRouterAdapter)
from .router import (DEFAULT_RAIL_ORDER, PushRouter, RailRegistration,
                     build_push_router, normalize_status,
                     parse_rail_order, push_rail_readiness,
                     select_push_rail)

__all__ = ["AssignedRailAdapter", "HyperswitchRouterAdapter",
           "LithicRouterAdapter",
           "MoovRailAdapter", "NachaRailAdapter", "SequenceRouterAdapter",
           "PushRouter", "RailRegistration", "build_push_router",
           "normalize_status", "parse_rail_order", "push_rail_readiness",
           "select_push_rail", "DEFAULT_RAIL_ORDER"]
