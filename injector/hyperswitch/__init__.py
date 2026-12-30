"""Hyperswitch payout rail (default OFF).

Hyperswitch (https://github.com/juspay/hyperswitch) is Juspay's
open-source (Apache License 2.0) payments orchestrator. This
package drives its Payouts API from Blaze:

  - injector/hyperswitch/client.py: the Payouts API HTTP client
    (POST /payouts/create with confirm + auto_fulfill, GET
    /payouts/{payout_id}), api-key auth from host config, the
    codebase's ProviderDefinite / ProviderAmbiguous failure
    semantics, and an injectable transport for socket-free tests.
  - injector/hyperswitch/service.py: one payout per master
    idempotency key, the Hyperswitch -> codebase status mapping,
    the authoritative GET refresh path, and the webhook router
    that feeds notifications into that same read.
  - injector/hyperswitch/adapter.py: the RailExecutor the ledger
    orchestrator pushes through, so in push-only mode the settled
    push routes: orchestrator -> adapter -> Hyperswitch -> the
    payout provider connected inside Hyperswitch -> Chase ••9804.

The destination is referenced ONLY by a payout_token held in
Hyperswitch's vault (HYPERSWITCH_DESTINATION_TOKEN) plus a label;
no bank account or routing number exists in this package.

Hyperswitch orchestrates payouts; it does not hold or originate
funds. A payout settles through whichever payout provider account
is connected inside Hyperswitch, and connecting a REAL provider
account there is a separate, later decision for Meg -- until then
HYPERSWITCH_ENABLED and HYPERSWITCH_PUSH_ENABLED stay off and this
module makes no calls at all. See the README's Hyperswitch
section.
"""
from .adapter import HyperswitchRailAdapter
from .client import HyperswitchClient
from .service import (HyperswitchPayoutService, InMemoryHyperswitchRecords,
                      hyperswitch_configured, map_status)

__all__ = ["HyperswitchClient", "HyperswitchPayoutService",
           "InMemoryHyperswitchRecords", "HyperswitchRailAdapter",
           "hyperswitch_configured", "map_status"]
