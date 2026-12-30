"""Rail adapter: the ledger orchestrator's push, via Hyperswitch.

Implements the orchestrator's RailExecutor interface
(injector/double_entry/orchestrator.py) so the settled push can
route through Hyperswitch:

    orchestrator push -> HyperswitchRailAdapter.push()
                      -> HyperswitchPayoutService.create_payout()
                      -> POST /payouts/create (confirm + auto_fulfill)
                      -> status tracked by GET /payouts/{id} and by
                         webhook events routed into that same GET.

The orchestrator calls push(amount_cents=..., idempotency_key=...)
with the leg key it derived from the master key; the service then
derives the Hyperswitch Idempotency-Key from that key, so the whole
chain is deterministic from the one master key and no layer can
create a second payout for the same operation.

Semantics at this seam:
  - The service's gates refuse (Refusal, before any HTTP call)
    while HYPERSWITCH_ENABLED / HYPERSWITCH_PUSH_ENABLED are off --
    the refusal propagates to the orchestrator untouched.
  - A payout Hyperswitch answers synchronously in a final FAILED
    status becomes ProviderDefinite here: the orchestrator lands
    the operation FAILED with nothing posted.
  - ProviderAmbiguous from the client (timeout / 5xx / malformed
    success) propagates untouched: the orchestrator lands UNKNOWN
    and the payout is never resent.
  - A PENDING or SUCCEEDED payout returns the provider transaction
    id (the Hyperswitch payout_id); final settlement of a PENDING
    payout is tracked through the service's refresh/webhook path.

This adapter is a PUSH-ONLY rail by construction: pull() refuses
unconditionally. In push-only mode the orchestrator never calls it
(authorize/begin_pull refuse first); outside that mode the refusal
still guarantees this rail can never become a pull leg.
"""
from ..double_entry.orchestrator import RailExecutor
from ..errors import ProviderDefinite, Refusal


class HyperswitchRailAdapter(RailExecutor):
    def __init__(self, service):
        self.service = service

    def pull(self, *, amount_cents, idempotency_key):
        raise Refusal("push_only_rail",
                      "The Hyperswitch adapter is a push-only rail; "
                      "it never pulls", 403)

    def push(self, *, amount_cents, idempotency_key):
        record = self.service.create_payout(
            {"idempotency_key": idempotency_key,
             "amount_cents": amount_cents})
        if record["state"] == "FAILED":
            raise ProviderDefinite(
                f"Hyperswitch payout failed at create: "
                f"{record['hyperswitch_status']}")
        return {"provider_transaction_id": record["payout_id"],
                "provider_status": record["state"].lower(),
                "hyperswitch_status": record["hyperswitch_status"]}
