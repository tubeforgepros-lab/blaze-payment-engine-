"""Rail adapter: the ledger orchestrator's push, via Sequence.

Implements the orchestrator's RailExecutor interface
(injector/double_entry/orchestrator.py) so the settled push can
route through Sequence:

    orchestrator push -> SequenceRailAdapter.push()
                      -> SequenceRuleService.trigger_push()
                      -> POST /rules/{rule_id}/trigger
                         (Sequence Platform API base)
                      -> Sequence executes the rule's ACH transfer
                         to the linked Chase ••9804 account.

The orchestrator calls push(amount_cents=..., idempotency_key=...)
with the leg key it derived from the master key; the service then
derives the Sequence Idempotency-Key from that key, so the whole
chain is deterministic from the one master key and no layer can
fire the rule twice for the same operation.

Semantics at this seam:
  - The service's gates refuse (Refusal, before any HTTP call)
    while SEQUENCE_ENABLED / SEQUENCE_PUSH_ENABLED are off -- the
    refusal propagates to the orchestrator untouched.
  - A trigger Sequence answers synchronously in a final FAILED
    status becomes ProviderDefinite here: the orchestrator lands
    the operation FAILED with nothing posted.
  - ProviderAmbiguous from the client (timeout / 409 / 429 / 5xx /
    malformed success) propagates untouched: the orchestrator lands
    UNKNOWN and the trigger is never resent.
  - A PENDING or SUCCEEDED trigger returns the provider
    transaction id (the Sequence run id).

This adapter is a PUSH-ONLY rail by construction: pull() refuses
unconditionally. In push-only mode the orchestrator never calls it
(authorize/begin_pull refuse first); outside that mode the refusal
still guarantees this rail can never become a pull leg.
"""
from ..double_entry.orchestrator import RailExecutor
from ..errors import ProviderDefinite, Refusal


class SequenceRailAdapter(RailExecutor):
    def __init__(self, service):
        self.service = service

    def pull(self, *, amount_cents, idempotency_key):
        raise Refusal("push_only_rail",
                      "The Sequence adapter is a push-only rail; "
                      "it never pulls", 403)

    def push(self, *, amount_cents, idempotency_key):
        record = self.service.trigger_push(
            {"idempotency_key": idempotency_key,
             "amount_cents": amount_cents})
        if record["state"] == "FAILED":
            raise ProviderDefinite(
                f"Sequence rule trigger failed: "
                f"{record['sequence_status']}")
        return {"provider_transaction_id": record["run_id"],
                "provider_status": record["state"].lower(),
                "sequence_status": record["sequence_status"]}
