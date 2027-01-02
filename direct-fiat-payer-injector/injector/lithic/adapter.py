"""Rail adapter: the ledger orchestrator's push, via Lithic.

Implements the orchestrator's RailExecutor interface
(injector/double_entry/orchestrator.py) so the settled push can
route through Lithic:

    orchestrator push -> LithicRailAdapter.push()
                      -> LithicPaymentService.push()
                      -> POST /payments (ACH credit origination)
                      -> the OPERATING financial account is debited
                         and the configured external bank account
                         (Chase ••9804) is credited over ACH;
                         status tracked by GET /payments/{token}.

The orchestrator calls push(amount_cents=..., idempotency_key=...)
with the leg key it derived from the master key; the service then
derives the Lithic Idempotency-Key from that key (and the payment
body's own idempotency token from the same derivation), so the
whole chain is deterministic from the one master key and no layer
can create a second payment for the same operation.

Semantics at this seam:
  - The service's gates refuse (Refusal, before any HTTP call)
    while LITHIC_ENABLED / LITHIC_PUSH_ENABLED are off -- the
    refusal propagates to the orchestrator untouched.
  - A payment Lithic answers synchronously in a final FAILED
    status becomes ProviderDefinite here: the orchestrator lands
    the operation FAILED with nothing posted.
  - ProviderAmbiguous from the client (timeout / 409 / 429 / 5xx /
    malformed success) propagates untouched: the orchestrator lands
    UNKNOWN and the payment is never resent.
  - A PENDING or SUCCEEDED payment returns the provider
    transaction id (the Lithic payment token).

This adapter is a PUSH-ONLY rail by construction: pull() refuses
unconditionally. In push-only mode the orchestrator never calls it
(authorize/begin_pull refuse first); outside that mode the refusal
still guarantees this rail can never become a pull leg. (Lithic's
COLLECTION -- the ACH debit in -- is how funds arrive INTO the
OPERATING account from the external account; it is never a leg
this adapter runs. The mirror observes its settled result.)
"""
from ..double_entry.orchestrator import RailExecutor
from ..errors import ProviderDefinite, Refusal


class LithicRailAdapter(RailExecutor):
    def __init__(self, service):
        self.service = service

    def pull(self, *, amount_cents, idempotency_key):
        raise Refusal("push_only_rail",
                      "The Lithic adapter is a push-only rail; "
                      "it never pulls", 403)

    def push(self, *, amount_cents, idempotency_key):
        record = self.service.push(
            {"idempotency_key": idempotency_key,
             "amount_cents": amount_cents})
        if record["state"] == "FAILED":
            raise ProviderDefinite(
                f"Lithic payment failed at create: "
                f"{record['lithic_status']}")
        return {"provider_transaction_id": record["payment_id"],
                "provider_status": record["state"].lower(),
                "lithic_status": record["lithic_status"]}
