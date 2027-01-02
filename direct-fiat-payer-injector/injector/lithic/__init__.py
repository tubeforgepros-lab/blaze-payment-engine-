"""Lithic rail + account mirror (default OFF).

Lithic (https://www.lithic.com) is a card-issuing and financial-
accounts platform: a program holds financial accounts at Lithic's
sponsor bank, tracked on Lithic's own double-entry ledger, and
moves money to and from external bank accounts over ACH through
its Payments API. This package connects Blaze to it in the two
ways the other rails are connected:

  - injector/lithic/client.py + service.py + adapter.py: the
    PUSH rail. A push is one ACH credit origination
    (POST /payments; type "PAYMENT" in the current docs) out of
    the program's OPERATING financial account to the configured
    external bank account -- the Chase ••9804 destination record,
    enrolled and micro-deposit-verified inside Lithic and named
    here ONLY by its Lithic token (host config, no default, no
    fallback). Auth is the api key as the raw Authorization
    header value. Idempotency is doubled: the Idempotency-Key
    header carries the derived leg key, and the payment body's
    own "token" field (Lithic's documented idempotency token)
    carries the same derivation as a uuid.
  - injector/lithic/mirror.py: the READ-ONLY account mirror.
    LithicAccountReader issues GET requests only (financial
    account list, OPERATING balances -- never the payments
    endpoint), and LithicMirrorSync records each observed settled
    (available) balance snapshot in the double-entry ledger as
    settlement evidence through
    Ledger.record_mirror_replenishment() (Dr blaze_pool /
    Cr money_account -- the "Money Account"), idempotent per
    (account, snapshot sequence), exactly the Sequence mirror's
    semantics. The mirror is gated separately by
    LITHIC_MIRROR_ENABLED.

Lithic orchestrates accounts and ACH originations; the funds in
the OPERATING account arrive there over the same rails (its own
quick start funds the account by an ACH debit origination from
the program's external bank account). Connecting a REAL Lithic
program is a separate, later decision for Meg -- production is
not self-serve (sales + program approval) -- until then
LITHIC_ENABLED, LITHIC_PUSH_ENABLED and LITHIC_MIRROR_ENABLED all
stay off and this package makes no calls at all. No live account,
key, or token exists in this package, its tests, or its fixtures.
"""
from .adapter import LithicRailAdapter
from .client import LithicClient
from .mirror import LithicAccountReader, LithicMirrorSync
from .service import (InMemoryLithicRecords, LithicPaymentService,
                      lithic_configured, map_status, payment_token_for)

__all__ = ["LithicClient", "LithicPaymentService",
           "InMemoryLithicRecords", "LithicRailAdapter",
           "LithicAccountReader", "LithicMirrorSync",
           "lithic_configured", "map_status", "payment_token_for"]
