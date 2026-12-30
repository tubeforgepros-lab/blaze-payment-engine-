"""Sequence rail + account mirror (default OFF).

Sequence (https://www.getsequence.io) is an API for money
movement built for agents. This package connects Blaze to it in
the two ways Meg directed (2026-12-30):

  - injector/sequence/client.py + service.py + adapter.py: the
    PUSH rail. Blaze fires a pre-configured Sequence rule with a
    MANUAL trigger (POST /api/v1/rules/{rule_id}/trigger) -- the
    push happens on demand when the injector calls it, never
    waiting for an incoming-funds event. Sequence executes the
    rule's transfer over ACH to the linked Chase ••9804 account
    and enforces the rule's caps server-side. The destination is
    configured inside the rule; this package sends a label only,
    never bank details.
  - injector/sequence/mirror.py: the READ-ONLY account mirror.
    SequenceAccountReader issues GET requests only (accounts,
    balances, transactions -- never the trigger endpoint), and
    MirrorSync records each observed settled balance snapshot in
    the double-entry ledger as settlement evidence through
    Ledger.record_mirror_replenishment() (Dr blaze_pool /
    Cr money_account -- the "Money Account", the dedicated
    Sequence money-ledger account in the chart), idempotent per
    (account, snapshot sequence). The mirror is the ledger's
    source feed and is gated separately by SEQUENCE_MIRROR_ENABLED.

Until Meg enables them, SEQUENCE_ENABLED, SEQUENCE_PUSH_ENABLED
and SEQUENCE_MIRROR_ENABLED all stay off and this package makes no
calls at all. There is a free Sequence simulation mode; no live
account, key, or rule id exists in this package, its tests, or its
fixtures.
"""
from .adapter import SequenceRailAdapter
from .client import SequenceClient
from .mirror import MirrorSync, SequenceAccountReader
from .service import (InMemorySequenceRecords, SequenceRuleService,
                      map_status, sequence_configured)

__all__ = ["SequenceClient", "SequenceRuleService",
           "InMemorySequenceRecords", "SequenceRailAdapter",
           "SequenceAccountReader", "MirrorSync",
           "sequence_configured", "map_status"]
