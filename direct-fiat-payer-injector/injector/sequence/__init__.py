"""Sequence rail + account mirror (default OFF).

Sequence (https://www.getsequence.io) is an API for money
movement built for agents. This package connects Blaze to it in
the two ways Meg directed (2026-12-30):

  - injector/sequence/client.py + service.py + adapter.py: the
    PUSH rail, with two execution paths on the verified Platform
    API (base https://api.getsequence.io/platform/v1, Bearer
    key), selected by host configuration. When a rule id is
    configured, Blaze fires that pre-configured Sequence rule
    with a MANUAL trigger (POST /rules/{rule_id}/trigger) -- the
    push happens on demand when the injector calls it, never
    waiting for an incoming-funds event; Sequence executes the
    rule's transfer over ACH to the linked Chase ••9804 account
    and enforces the rule's caps server-side; the destination is
    configured inside the rule and this package sends only the
    spec's executeAmount. When no rule id is configured, the
    push is a DIRECT transfer (POST /transfers) from the
    configured source pod account to the configured destination
    external account -- the Chase ••9804 account's Sequence id,
    which has NO default and NO fallback (the Chase account
    currently linked in Sequence is a different account and is
    never substituted). Either path sends only account ids held
    in host config and the derived Idempotency-Key, never bank
    details. SEQUENCE_SIMULATION (default OFF) makes both paths
    carry the API's simulation flag: a dry run that moves no
    real money.
  - injector/sequence/mirror.py: the READ-ONLY account mirror.
    SequenceAccountReader issues GET requests only (account list,
    per-account balance detail, account history, rule list --
    never the trigger endpoint), and MirrorSync records each
    observed settled balance snapshot in the double-entry ledger
    as settlement evidence through
    Ledger.record_mirror_replenishment() (Dr blaze_pool /
    Cr money_account -- the "Money Account", the dedicated
    Sequence money-ledger account in the chart), idempotent per
    (account, snapshot sequence). The mirror is the ledger's
    source feed and is gated separately by SEQUENCE_MIRROR_ENABLED.

Until Meg enables them, SEQUENCE_ENABLED, SEQUENCE_PUSH_ENABLED
and SEQUENCE_MIRROR_ENABLED all stay off and this package makes no
calls at all. The Platform trigger also supports a simulation
(dry-run) mode, unused here. No live account, key, or rule id
exists in this package, its tests, or its fixtures; account and
rule NAMES in the tests mirror Meg's real Sequence setup, with
test ids only.
"""
from .adapter import SequenceRailAdapter
from .client import SequenceClient
from .mirror import MirrorSync, SequenceAccountReader
from .service import (InMemorySequenceRecords, SequenceRuleService,
                      map_status, map_transfer_status,
                      sequence_configured, sequence_transfer_configured)

__all__ = ["SequenceClient", "SequenceRuleService",
           "InMemorySequenceRecords", "SequenceRailAdapter",
           "SequenceAccountReader", "MirrorSync",
           "sequence_configured", "sequence_transfer_configured",
           "map_status", "map_transfer_status"]
