"""Blaze double-entry ledger + orchestration (default OFF).

Meg's direction (2026-12-28): "Gumawa ka ng ledger -- yung
double-layer ledger, at i-orchestrate mo. Para doon nanggagaling
yung pondo. Siguraduhin mo lang doon manggaling ang pondo. Wala
akong idedeposito." -- build the double-layer ledger and orchestrate
it, so the funds originate there; make sure the funds come from
there; she will deposit nothing.

So: inside Blaze, this ledger is the origin of funds. Every
movement begins as a balanced double-entry journal posting against
the chart in accounts.py; the orchestrator (orchestrator.py) drives
an injection's lifecycle purely as ledger state transitions plus
postings, with rail execution injected as a dependency. The pool is
funded ONLY by Blaze-side postings -- the opening/equity posting
and settled-evidence replenishment postings (the same settled
evidence the authoritative worker already requires before seeding,
once per master key). There is NO deposit or prefunding step
anywhere in this design: no account, state, flow, or code path asks
Meg -- or anyone -- to deposit or pre-fund anything.

Naming: this package is `double_entry`, not `ledger`, because
injector/ledger.py is already the Plaid Ledger client.

Honest scope: the ledger records and orchestrates Blaze-side
funds. A journal posting is Blaze's own bookkeeping; external money
still settles over an approved rail / bank leg (see README).

Gates (Config.from_env, both default false): LEDGER_ENABLED is the
ledger master gate; LEDGER_ORCHESTRATOR_ENABLED lets the
orchestrator drive lifecycles. LEDGER_ALLOW_OVERDRAFT (default
false) is the only way a posting may take the pool negative.

GENERAL LEDGER (Meg, 2026-12-31: "Gawin mo siyang general
ledger"): the chart (accounts.py) is a full GL chart -- ASSET /
LIABILITY / EQUITY / INCOME / EXPENSE categories with their normal
balance sides, including the Sequence pods' own GL asset accounts
-- and gl.GeneralLedger derives the GL reports from the journal's
postings: accounting periods, trial balance, per-account ledgers
with running balances, balance-sheet and income summaries, and
read-only CSV exports. The journal itself is unchanged: balanced,
hash-chained, append-only, idempotent.

MASTER LEDGER (Meg, 2026-12-31: "Master ledger is the
representative of external account that has the same
functionality"): master.MasterLedger is a facade bound to the
money_account chart account -- the one representative account
that stands in for the external account Chase ••9804 inside the
system, with an external account's function set (details,
balances, credit, debit, transfer execution through the
orchestrator, history/statement), all backed by this journal's
existing balanced, idempotent postings. Every transfer call it
executes requires an idempotency key (Meg's rule); its reads
require none.
"""
from .accounts import ACCOUNTS, CATEGORIES, account as get_account
from .gl import GeneralLedger
from .journal import InMemoryJournal, Ledger
from .master import MasterLedger
from .orchestrator import LedgerOrchestrator, RailExecutor

__all__ = ["ACCOUNTS", "CATEGORIES", "get_account", "GeneralLedger",
           "InMemoryJournal", "Ledger", "MasterLedger",
           "LedgerOrchestrator", "RailExecutor"]
