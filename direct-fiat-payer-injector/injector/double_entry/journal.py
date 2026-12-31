"""The double-entry journal: balanced postings, hash-chained.

Rules enforced here, in code, on every posting:
  - A journal entry has at least two postings; every posting names a
    chart account (accounts.py) and carries exactly one positive
    integer-cent side (debit XOR credit). Money is integer cents
    everywhere, as in the rest of the injector.
  - Total debits must equal total credits, or the entry is refused
    (Refusal "unbalanced_entry"). Nothing unbalanced is ever stored.
  - Entry ids are derived from the master idempotency key + posting
    type via core.derive_key, so a posting for the same master key
    and posting type is idempotent: a replay returns the original
    entry and stores nothing new; the same key + type with different
    postings is a 409 refusal, mirroring core.Injector._replay.
  - Entries form a SHA-256 hash chain: each entry's hash covers its
    canonical contents plus the previous entry's hash, so any later
    edit of a stored entry breaks verify_chain(). The journal is
    append-only; corrections happen only as new reversing entries
    (see orchestrator.py), never by editing or deleting.
  - Balances are DERIVED by summing postings. No balance is ever
    stored as a mutable number anywhere in this package.
  - A posting that would take the blaze_pool balance negative is
    refused (Refusal "insufficient_pool_balance") unless the host
    explicitly set LEDGER_ALLOW_OVERDRAFT (default false).

Funding postings originate on the Blaze side only: "opening"
(equity -> pool) and "replenishment" (settled rail funds -> pool,
recorded against settled evidence). There is no deposit posting
type and no code path that takes a deposit from anyone. The GL
pod booking (record_sequence_pod_settlement) is records-only: it
books a settled Sequence pod position between GL accounts and
never funds the pool. GL reporting (periods, trial balance,
statements, CSV export) lives in gl.py and only reads this
journal.

Persistence follows the codebase's store style: the journal writes
through a journal store with append/list/last methods --
InMemoryJournal here, or the injector's own store (injector/store.py
implements the same three methods on both its classes, backed by a
journal_entries table in Postgres). When an audit store is supplied,
each stored entry is also mirrored into the existing audit trail
(store.audit, event "ledger_entry_posted", detail = entry hash).
"""
import hashlib, json, threading
from copy import deepcopy
from datetime import datetime, timezone

from ..core import derive_key
from ..errors import Refusal
from .accounts import ACCOUNTS

GENESIS_HASH = "0" * 64
FUNDING_POSTING_TYPES = ("opening", "replenishment")


def _canonical(entry):
    return json.dumps({
        "entry_id": entry["entry_id"], "master_key": entry["master_key"],
        "posting_type": entry["posting_type"], "memo": entry["memo"],
        "postings": [[p["account"], p.get("subaccount"),
                      p["debit_cents"], p["credit_cents"]]
                     for p in entry["postings"]],
        "prev_hash": entry["prev_hash"], "created_at": entry["created_at"],
    }, sort_keys=True, separators=(",", ":")).encode()


def entry_hash(entry):
    return hashlib.sha256(_canonical(entry)).hexdigest()


class InMemoryJournal:
    """Append-only in-memory journal store (store.py method shape)."""

    def __init__(self):
        self.entries = []; self.lock = threading.Lock()

    def append_journal_entry(self, entry):
        with self.lock:
            for e in self.entries:
                if e["entry_id"] == entry["entry_id"]:
                    return deepcopy(e), False
            self.entries.append(deepcopy(entry))
            return deepcopy(entry), True

    def list_journal_entries(self, master_key=None):
        with self.lock:
            return [deepcopy(e) for e in self.entries
                    if master_key is None or e["master_key"] == master_key]

    def last_journal_entry(self):
        with self.lock:
            return deepcopy(self.entries[-1]) if self.entries else None


class Ledger:
    def __init__(self, cfg, journal_store=None, audit_store=None):
        self.cfg = cfg
        self.journal = journal_store if journal_store is not None else InMemoryJournal()
        self.audit_store = audit_store

    # -- gates ------------------------------------------------------
    def _require_enabled(self):
        if not self.cfg.ledger_enabled:
            raise Refusal("ledger_disabled",
                          "Double-entry ledger gate is OFF (LEDGER_ENABLED)", 403)

    # -- validation -------------------------------------------------
    @staticmethod
    def _validate_postings(postings):
        if not isinstance(postings, (list, tuple)) or len(postings) < 2:
            raise Refusal("invalid_postings",
                          "A journal entry needs at least two postings")
        out = []; total_debit = 0; total_credit = 0
        for p in postings:
            if not isinstance(p, dict):
                raise Refusal("invalid_postings", "Each posting must be a dict")
            acct = ACCOUNTS.get(p.get("account") or "")
            if acct is None:
                raise Refusal("unknown_account",
                              f"Account not in chart: {p.get('account')!r}")
            debit = p.get("debit_cents", 0); credit = p.get("credit_cents", 0)
            for v in (debit, credit):
                if not isinstance(v, int) or isinstance(v, bool) or v < 0:
                    raise Refusal("invalid_postings",
                                  "Posting amounts must be non-negative integer cents")
            if (debit > 0) == (credit > 0):
                raise Refusal("invalid_postings",
                              "Each posting carries exactly one side (debit XOR credit)")
            total_debit += debit; total_credit += credit
            out.append({"account": acct.id,
                        "subaccount": p.get("subaccount"),
                        "debit_cents": debit, "credit_cents": credit})
        if total_debit != total_credit:
            raise Refusal("unbalanced_entry",
                          f"Debits ({total_debit}) must equal credits ({total_credit})")
        if total_debit == 0:
            raise Refusal("invalid_postings", "A journal entry must move money")
        return out

    # -- core write -------------------------------------------------
    def post(self, *, master_key, posting_type, postings, memo="", now=None):
        """Append one balanced entry, or replay/refuse idempotently."""
        self._require_enabled()
        if not master_key or not isinstance(master_key, str):
            raise Refusal("invalid_idempotency_key", "Master idempotency key required")
        if not posting_type or not isinstance(posting_type, str):
            raise Refusal("invalid_posting_type", "Posting type required")
        postings = self._validate_postings(postings)
        entry_id = derive_key(master_key, f"ledger:{posting_type}")
        for e in self.journal.list_journal_entries(master_key):
            if e["entry_id"] == entry_id:
                if e["postings"] == postings and e["memo"] == (memo or ""):
                    return e  # idempotent replay: the original, nothing new
                raise Refusal("idempotency_hash_mismatch",
                              "Master key + posting type was used with different postings", 409)
        if not self.cfg.ledger_allow_overdraft:
            pool_delta = sum(p["debit_cents"] - p["credit_cents"]
                             for p in postings if p["account"] == "blaze_pool")
            if self._raw_balance("blaze_pool") + pool_delta < 0:
                raise Refusal("insufficient_pool_balance",
                              "Posting would take the Blaze pool negative; "
                              "LEDGER_ALLOW_OVERDRAFT is off")
        last = self.journal.last_journal_entry()
        entry = {"entry_id": entry_id, "master_key": master_key,
                 "posting_type": posting_type, "memo": memo or "",
                 "postings": postings,
                 "prev_hash": last["entry_hash"] if last else GENESIS_HASH,
                 "created_at": now or datetime.now(timezone.utc).isoformat()}
        entry["entry_hash"] = entry_hash(entry)
        stored, created = self.journal.append_journal_entry(entry)
        if created and self.audit_store is not None:
            self.audit_store.audit("ledger_entry_posted", master_key,
                                   stored["entry_hash"])
        return stored

    # -- Blaze-side funding (never a deposit) ------------------------
    def open_pool(self, *, amount_cents, master_key, memo=""):
        """Opening funding: equity -> pool. Blaze-side origin of funds."""
        return self.post(master_key=master_key, posting_type="opening",
                         memo=memo or "opening equity funding of the Blaze pool",
                         postings=[
                             {"account": "blaze_pool", "debit_cents": amount_cents,
                              "credit_cents": 0},
                             {"account": "equity_opening", "debit_cents": 0,
                              "credit_cents": amount_cents}])

    def record_replenishment(self, *, amount_cents, master_key, rail, evidence):
        """Settled-evidence replenishment: settled rail funds -> pool.

        Recorded only against settled evidence (the same standard the
        authoritative worker applies before seeding: settled evidence,
        once per master key). This is a rail settling INTO Blaze, not
        a deposit by Meg -- there is no deposit path in this design.
        """
        if not evidence or len(str(evidence)) < 10:
            raise Refusal("evidence_required",
                          "Settled evidence (>=10 chars) required for replenishment")
        return self.post(master_key=master_key, posting_type="replenishment",
                         memo=f"settled replenishment via {rail}: {str(evidence)[:120]}",
                         postings=[
                             {"account": "blaze_pool", "debit_cents": amount_cents,
                              "credit_cents": 0},
                             {"account": "rail_settlement", "subaccount": rail,
                              "debit_cents": 0, "credit_cents": amount_cents}])

    def record_mirror_replenishment(self, *, amount_cents, master_key, evidence):
        """Mirror settled-evidence replenishment (Sequence): the
        dual-ledger variant of record_replenishment, used ONLY by
        the Sequence account mirror (injector/sequence/mirror.py).

        Meg's design (2026-12-30): "dual double ledger" -- ONE
        journal, two linked roles. This ledger is the book; the
        Sequence position is carried on its own dedicated chart
        account, money_account (the "Money Account"), instead of
        the generic rail_settlement subaccount the other rails use:

            Dr blaze_pool A / Cr money_account A

        The pool side is identical to record_replenishment -- the
        settled pool balance the orchestrator reads is unchanged --
        and the posting type stays "replenishment", so funding
        semantics and per-key idempotency are exactly the rails'
        own. The credit side lands on money_account, whose derived
        balance therefore reads as the mirrored Sequence settled
        position itself. record_replenishment is untouched: no
        other rail's postings change shape.
        """
        if not evidence or len(str(evidence)) < 10:
            raise Refusal("evidence_required",
                          "Settled evidence (>=10 chars) required for replenishment")
        return self.post(master_key=master_key, posting_type="replenishment",
                         memo=f"settled mirror replenishment via sequence "
                              f"(Money Account): {str(evidence)[:120]}",
                         postings=[
                             {"account": "blaze_pool", "debit_cents": amount_cents,
                              "credit_cents": 0},
                             {"account": "money_account",
                              "debit_cents": 0, "credit_cents": amount_cents}])

    # -- GL booking: Sequence pod positions ---------------------------
    # Where each Sequence pod's settled funds are observed to come
    # FROM, as GL accounts: the Income pod is funded by Sequence's
    # sweep of the linked external Chase account; the Chase pod is
    # funded out of the Income pod (Meg's "Chase Account Saving"
    # rule: Income -> Chase pod). pod name -> (pod GL account,
    # source GL account).
    SEQUENCE_POD_SOURCES = {
        "income": ("sequence_income_pod", "external_chase_3894"),
        "chase": ("sequence_chase_pod", "sequence_income_pod"),
    }

    def record_sequence_pod_settlement(self, *, amount_cents, master_key,
                                       pod, evidence):
        """Book a settled Sequence pod position into the GL.

        The pod leg of a settled Sequence movement, companion to
        record_mirror_replenishment (whose Dr blaze_pool /
        Cr money_account semantics are unchanged): funds observed
        settled in a Sequence pod are recorded as held in that
        pod's GL asset account, against the GL account they were
        observed to come from:

            income pod:  Dr sequence_income_pod / Cr external_chase_3894
            chase pod:   Dr sequence_chase_pod  / Cr sequence_income_pod

        Records only: this posting moves nothing anywhere -- it
        books the settled position the read-only mirror observed,
        against the same settled-evidence standard as every
        replenishment. Posting type "sequence_pod_settlement", so
        its idempotency (same master key as the mirror's
        replenishment entry) is independent of that entry's.
        """
        if not evidence or len(str(evidence)) < 10:
            raise Refusal("evidence_required",
                          "Settled evidence (>=10 chars) required for "
                          "a Sequence pod settlement booking")
        pair = self.SEQUENCE_POD_SOURCES.get(pod or "")
        if pair is None:
            raise Refusal("unknown_sequence_pod",
                          f"Unknown Sequence pod: {pod!r} "
                          "(expected 'income' or 'chase')")
        pod_account, source_account = pair
        return self.post(
            master_key=master_key, posting_type="sequence_pod_settlement",
            memo=f"settled Sequence {pod} pod position: "
                 f"{str(evidence)[:120]}",
            postings=[
                {"account": pod_account, "debit_cents": amount_cents,
                 "credit_cents": 0},
                {"account": source_account, "debit_cents": 0,
                 "credit_cents": amount_cents}])

    # -- derived reads ------------------------------------------------
    def entries(self, master_key=None):
        return self.journal.list_journal_entries(master_key)

    def _raw_balance(self, account_id, subaccount=None):
        total = 0
        for e in self.journal.list_journal_entries():
            for p in e["postings"]:
                if p["account"] != account_id:
                    continue
                if subaccount is not None and p.get("subaccount") != subaccount:
                    continue
                total += p["debit_cents"] - p["credit_cents"]
        return total

    def balance(self, account_id, subaccount=None):
        """Balance derived by summing postings, in the account's
        normal direction. Never a stored number."""
        acct = ACCOUNTS.get(account_id)
        if acct is None:
            raise Refusal("unknown_account", f"Account not in chart: {account_id!r}")
        raw = self._raw_balance(account_id, subaccount)
        return raw if acct.normal_side == "debit" else -raw

    def verify_chain(self):
        """Recompute every hash and link; False if any stored entry
        was edited after the fact."""
        prev = GENESIS_HASH
        for e in self.journal.list_journal_entries():
            if e["prev_hash"] != prev or e["entry_hash"] != entry_hash(e):
                return False
            prev = e["entry_hash"]
        return True
