"""Sequence account mirror: READ-ONLY, the ledger's source feed.

Meg's design revision (2026-12-30): in addition to the trigger
rail, Sequence PARSES/MIRRORS her linked bank account into the
Blaze double-entry ledger as the ledger's source feed. This module
is that mirror, and it is strictly read-only against Sequence:

  - SequenceAccountReader issues GET requests ONLY (the account
    list with balance snapshots, and per-account transactions). It
    has no trigger, transfer, or rule call of any kind -- the
    trigger endpoint is never referenced here.
  - MirrorSync converts each observed SETTLED balance snapshot
    into a settlement posting in the EXISTING double-entry ledger
    (injector/double_entry/journal.py) through its mirror
    settled-evidence entry point,
    Ledger.record_mirror_replenishment(). Meg's "dual double
    ledger" design (2026-12-30): ONE journal, two linked roles --
    this ledger is the book the mirror reads and writes through,
    and the Sequence position is carried on its own dedicated
    chart account, money_account (the "Money Account"): each
    posting is Dr blaze_pool / Cr money_account, so the pool the
    orchestrator reads grows exactly as with any rail's
    replenishment, while the Money Account's own derived balance
    reads as the mirrored settled position itself, distinct from
    the generic rail_settlement subaccounts. No parallel ledger
    or second journal is invented; postings are balanced and
    hash-chained by the ledger itself, exactly like every other
    rail's settlement evidence.

Mirror semantics (a balance snapshot is a LEVEL, not a flow):
  - For each account, the mirror tracks how much settled balance
    it has already recorded -- derived from the journal itself
    (the account's prior mirror replenishment entries), never from
    a stored side number.
  - A sync posts only the DELTA between the newly observed settled
    balance and the already-mirrored total, under a master key
    derived from (account, snapshot sequence): re-syncing the same
    snapshot computes a zero delta and posts NOTHING new, and the
    ledger's own per-key idempotency is the second lock.
  - If the observed settled balance DROPS below the mirrored total
    (funds left the account), the mirror posts NOTHING: a mirror
    never claws pool funds back on its own. The sync reports the
    account as "diverged" for manual review.

Gate: SEQUENCE_MIRROR_ENABLED (injector/config.py, default OFF) is
the mirror's own gate, separate from the push rail's gates. While
it is off, sync refuses ("sequence_mirror_disabled", 403) before
any HTTP call. The mirror also needs only the read configuration
(base URL + scoped api key) -- no rule id -- and the ledger's own
LEDGER_ENABLED gate still applies at posting time, as everywhere.

The accounts and balances observed here are Meg's own linked
accounts inside Sequence. Account identifiers from the API are
used as opaque ids in master keys and evidence strings; no bank
account or routing number is read, stored, or posted.
"""
from ..errors import Refusal
from .client import SequenceClient

MIRROR_KEY_PREFIX = "sequence-mirror"


def _snapshot_seq(acct):
    for field in ("snapshot_seq", "snapshot_id", "as_of", "updated_at"):
        v = acct.get(field)
        if isinstance(v, str) and v:
            return v
    return None


def _cents(acct, *fields):
    for field in fields:
        v = acct.get(field)
        if isinstance(v, int) and not isinstance(v, bool):
            return v
    return None


class SequenceAccountReader:
    """GET-only reads of Meg's Sequence-linked accounts."""

    def __init__(self, cfg, client=None):
        self.cfg = cfg
        self.client = client or SequenceClient(cfg)

    def list_accounts(self):
        """GET /api/v1/accounts -> validated balance snapshots:
        [{account_id, label, settled_cents, available_cents,
        snapshot_seq}]. A snapshot without a stable identity
        (account id + snapshot sequence) or without an integer
        settled balance cannot be mirrored idempotently and is a
        Refusal, never a guess."""
        data = self.client.get_json("/api/v1/accounts")
        raw = data.get("accounts") if isinstance(data, dict) else data
        if not isinstance(raw, list):
            raise Refusal("sequence_malformed",
                          "Sequence accounts response carries no "
                          "account list", 502)
        out = []
        for acct in raw:
            if not isinstance(acct, dict):
                raise Refusal("sequence_malformed",
                              "Sequence account entry is not an object",
                              502)
            account_id = acct.get("id") or acct.get("account_id")
            settled = _cents(acct, "settled_cents",
                             "settled_balance_cents", "balance_cents")
            seq = _snapshot_seq(acct)
            if not isinstance(account_id, str) or not account_id \
                    or settled is None or settled < 0 or seq is None:
                raise Refusal(
                    "sequence_malformed",
                    "Sequence account snapshot lacks an id, an "
                    "integer settled balance, or a snapshot sequence",
                    502)
            available = _cents(acct, "available_cents",
                               "available_balance_cents")
            out.append({
                "account_id": account_id,
                "label": str(acct.get("label") or acct.get("name") or ""),
                "settled_cents": settled,
                "available_cents": settled if available is None
                                   else available,
                "snapshot_seq": seq})
        return out

    def list_transactions(self, account_id):
        """GET /api/v1/accounts/{id}/transactions -> the account's
        transactions as returned by Sequence (read-only evidence;
        the mirror posts from balance snapshots, not from
        individual transactions)."""
        data = self.client.get_json(
            f"/api/v1/accounts/{account_id}/transactions")
        if isinstance(data, dict):
            txns = data.get("transactions")
            return txns if isinstance(txns, list) else data
        return data


class MirrorSync:
    """One-way sync: Sequence balance snapshots -> ledger
    settlement postings, through
    Ledger.record_mirror_replenishment (Dr blaze_pool /
    Cr money_account, the "Money Account")."""

    def __init__(self, cfg, ledger, reader=None, audit_store=None):
        self.cfg = cfg
        self.ledger = ledger
        self.reader = reader or SequenceAccountReader(cfg)
        self.audit_store = audit_store

    # -- gate + config ------------------------------------------------
    def _require_ready(self):
        if not self.cfg.sequence_mirror_enabled:
            raise Refusal("sequence_mirror_disabled",
                          "SEQUENCE_MIRROR_ENABLED is off; no "
                          "Sequence account is read", 403)
        missing = [name for name, ok in (
            ("SEQUENCE_BASE_URL", bool(self.cfg.sequence_base_url)),
            ("SEQUENCE_API_KEY", bool(self.cfg.sequence_api_key)),
        ) if not ok]
        if missing:
            raise Refusal("sequence_not_configured",
                          "Sequence mirror is not configured: "
                          + ", ".join(missing), 500)

    def _audit(self, event, key, detail=""):
        if self.audit_store is not None:
            self.audit_store.audit(event, key, detail)

    # -- derived state --------------------------------------------------
    def mirrored_cents(self, account_id):
        """Settled cents already mirrored for this account, derived
        by summing this mirror's own replenishment entries in the
        journal (the blaze_pool side). No stored side number."""
        prefix = f"{MIRROR_KEY_PREFIX}:{account_id}:"
        total = 0
        for e in self.ledger.entries():
            if e["posting_type"] != "replenishment":
                continue
            if not e["master_key"].startswith(prefix):
                continue
            for p in e["postings"]:
                if p["account"] == "blaze_pool":
                    total += p["debit_cents"] - p["credit_cents"]
        return total

    # -- the sync ---------------------------------------------------------
    def sync_once(self):
        """Read every linked account's settled snapshot once and
        post the newly observed settled delta per account. Returns
        one result dict per account. Read-only against Sequence:
        the only calls made are the reader's GETs."""
        self._require_ready()
        results = []
        for snap in self.reader.list_accounts():
            account_id = snap["account_id"]
            settled = snap["settled_cents"]
            already = self.mirrored_cents(account_id)
            delta = settled - already
            result = {"account_id": account_id,
                      "snapshot_seq": snap["snapshot_seq"],
                      "settled_cents": settled,
                      "available_cents": snap["available_cents"],
                      "mirrored_cents": already,
                      "delta_cents": delta,
                      "entry_id": None}
            if delta > 0:
                master_key = (f"{MIRROR_KEY_PREFIX}:{account_id}:"
                              f"{snap['snapshot_seq']}")
                entry = self.ledger.record_mirror_replenishment(
                    amount_cents=delta, master_key=master_key,
                    evidence=(f"sequence mirror snapshot "
                              f"{snap['snapshot_seq']} account "
                              f"{account_id} settled_cents {settled}"))
                result["outcome"] = "posted"
                result["entry_id"] = entry["entry_id"]
                self._audit("sequence_mirror_posted", master_key,
                            f"account:{account_id} "
                            f"settled_cents:{settled} "
                            f"delta_cents:{delta}")
            elif delta == 0:
                result["outcome"] = "unchanged"
            else:
                # Observed settled balance fell below what the
                # mirror already recorded: funds left the account.
                # The mirror never reverses pool postings on its
                # own -- flag for manual review.
                result["outcome"] = "diverged"
            results.append(result)
        return results
