"""Lithic account mirror: READ-ONLY, a ledger source feed.

The Lithic counterpart of the Sequence account mirror
(injector/sequence/mirror.py), with the same semantics, pointed
at the program's OPERATING financial account: Lithic PARSES/
MIRRORS the account's settled position into the Blaze
double-entry ledger as settlement evidence. This module is
strictly read-only against Lithic:

  - LithicAccountReader issues GET requests ONLY (the financial
    account list, and the OPERATING account's balances). It has
    no payment, enrollment, or write call of any kind -- the
    POST /payments endpoint is never referenced here.
  - LithicMirrorSync converts each observed SETTLED balance
    snapshot into a settlement posting in the EXISTING
    double-entry ledger (injector/double_entry/journal.py)
    through the same mirror settled-evidence entry point the
    Sequence mirror uses, Ledger.record_mirror_replenishment()
    (Dr blaze_pool / Cr money_account -- the "Money Account"):
    the pool the orchestrator reads grows exactly as with any
    rail's replenishment, and the Money Account's derived balance
    reads as the mirrored settled position. No parallel ledger or
    second journal is invented; postings are balanced and
    hash-chained by the ledger itself.

What "settled" means at Lithic (Balances reference, checked
2026-12-31): a balance carries available_amount (funds stored
that can be spent or transferred -- settled AND released),
pending_amount (funds set aside for in-process transactions and
holds; ACH debit originations sit in pending, by default two
business days, before release) and total_amount (available +
pending). The mirror books AVAILABLE only: pending funds have
arrived at the sponsor bank but are still inside their return
window and cannot be drawn on, so they are not settlement
evidence yet. When a pending origination releases, available
rises and the next sync books exactly that delta.

Mirror semantics (a balance snapshot is a LEVEL, not a flow --
identical to the Sequence mirror's):
  - The mirror tracks how much settled balance it has already
    recorded for the account -- derived from the journal itself
    (the account's prior mirror replenishment entries), never
    from a stored side number.
  - A sync posts only the DELTA between the newly observed
    settled balance and the already-mirrored total, under a
    master key derived from (account, snapshot sequence):
    re-syncing the same snapshot computes a zero delta and posts
    NOTHING new, and the ledger's own per-key idempotency is the
    second lock.
  - If the observed settled balance DROPS below the mirrored
    total (funds left the account), the mirror posts NOTHING: a
    mirror never claws pool funds back on its own. The sync
    reports the account as "diverged" for manual review.

Gate: LITHIC_MIRROR_ENABLED (injector/config.py, default OFF) is
the mirror's own gate, separate from the push rail's gates.
While it is off, sync refuses ("lithic_mirror_disabled", 403)
before any HTTP call. The mirror needs only the read
configuration (base URL + api key + the OPERATING account token)
-- no external bank account token -- and the ledger's own
LEDGER_ENABLED gate still applies at posting time, as
everywhere.

Only the OPERATING account's token and type are consumed from
the financial account list; the program accounts' bank numbers
in that payload are never read, stored, or posted.
"""
from ..errors import Refusal
from .client import LithicClient

MIRROR_KEY_PREFIX = "lithic-mirror"


def _int_or_none(v):
    return v if isinstance(v, int) and not isinstance(v, bool) else None


class LithicAccountReader:
    """GET-only reads of the program's OPERATING account."""

    def __init__(self, cfg, client=None):
        self.cfg = cfg
        self.client = client or LithicClient(cfg)

    def operating_snapshot(self):
        """Platform reads -> one validated balance snapshot:
        {account_id, label, account_type, settled_cents,
        available_cents, total_cents, pending_cents,
        snapshot_seq}.

        The account is the one named by the host-configured
        OPERATING token: the financial account list must contain
        it AND its type must be OPERATING -- any other account
        (RESERVE, ISSUING) is never mirrored in its place. Its
        settled balance comes from the balances read:
        settled = available_amount (settled and released; see
        the module docstring), and the snapshot sequence is the
        balance's "updated" stamp -- the stamp that changes when
        the account's observed state changes. A snapshot without
        a stable identity (account token + snapshot sequence) or
        without an integer available balance cannot be mirrored
        idempotently and is a Refusal, never a guess."""
        token = self.cfg.lithic_operating_account_token
        account = None
        for entry in self.client.list_financial_accounts():
            if isinstance(entry, dict) and entry.get("token") == token:
                account = entry
                break
        if account is None:
            raise Refusal("lithic_malformed",
                          "Configured OPERATING account token is "
                          "not in the Lithic financial account list",
                          502)
        if account.get("type") != "OPERATING":
            raise Refusal("lithic_malformed",
                          "Configured Lithic account is not the "
                          "OPERATING financial account", 502)
        balances = self.client.get_balances(token)
        balance = next(
            (b for b in balances
             if isinstance(b, dict)
             and b.get("financial_account_token") in (None, token)),
            None)
        if balance is None:
            raise Refusal("lithic_malformed",
                          "Lithic balances read carries no balance "
                          "for the OPERATING account", 502)
        settled = _int_or_none(balance.get("available_amount"))
        seq = balance.get("updated")
        if settled is None or settled < 0 \
                or not isinstance(seq, str) or not seq:
            raise Refusal("lithic_malformed",
                          "Lithic balance snapshot lacks an integer "
                          "available balance or a snapshot sequence",
                          502)
        return {"account_id": token,
                "label": "OPERATING",
                "account_type": "OPERATING",
                "settled_cents": settled,
                "available_cents": settled,
                "total_cents": _int_or_none(balance.get("total_amount")),
                "pending_cents": _int_or_none(
                    balance.get("pending_amount")),
                "snapshot_seq": seq}


class LithicMirrorSync:
    """One-way sync: Lithic OPERATING balance snapshots -> ledger
    settlement postings, through
    Ledger.record_mirror_replenishment (Dr blaze_pool /
    Cr money_account, the "Money Account") -- the same posting
    the Sequence mirror books, so the two mirrors' settled
    evidence lands in one pool and one Money Account."""

    def __init__(self, cfg, ledger, reader=None, audit_store=None):
        self.cfg = cfg
        self.ledger = ledger
        self.reader = reader or LithicAccountReader(cfg)
        self.audit_store = audit_store

    # -- gate + config ------------------------------------------------
    def _require_ready(self):
        if not self.cfg.lithic_mirror_enabled:
            raise Refusal("lithic_mirror_disabled",
                          "LITHIC_MIRROR_ENABLED is off; no "
                          "Lithic account is read", 403)
        missing = [name for name, ok in (
            ("LITHIC_BASE_URL", bool(self.cfg.lithic_base_url)),
            ("LITHIC_API_KEY", bool(self.cfg.lithic_api_key)),
            ("LITHIC_OPERATING_ACCOUNT_TOKEN",
             bool(self.cfg.lithic_operating_account_token)),
        ) if not ok]
        if missing:
            raise Refusal("lithic_not_configured",
                          "Lithic mirror is not configured: "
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
        """Read the OPERATING account's settled snapshot once and
        post the newly observed settled delta. Returns a one-item
        result list (the Sequence mirror's per-account shape).
        Read-only against Lithic: the only calls made are the
        reader's GETs."""
        self._require_ready()
        snap = self.reader.operating_snapshot()
        account_id = snap["account_id"]
        settled = snap["settled_cents"]
        already = self.mirrored_cents(account_id)
        delta = settled - already
        result = {"account_id": account_id,
                  "snapshot_seq": snap["snapshot_seq"],
                  "settled_cents": settled,
                  "available_cents": snap["available_cents"],
                  "total_cents": snap["total_cents"],
                  "pending_cents": snap["pending_cents"],
                  "mirrored_cents": already,
                  "delta_cents": delta,
                  "entry_id": None}
        if delta > 0:
            master_key = (f"{MIRROR_KEY_PREFIX}:{account_id}:"
                          f"{snap['snapshot_seq']}")
            evidence = (f"lithic mirror snapshot "
                        f"{snap['snapshot_seq']} account "
                        f"{account_id} settled_cents {settled}")
            entry = self.ledger.record_mirror_replenishment(
                amount_cents=delta, master_key=master_key,
                evidence=evidence)
            result["outcome"] = "posted"
            result["entry_id"] = entry["entry_id"]
            self._audit("lithic_mirror_posted", master_key,
                        f"account:{account_id} "
                        f"settled_cents:{settled} "
                        f"delta_cents:{delta}")
        elif delta == 0:
            result["outcome"] = "unchanged"
        else:
            # Observed settled balance fell below what the mirror
            # already recorded: funds left the account. The mirror
            # never reverses pool postings on its own -- flag for
            # manual review.
            result["outcome"] = "diverged"
        return [result]
