"""Sequence account mirror: READ-ONLY, the ledger's source feed.

Meg's design revision (2026-12-30): in addition to the trigger
rail, Sequence PARSES/MIRRORS her linked bank account into the
Blaze double-entry ledger as the ledger's source feed. This module
is that mirror, and it is strictly read-only against Sequence:

  - SequenceAccountReader issues GET requests ONLY (the Platform
    account list, the per-account detail that carries the balance,
    and per-account history). It has no rule-firing, transfer, or
    rule call of any kind -- the rule-firing endpoint is never
    referenced here.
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
    rail's settlement evidence. Since the GL upgrade (2026-12-31),
    a POD account's sync also books the general-ledger pod leg
    (Ledger.record_sequence_pod_settlement) so the settled pod
    position stands in the pod's own GL asset account; external
    accounts book the replenishment entry alone, as before.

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


def _int_or_none(v):
    return v if isinstance(v, int) and not isinstance(v, bool) else None


class SequenceAccountReader:
    """GET-only reads of Meg's Sequence-linked accounts."""

    def __init__(self, cfg, client=None):
        self.cfg = cfg
        self.client = client or SequenceClient(cfg)

    def list_accounts(self):
        """Platform reads -> validated balance snapshots:
        [{account_id, label, account_type, institution_name,
        settled_cents, available_cents, snapshot_seq}].

        The Platform account LIST carries summaries only (no
        balances), so each account's settled balance comes from
        its DETAIL read: balance.balanceInCents is the settled
        (current) balance and balance.availableBalanceInCents the
        available balance. The snapshot sequence is the detail's
        updatedAt -- the stamp that changes when the account's
        observed state changes. A snapshot without a stable
        identity (account id + snapshot sequence) or without an
        integer settled balance (the Platform balance object is
        null, or its balanceInCents is null, when balance data is
        unavailable) cannot be mirrored idempotently and is a
        Refusal, never a guess."""
        out = []
        for summary in self.client.list_account_summaries():
            if not isinstance(summary, dict):
                raise Refusal("sequence_malformed",
                              "Sequence account entry is not an object",
                              502)
            account_id = summary.get("id")
            if not isinstance(account_id, str) or not account_id:
                raise Refusal("sequence_malformed",
                              "Sequence account summary lacks an id",
                              502)
            detail = self.client.get_account(account_id)
            balance = detail.get("balance")
            if not isinstance(balance, dict):
                raise Refusal(
                    "sequence_malformed",
                    "Sequence account detail carries no balance "
                    "object", 502)
            settled = _int_or_none(balance.get("balanceInCents"))
            seq = detail.get("updatedAt") or summary.get("updatedAt")
            if settled is None or settled < 0 \
                    or not isinstance(seq, str) or not seq:
                raise Refusal(
                    "sequence_malformed",
                    "Sequence account snapshot lacks an integer "
                    "settled balance or a snapshot sequence", 502)
            available = _int_or_none(
                balance.get("availableBalanceInCents"))
            out.append({
                "account_id": account_id,
                "label": str(detail.get("name")
                             or summary.get("name") or ""),
                "account_type": str(detail.get("type")
                                    or summary.get("type") or ""),
                "institution_name": str(
                    detail.get("institutionName")
                    or summary.get("institutionName") or ""),
                "settled_cents": settled,
                "available_cents": settled if available is None
                                   else available,
                "snapshot_seq": seq})
        return out

    def list_transactions(self, account_id):
        """GET /accounts/{id}/history -> the account's history as
        returned by Sequence (read-only evidence; the mirror posts
        from balance snapshots, not from individual history
        entries). The Platform API has no per-account transactions
        endpoint; account history is its evidence feed."""
        data = self.client.get_json(f"/accounts/{account_id}/history")
        if isinstance(data, dict):
            inner = data.get("data")
            if isinstance(inner, dict) \
                    and isinstance(inner.get("items"), list):
                return inner["items"]
            return inner if inner is not None else data
        return data

    def list_rules(self):
        """GET /rules -> validated rule summaries:
        [{rule_id, name, description, status, is_supported}].
        Read-only inspection (which rules exist, whether the
        configured rule is ENABLED); firing a rule lives in the
        push service, never here."""
        out = []
        for rule in self.client.list_rules():
            if not isinstance(rule, dict) \
                    or not isinstance(rule.get("id"), str) \
                    or not rule.get("id"):
                raise Refusal("sequence_malformed",
                              "Sequence rule summary lacks an id",
                              502)
            out.append({
                "rule_id": rule["id"],
                "name": str(rule.get("name") or ""),
                "description": str(rule.get("description") or ""),
                "status": str(rule.get("status") or ""),
                "is_supported": bool(rule.get("isSupported"))})
        return out


# Sequence account type -> GL pod name (journal.Ledger's
# SEQUENCE_POD_SOURCES). Meg's Sequence holds exactly one pod of
# each kind: the INCOME_SOURCE is the Income pod; the POD is the
# Chase pod. External accounts are not pods and book no pod leg.
_POD_BY_ACCOUNT_TYPE = {"INCOME_SOURCE": "income", "POD": "chase"}


class MirrorSync:
    """One-way sync: Sequence balance snapshots -> ledger
    settlement postings, through
    Ledger.record_mirror_replenishment (Dr blaze_pool /
    Cr money_account, the "Money Account").

    For POD accounts the sync additionally books the GL pod leg
    (Ledger.record_sequence_pod_settlement): the settled position
    is recorded in the pod's own GL asset account against the GL
    account it was observed to come from, so a settled Sequence
    movement books through the general ledger end-to-end. The
    replenishment posting itself is unchanged in shape and count:
    external accounts book exactly the one replenishment entry,
    exactly as before."""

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
                      "entry_id": None,
                      "pod_entry_id": None}
            if delta > 0:
                master_key = (f"{MIRROR_KEY_PREFIX}:{account_id}:"
                              f"{snap['snapshot_seq']}")
                evidence = (f"sequence mirror snapshot "
                            f"{snap['snapshot_seq']} account "
                            f"{account_id} settled_cents {settled}")
                entry = self.ledger.record_mirror_replenishment(
                    amount_cents=delta, master_key=master_key,
                    evidence=evidence)
                result["outcome"] = "posted"
                result["entry_id"] = entry["entry_id"]
                self._audit("sequence_mirror_posted", master_key,
                            f"account:{account_id} "
                            f"settled_cents:{settled} "
                            f"delta_cents:{delta}")
                # GL pod leg (pods only): book the settled
                # position into the pod's GL asset account. Same
                # master key, distinct posting type -- its own
                # idempotency, independent of the replenishment.
                pod = _POD_BY_ACCOUNT_TYPE.get(snap["account_type"])
                if pod is not None:
                    pod_entry = \
                        self.ledger.record_sequence_pod_settlement(
                            amount_cents=delta, master_key=master_key,
                            pod=pod, evidence=evidence)
                    result["pod_entry_id"] = pod_entry["entry_id"]
                    self._audit("sequence_pod_settlement_posted",
                                master_key,
                                f"account:{account_id} pod:{pod} "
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
