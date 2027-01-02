"""Ledger orchestrator: an injection's lifecycle as ledger postings.

The orchestrator drives one injection (one master idempotency key)
through its lifecycle purely as ledger state transitions + journal
postings. Rail execution is an INJECTED dependency (RailExecutor):
the orchestrator never calls a real rail itself, and the existing
rails are untouched. Failure semantics mirror injector/core.py:
a definite provider rejection unwinds with REVERSING entries and
lands FAILED; an ambiguous outcome lands UNKNOWN with NO reversal
posted (the money state is not known, so nothing is unwound and
nothing is blindly resent -- manual recovery only). The journal is
append-only: no entry is ever edited or deleted; every correction
is a new reversing entry.

Lifecycle and its postings (amount A, optional fee F):

  authorize      state RESERVED
                 "reserve":  Dr injection_clearing[A] / Cr blaze_pool[A]
                   (the pool -- Blaze's own ledger funds -- commits A
                   to this injection's clearing sub-ledger)
  begin_pull     state PULL_PENDING (rail pull executed via the
                 injected rail, key derived from the master key)
  mark_settled   state SETTLED, only on settled evidence
                 "settled":  Dr rail_settlement[rail] A, Dr blaze_pool A /
                             Cr injection_clearing[A], Cr destination_payable A
                   (the settled pull replenishes the pool -- rails
                   replenish Blaze, exactly Meg's design -- the
                   clearing reserve is discharged, the rail holds
                   the settled funds, and Blaze now owes A onward
                   to the destination)
  begin_push     state PUSH_PENDING -> PUSHED (rail push executed
                 via the injected rail, key derived from the master)
                 "pushed":   Dr destination_payable A /
                             Cr rail_settlement[rail] (A - F), Cr fees F
                   (the payable to Chase ••9804 is cleared)
  complete       state COMPLETED (state only; the books already balance)

Net effect of a full cycle on the pool: zero. The pool is the
working source inside Blaze; settled pulls replenish it. At no
point does any step ask Meg to deposit or pre-fund anything --
there is no such state, posting type, or code path here.

PUSH-ONLY MODE (PUSH_ONLY_MODE, default OFF; Meg's settled design,
2026-12-28 -- the injector is taga-tulak, hindi taga-hatak): with
the mode ON, this orchestrator never initiates a pull. authorize()
and begin_pull() refuse ("push_only_mode") before any provider call
or journal posting, because both exist only to start the pull
lifecycle. Settlement arrives the other way: a rail/account settles
on its own and the settled funds are recorded through the ledger's
existing evidence-gated replenishment posting
(Ledger.record_replenishment). The orchestrator's only action is
then execute_settled_push(): one push to Chase ••9804, executed
through the injected rail, and only against the settled pool
balance derived from the journal -- a push larger than that balance
is refused ("insufficient_settled_balance") before anything is
posted or called. With the mode OFF, every behavior here is exactly
as it was before the mode existed.

PARALLEL ROUTER (injector/push_router/, gate PUSH_ROUTER_ENABLED,
default OFF): the injected rail for execute_settled_push may be the
parallel push router, which fans the one push out across every
ready push rail in priority order (skips never block, definite
failures fall through, an ambiguous outcome stops everything --
never a double send). The record then also stores the router's
report: carried_by (the rail that carried the push), method (the
transfer method it executed) and effective_date (the rail-reported
effective/settlement date, when the rail reports one). With the
router gate OFF, the single injected rail is used exactly as
before.
"""
from ..core import derive_key
from ..errors import ProviderAmbiguous, ProviderDefinite, Refusal
from .master import MasterLedger

STATES = ("RESERVED", "PULL_PENDING", "SETTLED", "PUSH_PENDING",
          "PUSHED", "COMPLETED", "FAILED", "UNKNOWN")


class RailExecutor:
    """Interface for the injected rail dependency. Implementations
    follow the codebase's provider shape (keyword amount + derived
    idempotency key; ProviderDefinite / ProviderAmbiguous on
    failure). The base implementation refuses: no rail is wired
    into the orchestrator by default."""

    def pull(self, *, amount_cents, idempotency_key):
        raise Refusal("rail_not_configured",
                      "No rail executor injected into the ledger orchestrator", 500)

    def push(self, *, amount_cents, idempotency_key):
        raise Refusal("rail_not_configured",
                      "No rail executor injected into the ledger orchestrator", 500)


class LedgerOrchestrator:
    def __init__(self, cfg, ledger, rail=None, audit_store=None):
        self.cfg = cfg; self.ledger = ledger
        self.rail = rail if rail is not None else RailExecutor()
        self.audit_store = audit_store
        self.records = {}
        # The Master Ledger facade (master.py): the settled-push
        # balance read goes through it. Its balance_cents() is the
        # settled pool balance -- the identical number this
        # orchestrator has always read from the journal.
        self.master_ledger = MasterLedger(cfg, ledger)

    # -- gates / helpers ---------------------------------------------
    def _require_orchestrator(self):
        if not self.cfg.ledger_enabled:
            raise Refusal("ledger_disabled",
                          "Double-entry ledger gate is OFF (LEDGER_ENABLED)", 403)
        if not self.cfg.ledger_orchestrator_enabled:
            raise Refusal("ledger_orchestrator_disabled",
                          "Ledger orchestrator gate is OFF "
                          "(LEDGER_ORCHESTRATOR_ENABLED)", 403)

    def _require_not_push_only(self, action):
        """Push-only mode: no pull/debit leg is ever initiated. The
        refusal lands before any provider call or journal posting."""
        if self.cfg.push_only_mode:
            raise Refusal(
                "push_only_mode",
                f"Push-only mode is ON (PUSH_ONLY_MODE): the injector "
                f"pushes only and never pulls; {action} is refused", 403)

    def _audit(self, event, key, detail=""):
        if self.audit_store is not None:
            self.audit_store.audit(event, key, detail)

    def _record(self, master_key):
        r = self.records.get(master_key)
        if not r:
            raise Refusal("not_found", "Ledger operation not found", 404)
        return r

    @staticmethod
    def _public(r):
        return dict(r)

    # -- lifecycle -----------------------------------------------------
    def authorize(self, *, master_key, amount_cents, rail=""):
        """Reserve A from the pool into this injection's clearing
        sub-ledger. Idempotent per master key, like core."""
        self._require_orchestrator()
        # A reserve exists only to start the pull lifecycle; in
        # push-only mode that lifecycle never starts (the push-only
        # entry point is execute_settled_push).
        self._require_not_push_only("authorize")
        if not isinstance(amount_cents, int) or isinstance(amount_cents, bool) \
                or amount_cents <= 0:
            raise Refusal("invalid_amount", "amount_cents must be a positive integer")
        if not master_key or len(str(master_key)) < 8 or len(str(master_key)) > 200:
            raise Refusal("invalid_idempotency_key",
                          "Explicit Idempotency-Key (8-200 chars) required")
        key = str(master_key)
        existing = self.records.get(key)
        if existing:
            if existing["amount_cents"] != amount_cents or existing["rail"] != rail:
                raise Refusal("idempotency_hash_mismatch",
                              "Idempotency key was used with a different request", 409)
            return self._public(existing)  # original record; never a second reserve
        entry = self.ledger.post(
            master_key=key, posting_type="reserve",
            memo=f"reserve for injection via {rail or 'unassigned rail'}",
            postings=[
                {"account": "injection_clearing", "subaccount": key,
                 "debit_cents": amount_cents, "credit_cents": 0},
                {"account": "blaze_pool",
                 "debit_cents": 0, "credit_cents": amount_cents}])
        r = {"idempotency_key": key, "amount_cents": amount_cents, "rail": rail,
             "state": "RESERVED", "reserve_entry_id": entry["entry_id"],
             "settled_entry_id": None, "pushed_entry_id": None,
             "pull_idempotency_key": derive_key(key, "ledger-pull"),
             "push_idempotency_key": derive_key(key, "ledger-push"),
             "pull_transaction_id": None, "provider_transaction_id": None,
             "unknown_stage": None, "error": None}
        self.records[key] = r
        self._audit("ledger_reserved", key, entry["entry_hash"])
        return self._public(r)

    def begin_pull(self, master_key):
        """Execute the pull through the injected rail. Definite
        rejection unwinds the reserve (reversal) and lands FAILED;
        ambiguous lands UNKNOWN with nothing unwound or resent."""
        self._require_orchestrator()
        self._require_not_push_only("begin_pull")
        r = self._record(str(master_key))
        if r["state"] != "RESERVED":
            raise Refusal("invalid_state",
                          f"begin_pull requires RESERVED, found {r['state']}", 409)
        try:
            result = self.rail.pull(amount_cents=r["amount_cents"],
                                    idempotency_key=r["pull_idempotency_key"])
        except ProviderDefinite as e:
            r["error"] = str(e)[:300]
            self._unwind(r, reason="pull rejected")
            r["state"] = "FAILED"
            self._audit("ledger_failed", r["idempotency_key"], "pull rejected")
            return self._public(r)
        except ProviderAmbiguous as e:
            r.update(state="UNKNOWN", unknown_stage="pull", error=str(e)[:300])
            self._audit("ledger_unknown", r["idempotency_key"], "pull")
            return self._public(r)
        r.update(state="PULL_PENDING", error=None,
                 pull_transaction_id=(result or {}).get("pull_transaction_id"))
        self._audit("ledger_pull_pending", r["idempotency_key"],
                    str(r["pull_transaction_id"] or ""))
        return self._public(r)

    def mark_settled(self, master_key, *, evidence):
        """Record settlement ONLY on settled evidence (the codebase's
        standard: settled provider evidence, never an assumption)."""
        self._require_orchestrator()
        r = self._record(str(master_key))
        if r["state"] != "PULL_PENDING":
            raise Refusal("invalid_state",
                          f"mark_settled requires PULL_PENDING, found {r['state']}", 409)
        if not evidence or len(str(evidence)) < 10:
            raise Refusal("evidence_required",
                          "Settled evidence (>=10 chars) required")
        a = r["amount_cents"]
        entry = self.ledger.post(
            master_key=r["idempotency_key"], posting_type="settled",
            memo=f"settled on evidence: {str(evidence)[:120]}",
            postings=[
                {"account": "rail_settlement", "subaccount": r["rail"] or None,
                 "debit_cents": a, "credit_cents": 0},
                {"account": "blaze_pool", "debit_cents": a, "credit_cents": 0},
                {"account": "injection_clearing", "subaccount": r["idempotency_key"],
                 "debit_cents": 0, "credit_cents": a},
                {"account": "destination_payable",
                 "debit_cents": 0, "credit_cents": a}])
        r.update(state="SETTLED", error=None, settled_entry_id=entry["entry_id"])
        self._audit("ledger_settled", r["idempotency_key"], entry["entry_hash"])
        return self._public(r)

    def begin_push(self, master_key, *, fee_cents=0):
        """Execute the push through the injected rail and clear the
        destination payable. Definite rejection unwinds everything
        (reversals) and lands FAILED; ambiguous lands UNKNOWN."""
        self._require_orchestrator()
        r = self._record(str(master_key))
        if r["state"] != "SETTLED":
            raise Refusal("invalid_state",
                          f"begin_push requires SETTLED, found {r['state']}", 409)
        if not isinstance(fee_cents, int) or isinstance(fee_cents, bool) \
                or fee_cents < 0 or fee_cents >= r["amount_cents"]:
            raise Refusal("invalid_amount", "fee_cents must be an integer in [0, amount)")
        r["state"] = "PUSH_PENDING"
        try:
            result = self.rail.push(amount_cents=r["amount_cents"],
                                    idempotency_key=r["push_idempotency_key"])
        except ProviderDefinite as e:
            r["error"] = str(e)[:300]
            self._unwind(r, reason="push rejected")
            r["state"] = "FAILED"
            self._audit("ledger_failed", r["idempotency_key"], "push rejected")
            return self._public(r)
        except ProviderAmbiguous as e:
            r.update(state="UNKNOWN", unknown_stage="push", error=str(e)[:300])
            self._audit("ledger_unknown", r["idempotency_key"], "push")
            return self._public(r)
        a = r["amount_cents"]
        postings = [{"account": "destination_payable",
                     "debit_cents": a, "credit_cents": 0},
                    {"account": "rail_settlement", "subaccount": r["rail"] or None,
                     "debit_cents": 0, "credit_cents": a - fee_cents}]
        if fee_cents:
            postings.append({"account": "fees",
                             "debit_cents": 0, "credit_cents": fee_cents})
        entry = self.ledger.post(master_key=r["idempotency_key"],
                                 posting_type="pushed",
                                 memo="destination payable cleared (Chase ••9804)",
                                 postings=postings)
        r.update(state="PUSHED", error=None, pushed_entry_id=entry["entry_id"],
                 provider_transaction_id=(result or {}).get("provider_transaction_id"))
        self._audit("ledger_pushed", r["idempotency_key"], entry["entry_hash"])
        return self._public(r)

    def execute_settled_push(self, *, master_key, amount_cents, rail="",
                             fee_cents=0):
        """PUSH-ONLY MODE: the injector's only action. One push to
        Chase ••9804 through the injected rail, against the settled
        pool balance derived from the journal (funds recorded through
        the evidence-gated replenishment/opening postings -- never a
        pull, never a deposit). A push larger than the settled pool
        balance is refused before any record, posting, or provider
        call. Idempotent per master key: a replay returns the
        original record and never pushes twice; an UNKNOWN record is
        returned as-is and never resent (manual recovery only), the
        same semantics as begin_push. Definite rejection lands FAILED
        with nothing posted (the pool is untouched); success posts
        the "pushed" entry -- Dr rail_settlement (the settlement
        source is closed out) / Cr blaze_pool (net of fee), Cr fees
        -- and lands PUSHED; complete() finishes it, as usual."""
        self._require_orchestrator()
        if not self.cfg.push_only_mode:
            raise Refusal("push_only_disabled",
                          "Push-only execution requires PUSH_ONLY_MODE", 403)
        if not isinstance(amount_cents, int) or isinstance(amount_cents, bool) \
                or amount_cents <= 0:
            raise Refusal("invalid_amount", "amount_cents must be a positive integer")
        if not master_key or len(str(master_key)) < 8 or len(str(master_key)) > 200:
            raise Refusal("invalid_idempotency_key",
                          "Explicit Idempotency-Key (8-200 chars) required")
        if not isinstance(fee_cents, int) or isinstance(fee_cents, bool) \
                or fee_cents < 0 or fee_cents >= amount_cents:
            raise Refusal("invalid_amount", "fee_cents must be an integer in [0, amount)")
        key = str(master_key)
        existing = self.records.get(key)
        if existing:
            if existing.get("mode") != "push_only" \
                    or existing["amount_cents"] != amount_cents \
                    or existing["rail"] != rail:
                raise Refusal("idempotency_hash_mismatch",
                              "Idempotency key was used with a different request", 409)
            return self._public(existing)  # original record; never a second push
        settled = self.master_ledger.balance_cents()
        if amount_cents > settled:
            raise Refusal("insufficient_settled_balance",
                          f"Push of {amount_cents} exceeds the settled pool "
                          f"balance ({settled}); nothing is pushed")
        r = {"idempotency_key": key, "amount_cents": amount_cents, "rail": rail,
             "mode": "push_only", "state": "PUSH_PENDING",
             "reserve_entry_id": None, "settled_entry_id": None,
             "pushed_entry_id": None,
             "pull_idempotency_key": None,
             "push_idempotency_key": derive_key(key, "ledger-push"),
             "pull_transaction_id": None, "provider_transaction_id": None,
             # Router-reported facts about the push that carried this
             # record (parallel push router, injector/push_router/):
             # which rail carried it, the transfer method it executed,
             # and the rail-reported effective/settlement date. All
             # None for a single-rail push that reports none of them.
             "carried_by": None, "method": None, "effective_date": None,
             "refresh_failed": False,
             "unknown_stage": None, "error": None}
        self.records[key] = r
        try:
            result = self.rail.push(amount_cents=amount_cents,
                                    idempotency_key=r["push_idempotency_key"])
        except ProviderDefinite as e:
            r.update(state="FAILED", error=str(e)[:300])
            self._audit("ledger_failed", key, "push-only push rejected")
            return self._public(r)
        except ProviderAmbiguous as e:
            r.update(state="UNKNOWN", unknown_stage="push", error=str(e)[:300])
            self._audit("ledger_unknown", key, "push")
            return self._public(r)
        postings = [{"account": "rail_settlement", "subaccount": rail or None,
                     "debit_cents": amount_cents, "credit_cents": 0},
                    {"account": "blaze_pool",
                     "debit_cents": 0, "credit_cents": amount_cents - fee_cents}]
        if fee_cents:
            postings.append({"account": "fees",
                             "debit_cents": 0, "credit_cents": fee_cents})
        entry = self.ledger.post(master_key=key, posting_type="pushed",
                                 memo="push-only payout to Chase ••9804 "
                                      "from the settled pool balance",
                                 postings=postings)
        r.update(state="PUSHED", error=None, pushed_entry_id=entry["entry_id"],
                 provider_transaction_id=(result or {}).get("provider_transaction_id"),
                 carried_by=(result or {}).get("rail"),
                 method=(result or {}).get("method"),
                 effective_date=(result or {}).get("effective_date"))
        self._audit("ledger_pushed", key, entry["entry_hash"])
        return self._public(r)

    def complete(self, master_key):
        self._require_orchestrator()
        r = self._record(str(master_key))
        if r["state"] != "PUSHED":
            raise Refusal("invalid_state",
                          f"complete requires PUSHED, found {r['state']}", 409)
        r["state"] = "COMPLETED"
        self._audit("ledger_completed", r["idempotency_key"], "")
        return self._public(r)

    # -- failure handling: reversals only, never edits ------------------
    def _unwind(self, r, *, reason):
        """Post the reversing entries that undo whatever this record
        has posted, newest first. Entries themselves are never
        edited or deleted."""
        key = r["idempotency_key"]; a = r["amount_cents"]
        posted = {e["posting_type"] for e in self.ledger.entries(key)}
        if "settled" in posted and "pushed" not in posted \
                and "settlement_reversal" not in posted:
            self.ledger.post(
                master_key=key, posting_type="settlement_reversal",
                memo=f"reversal of settled posting: {reason}",
                postings=[
                    {"account": "injection_clearing", "subaccount": key,
                     "debit_cents": a, "credit_cents": 0},
                    {"account": "destination_payable",
                     "debit_cents": a, "credit_cents": 0},
                    {"account": "rail_settlement", "subaccount": r["rail"] or None,
                     "debit_cents": 0, "credit_cents": a},
                    {"account": "blaze_pool",
                     "debit_cents": 0, "credit_cents": a}])
        posted = {e["posting_type"] for e in self.ledger.entries(key)}
        if "reserve" in posted and "reserve_reversal" not in posted:
            self.ledger.post(
                master_key=key, posting_type="reserve_reversal",
                memo=f"reversal of reserve posting: {reason}",
                postings=[
                    {"account": "blaze_pool",
                     "debit_cents": a, "credit_cents": 0},
                    {"account": "injection_clearing", "subaccount": key,
                     "debit_cents": 0, "credit_cents": a}])

    def fail(self, master_key, *, reason="failed"):
        """Fail an in-flight operation: reversals posted, state FAILED.
        UNKNOWN operations are never unwound here -- their money
        state is not known (manual recovery only, as in core)."""
        self._require_orchestrator()
        r = self._record(str(master_key))
        if r["state"] in ("COMPLETED", "FAILED"):
            return self._public(r)
        if r["state"] == "UNKNOWN":
            raise Refusal("unknown_blocking",
                          "An UNKNOWN operation is never unwound without "
                          "provider evidence; manual recovery only", 409)
        self._unwind(r, reason=reason)
        r.update(state="FAILED", error=str(reason)[:300])
        self._audit("ledger_failed", r["idempotency_key"], str(reason)[:200])
        return self._public(r)

    def get(self, master_key):
        self._require_orchestrator()
        return self._public(self._record(str(master_key)))
