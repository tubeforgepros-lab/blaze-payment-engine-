"""The Master Ledger: the representative of the external account.

Meg's definition (2026-12-31), verbatim: "Master ledger is the
representative of external account that has the same functionality."
And her instruction for this build: "Implement that integration --
it should have the function for the Master Ledger, same with the
external account capability."

So this module is ONE representative account inside the general
ledger that stands in for the external account Chase ••9804 and
functions like that account inside the system. The representative
is the existing chart account money_account (the "Money Account",
accounts.py) -- its code is NOT renamed: existing tests and health
fields depend on it. This facade binds to that account and exposes
the same function set an external account has:

  details()        the representative's identity view (label
                   "Chase ••9804", currency USD, account code
                   money_account, status derived from the gates)
  balances()       settled balance and total balance
  balance_cents()  the settled balance (the push discipline's
                   number; see the judgment call below)
  credit_settled() a settled arrival booked TO the representative
                   (the mirror replenishment posting)
  debit_for_push() a debit FROM the settled balance (the
                   orchestrator's settled-push posting)
  transfer()       execute the push itself, through the existing
                   orchestrator / push router and its injected
                   rail, against the settled balance
  history()        the representative's transaction list
  statement()      the representative's per-period statement

Every one of these is backed by the journal's existing balanced,
idempotent postings -- no new posting type, no new account, and NO
new money path: there is still no deposit or prefunding account or
posting anywhere (the standing chart test asserts this). Credits
use the mirror replenishment semantics (Dr blaze_pool /
Cr money_account, settled evidence required, exactly the Sequence
mirror's own entry point); debits use the orchestrator's
settled-push posting (Dr rail_settlement / Cr blaze_pool, net of
fee). The facade holds no rail of its own: transfer() delegates to
a LedgerOrchestrator the host wires in, exactly as the orchestrator
already receives its rail by injection.

IDEMPOTENCY RULE (Meg, 2026-12-31): EVERY transfer call executed
by the Master Ledger must carry an idempotency key to execute.
Every function here that executes a transfer -- credit_settled,
debit_for_push, transfer -- requires a non-empty master key: a
call with a missing or empty key is refused with the typed
Refusal "invalid_idempotency_key" BEFORE any posting or HTTP, and
nothing is recorded. Keyed calls stay idempotent through the
journal's own per-key semantics: the same key replays the same
record and never double-posts or double-executes. The read
functions (details, balances, balance_cents, history, statement)
execute no transfer and need no key.

Gates: no new gate exists here, and none defaults on. Writes flow
through Ledger.post, which enforces the existing LEDGER_ENABLED
gate ("ledger_disabled"); transfer() additionally inherits the
orchestrator's own gates (LEDGER_ORCHESTRATOR_ENABLED,
PUSH_ONLY_MODE) because it IS the orchestrator's execution.

Judgment call (the definition is one sentence; this is the one
place it needed interpretation): "settled balance" vs "total
balance". The representative's TOTAL balance is its own derived
account balance -- every posting ever booked to money_account,
net, in its normal (credit) direction. The SETTLED balance is the
settled balance available to push: the pool's derived settled
balance, the exact number LedgerOrchestrator.execute_settled_push
has always enforced. The two are the two sides of one design:
every settled credit to the representative is one balanced posting
whose debit side is the pool (Dr blaze_pool / Cr money_account),
so the representative's credits ARE settled pool funds as booked
to it, while the pool balance also carries the opening and the
other rails' settled replenishments. balance_cents() returns the
settled balance, so the orchestrator's settled-push read wired
through this facade is the identical number it read before.

What this module deliberately does NOT build (an earlier framing
Meg rejected): per-account capability flags, and an
external-account link registry. The Master Ledger is one
representative account, not a capability matrix.
"""
from ..errors import Refusal
from .accounts import ACCOUNTS
from .gl import GeneralLedger

# The representative account: the existing "Money Account" chart
# account stands in for the external account inside the system.
REPRESENTATIVE_ACCOUNT = "money_account"
# The external account the representative stands in for, by its
# established masked label (the same label injector/core.py and
# the chart expose; no real account number appears here, as
# everywhere in this codebase).
REPRESENTATIVE_LABEL = "Chase ••9804"
REPRESENTATIVE_CURRENCY = "USD"


class MasterLedger:
    """The Master Ledger facade: the representative of Chase
    ••9804, bound to the money_account chart account, with the
    function set of an external account. All balances are derived
    from journal postings; nothing is stored as a number here."""

    def __init__(self, cfg, ledger, orchestrator=None):
        self.cfg = cfg
        self.ledger = ledger
        # Injected execution dependency for transfer() -- a
        # LedgerOrchestrator (which itself carries the injected
        # rail / push router). None until the host wires one in;
        # transfer() then refuses, it never invents an execution.
        self.orchestrator = orchestrator

    # -- Meg's idempotency rule --------------------------------------
    @staticmethod
    def _require_key(master_key):
        """EVERY transfer call must carry an idempotency key to
        execute. A missing or empty key is refused BEFORE any
        posting or HTTP, and nothing is recorded."""
        if not isinstance(master_key, str) or not master_key.strip():
            raise Refusal("invalid_idempotency_key",
                          "Master Ledger transfer calls require a "
                          "non-empty idempotency key; nothing was "
                          "posted or executed")

    # -- reads (no transfer executed, no key required) ----------------
    def details(self):
        """The representative's identity view: the external
        account it stands in for, its chart identity, and a status
        derived from the existing ledger gate."""
        acct = ACCOUNTS[REPRESENTATIVE_ACCOUNT]
        return {
            "account": REPRESENTATIVE_ACCOUNT,
            "name": acct.name,
            "label": REPRESENTATIVE_LABEL,
            "currency": REPRESENTATIVE_CURRENCY,
            "status": "active" if self.cfg.ledger_enabled
                      else "disabled"}

    def balance_cents(self):
        """The representative's SETTLED balance: the settled pool
        balance derived from the journal -- the balance a push may
        draw on, identical to the number the orchestrator's
        settled-push discipline enforces."""
        return self.ledger.balance("blaze_pool")

    def balances(self):
        """Settled and total balances of the representative.
        Total is the representative account's own derived balance
        (all postings booked to money_account, net); settled is
        balance_cents()."""
        return {
            "settled_cents": self.balance_cents(),
            "total_cents": self.ledger.balance(REPRESENTATIVE_ACCOUNT)}

    def history(self):
        """The representative's transaction list: the GL
        per-account ledger rows (journal order, running balance)
        for money_account, all time."""
        return GeneralLedger(self.ledger).account_ledger(
            REPRESENTATIVE_ACCOUNT)["rows"]

    def statement(self, period=None):
        """The representative's statement: the GL per-account
        ledger view for money_account (one accounting period, or
        all time when period is None). This view IS the account
        statement -- derived from postings, never stored."""
        return GeneralLedger(self.ledger).account_ledger(
            REPRESENTATIVE_ACCOUNT, period)

    # -- transfers (an idempotency key is required to execute) --------
    def credit_settled(self, *, amount_cents, master_key, evidence):
        """Credit the representative: a settled arrival booked TO
        money_account through the existing mirror replenishment
        posting (Dr blaze_pool / Cr money_account), against settled
        evidence, idempotent per master key."""
        self._require_key(master_key)
        return self.ledger.record_mirror_replenishment(
            amount_cents=amount_cents, master_key=master_key,
            evidence=evidence)

    def debit_for_push(self, *, amount_cents, master_key, rail="",
                       fee_cents=0):
        """Debit for a push: the orchestrator's settled-push
        posting (Dr rail_settlement / Cr blaze_pool net of fee,
        Cr fees) against the settled balance, idempotent per
        master key. A debit beyond the settled balance is refused
        with the settled-push path's own typed error
        ("insufficient_settled_balance") before anything posts.
        This posts the debit; executing the rail leg itself is
        transfer() / the orchestrator's work."""
        self._require_key(master_key)
        if not isinstance(amount_cents, int) \
                or isinstance(amount_cents, bool) or amount_cents <= 0:
            raise Refusal("invalid_amount",
                          "amount_cents must be a positive integer")
        if not isinstance(fee_cents, int) \
                or isinstance(fee_cents, bool) \
                or fee_cents < 0 or fee_cents >= amount_cents:
            raise Refusal("invalid_amount",
                          "fee_cents must be an integer in [0, amount)")
        settled = self.balance_cents()
        if amount_cents > settled:
            raise Refusal("insufficient_settled_balance",
                          f"Debit of {amount_cents} exceeds the "
                          f"settled balance ({settled}); nothing "
                          f"is posted")
        postings = [{"account": "rail_settlement",
                     "subaccount": rail or None,
                     "debit_cents": amount_cents, "credit_cents": 0},
                    {"account": "blaze_pool",
                     "debit_cents": 0,
                     "credit_cents": amount_cents - fee_cents}]
        if fee_cents:
            postings.append({"account": "fees",
                             "debit_cents": 0,
                             "credit_cents": fee_cents})
        return self.ledger.post(
            master_key=master_key, posting_type="pushed",
            memo="push-only payout to Chase ••9804 "
                 "from the settled pool balance",
            postings=postings)

    def transfer(self, *, amount_cents, master_key, rail):
        """Execute the push: ONE transfer to Chase ••9804 through
        the existing orchestrator (and through it the push router
        / injected rail), against the representative's settled
        balance. Keyed, per Meg's rule: no key, no execution --
        refused before any posting or HTTP. A replay with the same
        key returns the orchestrator's original record and never
        executes twice; the orchestrator's own gates and
        settled-balance discipline apply unchanged."""
        self._require_key(master_key)
        if self.orchestrator is None:
            raise Refusal("rail_not_configured",
                          "No orchestrator wired into the Master "
                          "Ledger; transfer cannot execute", 500)
        return self.orchestrator.execute_settled_push(
            master_key=master_key, amount_cents=amount_cents,
            rail=rail)
