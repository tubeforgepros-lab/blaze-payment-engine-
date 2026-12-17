# Wise payout: default-off rail + sandbox proof client

`payer_injector.py` gains a third rail, `wise_payout`, and
`wise_payout_sandbox.py` is a separate sandbox-only proof client for
it. Nothing is pushed, deployed, enabled or funded by this slice. No
Wise, Mercury or Plaid network call was made implementing or testing
it (mock transport plus a socket guard), every gate is false by
default, the $1 aggregate payer/Mercury caps are unchanged, and
`worker_aggregator.py` neither imports the sandbox client nor passes
the payer any Wise client: the production stage stays client-less and
blocks as `wise_client_missing`. Aggregator stage order is unchanged;
Wise lives inside the existing payer stage.

## Evidence this was built from

- The deployed TubeForge-Banker-Engine Wise code (main `03d85b1`) was
  evidence only and was **not** transplanted. Its flaws: it ignored a
  funding `REJECTED`, marked transfers settled immediately, used a
  non-UUID `customerTransactionId`, retried with fresh quotes, drew on
  a fictional $200k pool, and had no balance, status or SCA handling.
- Official Wise behaviour honored here: a business account with a
  personal API token; API balance funding only in some countries
  (including the US); quote -> transfer requirements -> transfer ->
  fund from `BALANCE`; `customerTransactionId` must be a UUID and is
  the idempotency key; funding status is `CREATED` / `COMPLETED` /
  `REJECTED`; SCA can answer 403 with `x-2fa-approval`; transfer
  statuses include `incoming_payment_waiting`, `processing`,
  `funds_converted`, `outgoing_payment_sent` (which is **not**
  beneficiary settlement), `bounced_back`, `cancelled` and
  `funds_refunded`; sandbox base `https://api.wise-sandbox.com/2026Q4`,
  production `https://api.wise.com/2026Q4`; and same-currency fees may
  exceed $1.
- The existing payer interface: migration 17 stores `rail` as TEXT, so
  this USD-only slice needs no migration. The former else-branches
  that treated an unknown rail as ACH are now explicit per-rail
  dispatch; a foreign rail is `unknown_rail` in the payer and a
  blocking `payer_unknown_rail` reconciliation finding.

## The rail (`payer_injector.py`)

- **Authorization binding.** Immutable, consent-confirmed, expiring,
  `operator_record` or `signed_record` only (never a Plaid Link): one
  enrolled Mercury source account, hashed wise-profile and
  wise-recipient refs (migration 17 enrollment/account columns), a
  token secret-store **name** only, USD only, a maximum in cents. No
  raw Wise ID or token value is stored, logged or returned.
- **Amount.** `amount_cents` is the **total source debit including
  Wise's fee**. The quote is taken before any reserve, because a quote
  moves no money, and must match exactly: total = `amount_cents`,
  fee + target = total, target > 0. A declined, unknown or inexact
  quote — including a same-currency fee that eats the $1 cap — blocks
  with the payout untouched. Raising a cap to fit a fee is a separate
  explicit owner decision, never code's.
- **Money it may push.** Only settled Injector-held funds in the named
  enrolled source, rechecked under the lock in the same atomic reserve
  as ACH (`QUEUED` + ACTIVE hold + negative
  `MERCURY_PAYER_WISE_QUEUED` ledger entry), plus the real Mercury
  `availableBalance` check; unknown fails closed. QUEUED resume
  reuses its intact hold. At most one new payer action per cycle,
  oldest first, under the aggregator's single lock and same-cycle
  reconciliation/Injector evidence.
- **Outcomes.** Create-plus-fund is one collapsed client write after
  `SUBMITTING`. A create response never settles. Definite rejection
  fails and releases the hold. SCA/approval-required and every
  ambiguous or malformed outcome are `UNKNOWN` with the hold spent —
  never success, never blindly resent, polled or requeued, and never
  retried behind a fresh quote. `resolve_ambiguous` is the human
  drill, gates off, with no requeue resolution. Polls are bounded
  reads, never backwards, exact amount and transfer identity
  required. Returns block with the hold spent until
  `acknowledge_return(confirm=true)`; the hold releases then only
  when the Mercury return-leg ID is known.
- **Caps and accounting.** Wise reservations count in the daily payer
  total and in the Mercury daily total alongside ACH, so the $1
  aggregate caps are shared across rails. Pool reconciliation requires
  a transfer ref for submitted/settled Wise payouts, and liveliness
  reports the Wise gates. `status()` is per-rail and
  `live_client_wired` stays false everywhere.
- **Gates, all false by default:** `PAYER_INJECTOR_ENABLED`,
  `PAYER_WISE_ENABLED`, `PAYER_WISE_APPROVED`, plus
  `MERCURY_TRANSFERS_ENABLED`. Caps `PAYER_INJECTOR_MAX_CENTS=100` and
  `PAYER_INJECTOR_DAILY_MAX_CENTS=100`, on top of the Mercury caps.

## Funding-model honesty (the live blocker)

Wise funds a transfer from a **Wise balance**. The payer's Mercury
hold is only an accounting constraint proving settled Injector-held
money exists in Mercury; it does not put a dollar into Wise, and the
sandbox client deliberately offers no balance call to improvise one.
Before any live wiring, all of the following must be designed,
reviewed and explicitly approved:

1. How the Wise USD balance is topped up from Mercury (rail, timing,
   who initiates it), and how that top-up leg is recorded so the
   Injector neither double-credits it nor reads it as new money.
2. Wise-balance reconciliation: balance before/after each payout,
   fees, refunds (`funds_refunded`) landing back in the Wise balance
   rather than Mercury, and what a Mercury return-leg ID even means
   for a Wise return until money is swept back.
3. Beneficiary-side settlement proof. Wise's `outgoing_payment_sent`
   is not receipt, so this slice's client never says "settled"; a
   payout stays `SUBMITTED` until some approved evidence source says
   otherwise.
4. SCA operations: who holds the second factor, how a 403
   `x-2fa-approval` challenge is approved by a human, and how the
   resulting `UNKNOWN` is resolved with transfer evidence. Code never
   approves its own challenge and never retries one.
5. Account requirements in fact, not assumption: a Wise **business**
   account eligible for API balance funding in the US, a personal API
   token in the secret store (named per authorization, never in this
   repo), a real recipient, and transfer-requirements fields (purpose,
   source of funds, ...) answered by the operator — the client refuses
   unclean requirements rather than improvising answers.

The client-less default enforces all of this: with no client wired,
the rail can only block.

## The sandbox client (`wise_payout_sandbox.py`)

Hard-coded `https://api.wise-sandbox.com/2026Q4`, no base-URL or
environment parameter, non-sandbox `WISE_ENV` refused, and
`WISE_PAYOUT_SANDBOX_CLIENT_ENABLED=false` by default. Injectable
transport; raw profile/recipient IDs exist only in
`WISE_SANDBOX_PROFILE_ID` / `WISE_SANDBOX_RECIPIENT_ID` on the host
and must hash-match the authorization refs; the token is resolved per
call from the authorization's secret-store name. Errors carry a label
and HTTP code only — never a path (paths contain raw IDs), body or
token.

- `authorize`: quote with the `BALANCE` payment option, disabled
  check, Decimal-only fee/total/target (floats refused, whole cents
  required), rate 1, USD/USD, unexpired, exact total debit.
- `create_transfer`: clean transfer requirements, then create under a
  deterministic UUIDv5 `customerTransactionId` derived from the payer
  action key, then fund from `BALANCE`. Funding `COMPLETED` is the
  only success; `REJECTED` is definite; `CREATED`, timeout, 429, 5xx,
  409 or malformed is unknown; 403 on a write is approval-required.
  No write is ever retried by the client: an in-process replay returns
  the cached result with zero writes, and a restart replay reuses the
  same UUID so Wise's idempotency names the same transfer.
- `get_transfer`: evidence only. `incoming_payment_waiting`,
  `processing`, `funds_converted`, `outgoing_payment_sent`,
  `bounced_back` and `cancelled` are all "pending" — a cancellation
  after completed funding is not definite failure until the money is
  proven back, so only `funds_refunded` is "returned". A restart
  re-finds a transfer by a bounded list scan matched on the hashed
  ref, never by guessing.

Caveat: exact 2026Q4 path and field spellings (quote expiry field,
`sourceValue`, payment-option shape, list pagination) are implemented
from the official sequence above but have never been exercised against
Wise. Mocks prove our state machine, not Wise; the proof below is what
confirms or corrects them.

## Sandbox proof steps (not yet run)

1. Meg creates/uses a Wise sandbox business profile and recipient and
   enters the sandbox token and IDs securely on the host under the
   env names in `.env.example`; nothing is pasted into chat or this
   repo. Sandbox balance funded with sandbox dummy money only.
2. In a throwaway process with a disposable database, inject
   `SandboxWisePayoutClient` into the payer directly (never through
   the aggregator), gates named explicitly for the proof, caps still
   $1 — and first check the quote: if the same-currency fee eats the
   $1, the correct result is a refusal, and any cap change for the
   proof is Meg's explicit, sandbox-only decision.
3. Prove, in order: exact quote fields/expiry; clean requirements;
   create + `COMPLETED` funding; replay of the same payout writing
   nothing new (same UUID, one transfer); status walk to
   `outgoing_payment_sent` staying `SUBMITTED`; a refunded/bounced
   sandbox transfer blocking as a return; and, if sandbox can force
   them, funding `REJECTED` and an SCA 403 landing in blocking
   `UNKNOWN`.
4. Record any path/field corrections the real responses require, with
   tests, before discussing a live client at all. Live wiring then
   still needs the funding model above and Meg's explicit approval
   naming the exact enable step, account refs, amount and cap change,
   if any.

## Live wiring (default off, not enabled)

`wise_payout_live.py` is production-capable only when
`PAYER_WISE_LIVE_ENABLED`, `PAYER_WISE_ENABLED` and
`PAYER_WISE_APPROVED` are all true (all false by default), plus the
payer/Mercury/aggregator gates, $1 caps, settled held funds and one
action per cycle. The aggregator factory returns no client otherwise.
Before quote and again before create+fund it must prove from Wise a
US BUSINESS profile and one STANDARD non-invested USD balance covering
the total debit including fee. Official docs support API balance
funding for US business accounts, but personal-token balance-list
access is unverified: unavailable/malformed evidence fails closed.
A Mercury hold never funds Wise. Top-up is a separate operator-settled
Mercury-to-Wise transfer; `reconcile_topup_evidence` binds exact
settled debit/credit refs and credits nothing, and the live Wise
balance read remains spending authority. Refunds land in Wise and
block in the payer until acknowledged; sweeping back to Mercury is a
separate operator transfer, never assumed. UUID idempotency, clean
requirements/recipient binding, SCA blocking UNKNOWN, COMPLETED-only
funding, bounded polling and poll-only webhook evidence (no receiver
or signature verification in this slice, never settlement) apply.

Go-live inputs Meg must confirm explicitly: US Wise business account
and token entered securely on host, real sandbox proof including
balance-list access and exact fields, funded Wise USD balance and
top-up evidence, exact recipient, amount and any cap change, SCA
holder/operations, deployment target and exact cost, webhook receiver
decision, and the exact enable step. None was done implementing this.
