# Payer injector: default-off outbound authority

`payer_injector.py` is Blaze's "push fiat" stage: one stage under the
worker aggregator's single lock, with no HTTP endpoint, scheduler or
live client of its own. Order per cycle:

```
plaid_auth_funding -> reconciliation -> injector -> payer_injector
  -> automation -> transfer_worker
```

Nothing here is deployed, enabled or funded. Every gate is false by
default, caps default to $1, and enabling anything needs Meg's separate
explicit approval naming the exact step.

## What it may push

Only money the Injector already credited as **settled and held in one
named enrolled Mercury account** (`injector.available_cents(source)`).
Pending deposits, manual/simulated seeds and another account's balance
never fund a payout. The ACH rail additionally checks the real Mercury
`availableBalance` before any write; unknown fails closed.

Every payout needs, first, an immutable authorization (revocation is
the only change): confirmed consent, one rail, enrolled source (plus
enrolled destination internally, or hashed ACH enrollment/item/account
refs and a token secret-store **name**), a maximum in cents and an
expiry. `create_payout` is `confirm=true`, idempotent by payout ID
(a different request under the same ID conflicts), and local `CREATED`
only — no hold, ledger entry or provider call. Direction is hard-coded
by the rail, never caller- or env-selectable. No bank number or token
value is stored, logged or returned; public output is hashed refs only
(migration 17: `payer_authorizations`, `payer_payouts`).

## Rails

- **Mercury internal** (`mercury_internal`): queues exactly one existing
  job through `mercury.create_job` under a deterministic key (job + hold
  + negative ledger entry). A crash after the job is recovered by that
  key, never queued twice. The transfer worker still sends it under its
  own checks; only the aggregator's exact validated scope (pool rule
  **or** payer keys, one job total) may claim a payer-owned job — the
  direct worker excludes them. Raw keys never leave the aggregator
  summary or audit.
- **ACH credit** (`ach_credit`): injectable approved-originator client
  only — no HTTP client, NACHA file or live wiring in this repo, so in
  practice it blocks as `originator_missing` and sends nothing.
  Credit/ACH is hard-coded; Plaid Auth numbers are discarded except
  verification status; authorize must say approved before create, with
  deterministic `:authorize`/`:create` idempotency keys; a create
  response is never immediate settlement (submitted until a later poll
  proves settled). Reservation is atomic: `QUEUED` + ACTIVE
  `mercury_holds` hold + negative `MERCURY_PAYER_ACH_QUEUED` ledger
  entry, rechecking held funds under the lock.
- **Wise payout** (`wise_payout`): injectable Wise client only, USD to
  USD, hashed business-profile/recipient refs, operator/signed record
  only, and no client wired here or in the aggregator, so it blocks as
  `wise_client_missing`. `amount_cents` is the total source debit
  including the fee and the quote must match it exactly before any
  reserve; create-plus-fund never settles immediately, and
  SCA/approval-required is blocking `UNKNOWN`. The Mercury hold is an
  accounting constraint, not Wise-balance funding — that live funding
  model is undesigned. See `WISE_PAYOUT.md`.

Historical TubeForge banker Plaid code was deliberately not
transplanted (env-selectable direction, immediate settlement, no
UNKNOWN); only authorize -> approved -> create, integer cents and
deterministic idempotency were kept as concepts. No deployed direction
or linked account is assumed.

## Fail-closed cycle

Disabled (`PAYER_INJECTOR_ENABLED=false`) is skipped with no database
or provider touch. Enabled needs the aggregator's same-cycle
reconciliation report and Injector summary and rechecks `money_safety`
plus skipped/disabled/unconfigured/truncated/blocking Injector outcomes
itself. Blocked execution syncs only (mirrors internal jobs, polls
existing ACH reads, bounded and never backwards) and queues, reserves
and submits nothing. At most **one new payer action per cycle**, oldest
first. `SUBMITTING`/`UNKNOWN`, anomalies (amount/transfer/hold
mismatch) and unacknowledged returns block downstream automation and
the transfer worker, and pool reconciliation flags them too.

Definite provider rejection fails and releases the hold. Ambiguous or
malformed outcomes are `UNKNOWN` with the hold spent, never blindly
resent, polled or requeued: `resolve_ambiguous` is the human drill,
`confirm=true` with gates off, `not_executed`/`failed` or `executed`
with provider transfer evidence. Returns/reversals block with the hold
spent until `acknowledge_return(confirm=true)`; the ACH hold releases
then only when the Mercury return-leg ID is known (so the Injector
excludes that leg and the release is the one restoration — without it,
any Injector-credited return deposit is the restoration, never both).

Accounting: `injector.available_for_job` counts every non-job
ACTIVE/SPENT hold (movements, payer, strays), the Injector excludes
payer Mercury/return legs, and liveliness reports payer gates, caps and
SUBMITTING/UNKNOWN counts with no identifiers.

## Gates and caps (all off / $1 by default)

`PAYER_INJECTOR_ENABLED`, `PAYER_ACH_CREDIT_ENABLED`,
`PAYER_ACH_ORIGINATOR_APPROVED`, `PAYER_WISE_ENABLED`,
`PAYER_WISE_APPROVED`, plus `MERCURY_TRANSFERS_ENABLED` and,
for `ACH_ORIGINATOR_KIND=plaid_transfer`, `PLAID_TRANSFER_ENABLED`
(`ACH_ORIGINATOR_KIND`/`ACH_ORIGINATOR_REF` name the originator).
`PAYER_INJECTOR_MAX_CENTS=100`, `PAYER_INJECTOR_DAILY_MAX_CENTS=100`, on
top of the Mercury caps.

## Live blockers

1. No approved production ACH credit originator/client exists here
   (Plaid Transfer approval for credits, or a contracted originator),
   and no live client is wired; the aggregator passes none.
2. No real authorization, enrollment, secret-store token or funded
   settled-held balance has been established for this stage.
3. Mercury balances, gates and caps: transfers stay off, $1 caps stay,
   and the aggregator itself is off and undeployed as a schedule.
4. A reviewed live-client change must prove the provider's credit
   direction, idempotency replay, return/webhook evidence and Mercury
   leg IDs in that provider's own sandbox first — mocks here prove the
   state machine, not a provider.
5. For Wise additionally: a business account eligible for API balance
   funding, a designed Wise-balance top-up/reconciliation and Mercury
   accounting model, SCA operations, beneficiary settlement proof, and
   a real sandbox proof (`WISE_PAYOUT.md`).
6. Explicit owner approval naming the exact enable step, account refs,
   amount and cap change, if any.
