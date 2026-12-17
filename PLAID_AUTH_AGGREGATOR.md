# ACH aggregator: Plaid Auth/Balance + approved ACH originator (disabled)

Meg's hierarchy, implemented as orchestration only. Update: the
production-capable default-off Plaid debit client and the No Funding
Rule now exist as a reviewed slice -- see ACH_PULL.md. Every gate
below stays false, caps stay $1, and approval/config still gate go-live.

```
cron / systemd timer (one scheduler, disabled templates)
  -> ACH aggregator (worker_aggregator.py — top entry, one lock)
    -> Plaid Auth/Balance + ACH pull/settlement reconciliation
       (plaid_auth_funding.py — OFF, client-less, mocks only)
    -> pool reconciliation (blocking findings stop money)
    -> Injector pool seeding (sole credit authority) + scoped rules
    -> internal transfer worker
    -> one audit row; liveliness.py reads it afterwards
```

On top is not a cap bypass. Every gate, $1 default cap, idempotency
key, enrollment/real-balance check and reconciliation block is
enforced inside its owning stage exactly as if called directly. No
cap was raised or removed, nothing is enabled, deployed or scheduled,
and no stage may be cronned independently beside this cycle.

## The boundary: Auth is not money movement

Plaid **Auth** verifies/links an external bank account and can
provide ACH details to an approved originator. Plaid **Balance**
reads a balance. Neither moves money, holds money, or proves money
will still be there. **ACH is the only pull rail in this slice**, and
the only thing that can originate an ACH debit is an approved ACH
originator: Plaid Transfer after Plaid approves it for this team, or
a contracted ACH originator bank/processor.

No such approved production client exists in this repo:

- `plaid_readonly.py` — masked accounts/balance eyes only, off by
  default, deliberately no Auth numbers and no Transfer.
- `tasks.py` / `reconciliation.py` — sandbox-only Plaid Transfer
  credits to one test destination, refused outside `PLAID_ENV=sandbox`;
  production startup refuses the legacy Plaid secrets outright.
- `movements.py` — Mercury external rails, every gate false; Mercury
  has no external-bank ACH-debit pull in this codebase.

So `plaid_auth_funding.py` is the default-off adapter interface and
state machine, with **no HTTP client and no NACHA file generation**.
A live client can only be injected by a later, separately approved
change. Enabled in env but unwired, the stage returns
`blocked`/`originator_missing`, seeds nothing, and blocks the
aggregator's money stages (the read/credit sync still runs).

## Sequence and state machine

1. **Link enrollment** (outside this module, not built): the account
   holder links the external bank in Plaid Link. Blaze keeps only
   opaque enrollment/item/account references (hashed before storage)
   and a secret-store **name** for the access token
   (`PLAID_AUTH_FUNDING_TOKEN_SECRET_REF`; the adapter refuses
   anything that is not a name and never reads the value).
2. **User ACH authorization record** (`record_ach_authorization`):
   confirmed consent, method, authorized cap, ACTIVE/REVOKED, hashed
   refs only. No active record for this enrollment, or amount above
   what the user authorized: no ACH. Revocation stops future debits.
3. **Auth + Balance recheck** through the injectable client. Only
   verification status and enough/not_enough/unknown are kept. An
   Auth numbers response is discarded: routing/account numbers and
   access tokens are never stored, logged or returned. Verified +
   enough is information, not money, and seeds nothing.
4. **ACH origination**: $1 default per-event and daily caps
   (`PLAID_AUTH_FUNDING_MAX_CENTS=100`,
   `PLAID_AUTH_FUNDING_DAILY_MAX_CENTS=100`), then the approved
   originator authorizes and creates the debit with this module's
   event reference as the provider idempotency key. Bank numbers, if
   an approved originator needs them, move Plaid -> originator inside
   that client boundary; they never pass through or rest here. An
   ambiguous originator call stays `AUTHORIZATION_REQUIRED` and
   blocks — never a blind second debit.
5. **Poll / webhook reconciliation**, idempotent by event and webhook
   reference, never backwards, amount-checked:
   `AUTHORIZATION_REQUIRED -> PENDING -> POSTED -> SETTLED`, or
   `FAILED`, or `RETURNED`. Bounded poll (20/cycle) covers pending,
   posted, settled and linked events, because a settled ACH can
   still be returned. Webhooks must be signature-verified by a future
   receiver before `record_webhook` accepts them; no HTTP route
   exists. Unknown status or amount mismatch is an anomaly and blocks.
6. **Pool seeding is Injector-only.** Pending and posted-to-the-ACH-
   network are not settled money. Even settled originator evidence
   credits nothing here: this module writes no ledger entry and no
   Injector row, so there is no second credit authority. When the
   real deposit posts at Mercury, the existing Injector seeds the
   pool exactly once by Mercury transaction ID; the adapter then
   links its settled event to that CREDITED deposit by hashed
   reference and exact amount (`LINKED_TO_INJECTOR`), never by amount
   alone. Rules and the transfer worker then run under every existing
   gate and cap, to the Mercury destination.
7. **Returns/NSF**: returned/reversed/NSF (`R01` etc., code only)
   never seeds, is never compensated here, and blocks the money
   stages until a human acknowledges it with `confirm=true` after
   review. If Mercury reverses a credited deposit, the Injector's own
   compensating reversal entry is the compensation.

Gates, all false by default: `PLAID_AUTH_FUNDING_ENABLED`,
`PLAID_TRANSFER_ENABLED` (also required when
`ACH_ORIGINATOR_KIND=plaid_transfer`), `ACH_ORIGINATOR_APPROVED`.
Disabled, the stage is a skipped no-op: no provider call, no database
touch. Aggregator reports carry counts/gates/reason codes only.

## Exact provider approval/config still needed

None of this is in place, and none of it can be coded around:

1. **An approved ACH originator, one of:**
   - **Plaid Transfer**: Plaid production access for this team plus
     explicit Transfer (ACH debit) approval, the underwriting/KYC and
     settlement-account setup Plaid requires, and Plaid's written
     confirmation of how debited funds settle/sweep to Meg's Mercury
     account (do not assume a Mercury account can be the settlement
     account), approved ACH class, limits, return/NSF terms and fees; or
   - **A contracted ACH originator bank/processor**: origination
     agreement, approved ACH class and debit limits, settlement
     account arrangement that lands funds in Mercury, return/NSF and
     reversal handling, and its API (no self-generated NACHA files
     for unapproved origination, ever).
2. **Plaid products on the production team**: Link, Auth and Balance
   enabled for the use case, with the account holder's Link consent
   and a recorded user ACH debit authorization (language/retention
   as the originator and Nacha rules require — the originator's
   requirements govern, not this repo).
3. **A reviewed live client change**: encrypted/secret-store token
   handling behind the token reference (never plaintext in the
   database, logs or env files in git), provider idempotency proven
   for the event reference, webhook endpoint with signature
   verification plus poll fallback, and sandbox-to-production review.
   Production startup currently refuses legacy Plaid secret names;
   that refusal must be revisited deliberately, not weakened quietly.
4. **Meg's separate explicit approvals**, each named: wiring the live
   client, turning on `PLAID_AUTH_FUNDING_ENABLED` /
   `PLAID_TRANSFER_ENABLED` / `ACH_ORIGINATOR_APPROVED`, any cap above
   $1, scheduling the aggregator, and enabling automation/rules/
   transfers. One approval does not imply the others.

Until then the honest state is: ACH aggregator on top, ACH stage
disabled and client-less, money pushed into Mercury by a bank or
payer, Injector the only seeder.
