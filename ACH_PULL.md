# ACH pull: live Plaid debit + the No Funding Rule (default off)

Production-capable, mock-tested, nothing enabled, deployed or called.
`plaid_transfer_live.py` is the aggregator's first-stage client and
`no_funding_rule.py` is its optional automatic request source; the
adapter and state machine stay `plaid_auth_funding.py`
(PLAID_AUTH_AGGREGATOR.md), the approval packet stays
PLAID_TRANSFER_APPROVAL.md.

```
aggregator cycle (one lock)
  -> request source, at most one:
       No Funding Rule (default off) OR operator one-shot env
  -> Plaid Auth/Balance recheck -> ACH debit (Plaid Transfer)
  -> bounded poll: pending -> posted -> settled (Plaid Ledger)
  -> operator sweep Ledger -> Mercury, OUTSIDE this code
  -> Injector credits the settled Mercury deposit once (sole seeder)
  -> reconcile_sweep_evidence links exact amount + hashed txn ref
  -> pool reconciliation -> payer / rules / worker, existing gates
```

## Live client boundary

- Hard-coded `https://production.plaid.com`, ACH **debit only**, no
  credit/RTP/wire/Ledger-withdrawal method, no direction or base-URL
  parameter. Constructed only when `PLAID_TRANSFER_LIVE_ENABLED`,
  `PLAID_AUTH_FUNDING_ENABLED`, `PLAID_TRANSFER_ENABLED` and
  `ACH_ORIGINATOR_APPROVED` are all true, `PLAID_ENV=production`, the
  originator kind is `plaid_transfer`, host client/account/legal-name
  names exist, and `PLAID_TRANSFER_LIVE_DEBIT_ACH_CLASS` is an explicit
  approved SEC class (`ccd`/`ppd`/`tel`/`web`, no default).
  `client_if_enabled()` is `None` otherwise.
- Auth numbers discarded beyond verification status; Balance
  normalized to USD cents; hashed account ref must name the configured
  account; access token resolved per call from the secret-store NAME
  and must be `access-production-`. Legacy Plaid secret names stay
  refused by production startup; live names are separate.
- Authorization first with the adapter's deterministic key (<=50
  chars); create only from an authorization this process saw approved
  for the exact amount, `authorization_id` as Plaid's create
  idempotency identifier; one write attempt, no retries here. Definite
  4xx = rejected; timeout/network/409/429/5xx/malformed = UNKNOWN,
  the cycle blocks, and automation never resends or replaces it (a
  human drill with the same keys). Bounded event-sync poll (20x500).
- Consent record, $1 default per-event/daily caps, return blocking and
  idempotency are the adapter's, unchanged. No new HTTP endpoint; the
  existing server rate limiter is untouched. Docker/Render templates
  carry every gate false, $1 caps and `sync: false` host names;
  liveliness reports the gates and caps read-only.

## Plaid Ledger is not Mercury

A settled (or funds-available) debit is **Plaid Ledger evidence
only**. The client returns no Mercury transaction ID, the adapter
seeds and credits nothing, and settled-but-unlinked money is not in
the Injector pool, so it cannot fund the payer, a rule or a transfer.
No Ledger withdrawal API is verified in the approval packet, so no
method initiates a sweep: the operator sweeps Ledger -> business
checking outside this code (after funds are available, and only if
Plaid accepts the Mercury account in writing), the existing Injector
credits the real settled Mercury deposit once by transaction ID, and
`plaid_auth_funding.reconcile_sweep_evidence(event_id,
mercury_transaction_id, amount_cents=...)` links the settled event to
that CREDITED deposit by hashed reference and exact amount only. Not
credited yet = blocked/unlinked; the ordinary cycle links it if and
when the Injector credits that exact transaction.

## Request sources: explicit, never invented

**Operator one-shot.** `PLAID_ACH_PULL_EVENT_ID`,
`PLAID_ACH_PULL_AMOUNT_CENTS` and
`PLAID_ACH_PULL_ACH_AUTHORIZATION_ID` all set on the host name one
debit; partial/malformed blocks, replay of the same env is the same
debit, and an UNKNOWN event is not resent. None set = poll only.

**The No Funding Rule** (`NO_FUNDING_RULE_ENABLED=false`). No settled
funding for an authorized target, the aggregator itself initiates
exactly one ACH pull, then waits:

1. Settled funding is `injector.pool_balance()` available cents only:
   credited Mercury deposits + settled internal credits - outflows,
   reserved and spent holds. Manual/simulated seeds, pending deposits
   and unlinked Ledger money never count. Read unavailable or no
   enrolled account = blocked, never guessed as $0.
2. Pool >= `NO_FUNDING_RULE_TARGET_CENTS` (explicit, no default
   amount): no pull. Short: exact shortfall, capped by the $1 adapter
   caps, under the recorded consent named by
   `NO_FUNDING_RULE_ACH_AUTHORIZATION_ID`.
3. Any AUTHORIZATION_REQUIRED/UNKNOWN, PENDING, POSTED,
   settled-unlinked or blocking RETURNED event: no new pull. Linked,
   failed or acknowledged-returned starts
   `NO_FUNDING_RULE_COOLDOWN_SECONDS` (default 86400) of cooldown.
4. Event ID is deterministic (rule + target + cooldown window), so
   replay inside a window is the same debit at the adapter and at
   Plaid. Rule and one-shot configured together = blocked conflict.

Hysteresis in one line: pull once when short, wait for settlement,
sweep and Injector credit, cool down, and only then look again.

## Exact go-live inputs (none in place, each separately approved)

1. Plaid production team + Transfer ACH-debit approval for the actual
   classified use case, Link/Auth/Balance, underwriting/KYC, Ledger
   terms, hold/funds-available timing, limits, return/NSF fees, and
   Plaid's written answer on whether Meg's Mercury account can be the
   sweep account (PLAID_TRANSFER_APPROVAL.md).
2. Real Sandbox proof first (credentials entered securely on the
   host), then production host env values only: live client id/secret,
   account ID, legal name, approved SEC class, enrollment/item/account
   refs (account ref naming the same account), originator ref, and the
   token secret-store name holding an `access-production-` token.
3. The account holder's Link enrollment and a recorded Nacha-compliant
   user ACH authorization (consent, cap, revocation) whose ID the
   one-shot or rule env names.
4. Meg's exact choices, each named: one-shot event/amount or rule
   target/cooldown, any cap above $1, turning on the four live gates
   (and the rule gate), deployment/scheduling and cost, and the sweep
   procedure. One approval does not imply the others.

Until then: gates false, $1 caps, mock transport and socket guard in
tests, zero provider calls, zero money.
