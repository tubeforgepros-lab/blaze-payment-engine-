# Plaid Transfer approval packet + sandbox proof (nothing submitted)

Status: preparation only. No application, email, signup or Plaid call
has been made for Meg, no gate is on, caps stay $1, and the production
aggregator stays client-less. `plaid_transfer_sandbox.py` is an
adapter-compatible, sandbox-host-only proof client tested with a mock
transport. Real Sandbox proof still needs Meg's sandbox credentials
entered securely on the host (never in chat, git or this file).

Official sources checked 2026-12-16:
- https://plaid.com/docs/api/products/transfer/initiating-transfers/
- https://plaid.com/docs/api/products/transfer/reading-transfers/
- https://plaid.com/docs/transfer/application/
- https://plaid.com/docs/transfer/flow-of-funds/
- https://plaid.com/docs/transfer/reconciling-transfers/
- https://support.plaid.com/hc/en-us/articles/32881513531671-What-are-my-obligations-as-an-ACH-originator

## Architecture correction Plaid must confirm first

Under Plaid Ledger, an ACH **debit settles into the Plaid Ledger**
(pending, then `funds_available` after a hold, typically 2-5 business
days after settlement), and an ACH **credit is paid from the Ledger's
available balance**. It is not a direct external-bank -> Mercury or
Mercury -> external-bank rail. Blaze therefore still needs, after
approval and as its own reviewed slice:

1. Ledger -> business checking withdrawal/sweep evidence before the
   Injector can seed from a real settled Mercury deposit (the current
   adapter correctly seeds nothing on Plaid evidence alone).
2. Business checking -> Ledger funding evidence before a payer credit
   can rely on settled-held Mercury money (the current Mercury hold
   alone does not fund the Ledger).
3. Whether Meg's Mercury account is an accepted business checking /
   sweep account at all, in writing. Do not assume it.

## Exact products and use case to request

- [ ] Plaid Production access for the correct team (or confirm the
      existing production team and request Transfer from Products).
- [ ] **Transfer**: ACH debit **and** ACH credit, Plaid Ledger.
- [ ] **Link** (account linking / update mode), **Auth** (account
      verification), **Balance** (pre-debit balance check). Ask whether
      Signal/ruleset evaluation is bundled or separately billed.
- [ ] Webhooks: `TRANSFER_EVENTS_UPDATE`, plus event-sync polling.
- [ ] Not requested now: RTP/FedNow, wire, RfP, recurring transfers,
      Guaranteed Payments. Each needs its own approval and state slice.
- [ ] **Classification question, answer honestly:** Originator (Meg's
      business is a party to and main beneficiary of every transfer)
      or Platform (software facilitating transfers for other
      businesses/customers, beta)? Blaze/escrow software for third
      parties may be a Platform. Plaid must classify the actual use
      case; do not apply as an Originator if funds belong to others.
- [ ] Use case in Meg's words: who is debited, who is credited, why,
      whose money it is, consumer vs business accounts, one-time vs
      recurring, refunds, escrow/milestone role if any, states served.
- [ ] ACH SEC classes per direction: credits `ccd`/`ppd`; debits
      `ccd`/`ppd`/`tel`/`web`. Consumer internet debit is normally
      `web`, business `ccd`; Plaid/Nacha requirements govern.
- [ ] Limits requested: per-transfer, daily, monthly, separately for
      debit and credit; average/maximum size and projected volume.
      Note Plaid's documented limited production testing limits and
      Custom-plan/12-month contract requirement; get pricing in writing.
- [ ] Hold times, funds-available timing, Ledger deposit/withdrawal
      methods and cutoffs, reserve requirements, negative-balance and
      return clawback terms, fees for returns/NSF/reversals.

## Documents and information Meg must provide herself

Never put these values in this repo or chat; Plaid Dashboard only.

- [ ] Legal entity name, entity type, EIN/tax ID, legal address,
      industry, website, business description, time in operation.
- [ ] Control person identity details; beneficial owners at 25%+
      (name, address, DOB, SSN/ITIN, ownership) if Plaid asks.
- [ ] Supplemental ID/address/EIN/DOB documents if primary validation
      fails; enhanced due diligence materials if the industry is
      restricted (licensing, compliance policies, financials, terms,
      complaint policy, audit records as requested).
- [ ] Business bank account ownership evidence (Plaid onboarding
      material has asked for bank statements matching the legal entity).
- [ ] ACH processing history and projections; prior originator,
      return rates, termination history if any.
- [ ] Customer verification, fraud monitoring, authorization capture
      and retention, dispute/return handling, security procedures.
- [ ] Terms, privacy policy, customer-facing authorization screens.

## Authorization, returns and security checklist

- [ ] Nacha-compliant authorization language reviewed for the exact
      SEC class: who, account identified, amount or range, timing,
      frequency, ACH clarity, revocation/stop-payment instructions,
      copy to receiver, retention. This repo records consent evidence;
      it does not supply legal language.
- [ ] Identity/account-owner authentication before debit or credit;
      Auth verification status is not identity proof by itself.
- [ ] Return-rate monitoring and thresholds, R01/R09 retry limits
      (Plaid: retry description rules, limited retries), unauthorized
      returns, reversals, NSF, late returns up to 60 days for some
      consumer debits. Blaze blocks unacknowledged returns already.
- [ ] Webhook signature verification (Plaid JWT), replay dedupe,
      event-sync fallback, no money action from an unverified webhook.
- [ ] Secret store for client secret/access tokens, rotation, least
      privilege, no bank numbers/tokens in DB/logs, opaque refs only.
- [ ] Idempotency: authorization key life is 48 hours and an
      authorization expires after one hour by default; a stale UNKNOWN
      is a human drill, never a fresh key by automation.
- [ ] Reconciliation: Plaid Ledger, transfer events, Mercury legs and
      Blaze holds must agree before caps move above $1.

## Sandbox proof steps (after credentials are on the host)

Env NAMES only (values entered securely by Meg on the host):
`PLAID_TRANSFER_SANDBOX_CLIENT_ENABLED`, `PLAID_TRANSFER_SANDBOX_CLIENT_ID`,
`PLAID_TRANSFER_SANDBOX_SECRET`, `PLAID_TRANSFER_SANDBOX_ACCOUNT_ID`,
`PLAID_TRANSFER_SANDBOX_LEGAL_NAME`,
`PLAID_TRANSFER_SANDBOX_DEBIT_ACH_CLASS`,
`PLAID_TRANSFER_SANDBOX_CREDIT_ACH_CLASS`, and the token name named by
the adapter's `token_secret_ref` (an `access-sandbox-` token).

1. Auth verified + Balance enough, numbers discarded.
2. Debit $1: authorize approved, create pending, replay same keys ->
   same authorization/transfer, event sync to posted/settled/
   funds_available as Sandbox allows. Pending seeds nothing.
3. Credit $1: same, separately; create response never settled.
4. Declined sandbox authorization (balance below amount / $0 risk).
5. Timeout/500 drill in mock only; in Sandbox, verify `/transfer/get`
   or event sync resolves an ambiguous create without a second key.
6. Simulated return if Sandbox supports it for the account; otherwise
   record that returns remain mock-proven only.
7. Record statuses/counts only, no tokens, account IDs or numbers.

## Draft message to Plaid (Meg's exact approval required; not sent)

> Subject: Transfer (ACH debit + credit) classification and approval
> for [legal entity]
>
> Hello Plaid team,
>
> I am [name, title] at [legal entity, website]. We are building
> [accurate one-paragraph use case: whose money moves, who is debited
> and credited, consumer/business, one-time/recurring, and any escrow
> or third-party role]. Please confirm whether Plaid classifies this
> as an Originator or a Platform use case before we apply.
>
> We would like to request Link, Auth, Balance and Transfer with ACH
> debits and credits through Plaid Ledger. Please confirm: the correct
> SEC classes; whether our Mercury business checking account can be
> the sweep/funding account; Ledger hold, deposit and withdrawal
> timing; per-transfer/daily/monthly limits; reserve, return, NSF and
> reversal terms; webhook and event-sync requirements; documents
> needed for underwriting; and Custom-plan pricing and contract terms.
>
> Our initial production test would be small-dollar and capped, with
> idempotent authorization, settled-funds-only ledger credit, UNKNOWN
> blocking and manual return review. Projected volume is [average,
> maximum, monthly debit and credit projections]. Our ACH history is
> [accurate history or none].
>
> Please tell us the exact application path and any restricted-industry
> or licensing questions we must answer. Thank you,
> [Meg's full name and contact details]

## What is proven vs not

Proven by mock tests: sandbox host/gate/token refusal, separate
debit/credit ACH shapes, Auth-number discard, deterministic keys and
replay against a Plaid-shaped mock, declined vs rejected vs unknown,
restart poll by event sync, pending/settled funding seeds nothing,
returned ACH blocks. Not proven: any real Plaid response, Sandbox
account/Ledger behaviour, Transfer approval, classification, SEC
class, Mercury sweep acceptance, limits, pricing, or live money.
