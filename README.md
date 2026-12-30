# 1 Push and Go — no prefunding, idempotency-key driven, end to end

One command does the whole operation. Meg never funds Mercury manually:
the system pulls her own authorized money itself by ACH, waits for
settlement evidence, then makes one direct push to her Chase ••9804.
A default-off background worker is the authoritative seeder (below);
no aggregator, pool or cron.

Defaults shipped: **all gates OFF** (`DIRECT_INJECTOR_ENABLED`,
`ACH_PULL_ENABLED`, `PUSH_ENABLED`, `WORKER_ENABLED`,
`SEEDER_ENABLED`, `LEDGER_ORCHESTRATION_ENABLED`,
`LEDGER_SWEEP_ENABLED`, `DWOLLA_ENABLED`, `DWOLLA_PULL_ENABLED`,
`STRADDLE_ENABLED`, `STRADDLE_PULL_ENABLED`,
`ASSIGNED_ACCOUNT_ENABLED`, `NACHA_ENABLED` all false), $1 (100 cents)
per-transfer and daily caps. Mock-tested only; no provider call,
deployment, enablement or money movement has happened with this build.

## The idempotency key, plainly

The key **identifies and controls one operation** and prevents
duplicates. The master `Idempotency-Key` derives two stable leg keys —
`pull` and `push` — each sent to its provider (Plaid
`idempotency_key`, Mercury body `idempotencyKey`). Replaying the same
key at any stage returns the original record: never a second debit,
never a second push. A different amount with the same key is refused.

The key **does not create bank money**. A real Chase credit is matched
by a real debit of Meg's authorized account. If that account is short,
the command is refused before any record or write (the same key works
later when the money is there); if the ACH pull returns, nothing is
pushed. That is how every real bank works — the injector removes the
manual prefunding step, not the money itself.

## Workflow

    POST /v1/1-push-and-go     Idempotency-Key: <master>   {"amount_cents": 100}
      -> gates / $1 caps / recorded ACH consent / Chase ••9804 binding check
      -> real balance read on Meg's authorized account (short = refused, nothing written)
      -> durable Postgres record (master key + derived pull/push keys)
      -> ONE authorized ACH pull (Plaid Transfer debit, pull key)   = PULL_PENDING

    POST /v1/injections/<master>/advance    {"sweep_reference": "..."}
      -> settlement evidence read + sweep reference recorded ONLY
         (the API never seeds and never pushes)

    Background worker (authoritative seeder, default OFF), one locked cycle:
      -> durable leased claim -> settlement poll, read-only
         (pending = backoff; returned = PULL_RETURNED, never seeded)
      -> settled + sweep reference + real Mercury balance + Chase ••9804 recheck
      -> ONE justified seed record                                    = SEEDED
      -> existing master/push gates on: ONE direct push (push key)    = SUBMITTED

    With LEDGER_ORCHESTRATION on (default OFF), the worker drives the
    sweep itself between settlement and seeding -- see next section:
      -> Ledger balance read: settled amount AVAILABLE in Plaid Ledger
      -> sweep gate on: ONE Ledger withdrawal (sweep key) to the
         Ledger's funding account; status tracked read-only to settled
      -> sweep id becomes the seed's sweep reference, with the Ledger
         balance evidence and sweep id/status in the justification

## Authoritative seeder, justified

Assumption: **"justified" means every seed is justified by settled
provider evidence and carries an audit justification record; no manual
or unbacked seeding.**

Only the worker can seed: there is no seed endpoint, `Injector.seed()`
refuses, and `insert_seed` is called from `injector/worker.py` alone
(a test enforces this). Exactly once per master key (the seeds table's
primary key), only from a settled pull + recorded sweep reference +
real Mercury available balance covering the amount. The justification
record carries master/derived keys, provider transfer id, amount,
settled status and timestamp (provider's if exposed, otherwise when
settlement was observed), sweep reference, balance evidence, reason
code `SETTLED_ACH_PULL_SWEEP_AND_BALANCE_CONFIRMED` and a hash of all
of it. Seeding records that real settled money is present; it does not
create money. UNKNOWN blocks the whole worker; replay/restart never
duplicates a seed, pull or push; leased claims, exponential backoff,
graceful stop, `GET /v1/worker/status`.

Gates: `WORKER_ENABLED` and `SEEDER_ENABLED`, both default false and
separate from the injector/pull/push gates. Worker on + seeder off
only polls read-only. The worker runs in-process in the web service by
default (no extra paid service); `worker_main.py` is a separate-process
entrypoint, and render.yaml carries a commented worker template only --
a separate Render background worker is an additional paid service, not
free, and needs its own cost approval.

Honest sweep step: a settled Plaid debit sits in Plaid Ledger, which is
not Mercury money. Two paths exist: the manual one above (`advance`
records a sweep reference made outside this code) and the Ledger
orchestration stage below (the worker drives the sweep through the
documented Plaid Ledger API). Either way the worker still rechecks
Mercury's real available balance before seeding and pushing, so the
push can never go out short or on Ledger paper.

## Ledger orchestration (default OFF)

Meg's direction: "Gamitin mo ang ledger orchestration" -- the Plaid
Ledger is the orchestrated settlement stage, driven by the same
authoritative worker, in `injector/ledger.py`. Verified against
Plaid's official API reference (Dec 2026): "API - Plaid Ledger"
(plaid.com/docs/api/products/transfer/ledger/) and "API - Reading
Transfers" (.../reading-transfers/).

Stage diagram (per master key, inside the worker's locked cycle):

    pull SETTLED (provider evidence)
      -> POST /transfer/ledger/get        Ledger balance read:
         settled amount must be in balance.available (pending = hold)
      -> POST /transfer/ledger/withdraw   ONE withdrawal, only if the
         sweep gate is on; sweep idempotency key derived from the
         master key; network ach | same-day-ach; lands in the funding
         account associated with the Ledger
      -> POST /transfer/sweep/get         status tracked read-only:
         pending/posted = keep waiting; settled = complete;
         returned/failed = never seed, never push
      -> Mercury available balance recheck (real money, covers amount)
      -> ONE justified seed: justification now also carries the Ledger
         available-balance evidence + observation time and the sweep
         id/status; the sweep id is the seed's sweep reference
      -> existing push stage, unchanged

Gates, both new and default false: `LEDGER_ORCHESTRATION_ENABLED`
(the stage runs at all) and `LEDGER_SWEEP_ENABLED` (the stage may make
the one withdrawal write). Orchestration on + sweep off = read-only
Ledger tracking only: balances are recorded on the operation, nothing
is written, nothing seeds from the stage. Orchestration off = behavior
exactly as before, including the manual `advance` sweep-reference
path. Ambiguous withdrawal outcome (timeout/409/429/5xx/malformed) =
blocking `UNKNOWN`, stage `ledger_sweep`, worker-wide, never blindly
resent (the derived sweep key makes even a manual recovery replay the
same Plaid operation); definite 4xx = `REJECTED`. Host-only settings:
`PLAID_LEDGER_ID` (blank = Plaid default ledger),
`PLAID_SWEEP_FUNDING_ACCOUNT_ID` (blank = the funding account
associated with the Ledger), `PLAID_LEDGER_WITHDRAW_NETWORK`.

What is automated vs what remains a host/Dashboard prerequisite --
the docs are explicit that there is NO API for these:
- The sweep destination (funding account) is created/linked in the
  Plaid Dashboard (Accounts page) and associated with the Ledger
  there. The withdraw call can only select an existing
  `funding_account_id` or omit it to use the Ledger's associated one.
- Plaid Ledger access itself is requested via the Dashboard / account
  manager.
- Whether Mercury accepts the sweep as its inbound funding (i.e. that
  the Ledger's funding account IS Meg's Mercury account, or sweeps
  land in an account that funds Mercury) still needs verification in
  the sandbox proof -- code cannot prove it.
- Ledger is Plaid's settlement balance: a settled debit is Ledger
  evidence, not Mercury money. Funds reach Mercury only when the
  withdrawal sweep actually lands in the Mercury account, which is
  why the Mercury real-balance recheck still gates every seed.

Ambiguous write outcome (timeout/network/409/429/5xx/malformed success,
or a crash mid-write) = blocking `UNKNOWN` with its stage (`pull` or
`push`): never blindly resent, new commands blocked, manual recovery
only from provider dashboard/support evidence
(`POST /v1/injections/{key}/recover`). Definite rejections are recorded
as `REJECTED`. Push method is host-only and explicit (`ach` or `rtp`),
no fallback; Chase ••9804 had ACH on file when last checked, RTP routing
unconfirmed.

## Double-entry ledger + orchestration (default OFF)

Meg's direction (2026-12-28): "Gumawa ka ng ledger -- yung
double-layer ledger, at i-orchestrate mo. Para doon nanggagaling
yung pondo. Siguraduhin mo lang doon manggaling ang pondo. Wala
akong idedeposito." Built in `injector/double_entry/` (the name is
`double_entry`, not `ledger`, because `injector/ledger.py` is the
Plaid Ledger client above). This is Blaze's OWN bookkeeping ledger
-- not Plaid's, not any provider's.

The rule, in Meg's terms: **the ledger is the origin of funds
inside Blaze, and Meg deposits nothing.** There is NO deposit or
prefunding step anywhere in this design -- no account, state, flow,
or code path requires Meg (or anyone) to deposit or pre-fund
anything. Pool funding postings originate on the Blaze side only:
the opening/equity posting, and settled-evidence replenishment
postings (a settled pull replenishes the pool; the worker's
existing standard applies -- settled evidence, once per master
key). Every movement inside Blaze begins as a ledger posting.

Model: a proper double-entry journal (`journal.py`). Every entry
has at least two postings against the chart below, total debits ==
total credits (integer cents), or it is refused and nothing is
stored. Entry ids derive from the master idempotency key + posting
type (`core.derive_key`), so a replay returns the original entry
and the same key + type with different postings is a 409. Entries
form a SHA-256 hash chain (each hash covers the entry plus the
previous entry's hash; `verify_chain()` detects any later edit).
The journal is append-only: corrections are new REVERSING entries,
never edits or deletes. Balances are always derived by summing
postings -- no balance is stored as a mutable number. A posting
that would take the pool negative is refused unless
`LEDGER_ALLOW_OVERDRAFT` is explicitly set (default false).

Chart of accounts (`accounts.py`; real-world identifiers stay
host-config only, as everywhere in this codebase):

    blaze_pool           asset      the source of funds inside Blaze
    injection_clearing   asset      per-injection sub-ledger (by master key)
    rail_settlement      asset      per-rail sub-ledger (by rail name)
    destination_payable  liability  what Blaze owes onward to Chase ••9804
    fees                 liability  fees payable
    equity_opening       equity     Blaze-side origin of the pool

Orchestration (`orchestrator.py`): the lifecycle is ledger state
transitions + postings only; rail execution is an injected
dependency (the existing rails are untouched, and no rail is wired
in by default). Per master key, amount A, optional fee F:

    authorize     RESERVED      reserve:  Dr clearing[A] / Cr pool[A]
    begin_pull    PULL_PENDING  (injected rail pull, derived pull key)
    mark_settled  SETTLED       settled:  Dr rail_settlement A + Dr pool A /
                        (settled evidence     Cr clearing A + Cr destination_payable A
                         required)           -- the settled pull replenishes the pool
    begin_push    PUSH_PENDING -> PUSHED
                                pushed:   Dr destination_payable A /
                                          Cr rail_settlement (A - F) + Cr fees F
                                          -- the destination payable is cleared
    complete      COMPLETED     (state only; the books already balance)

A full cycle nets the pool to zero: the pool is the working source
inside Blaze and settled pulls replenish it. Failures follow the
codebase's semantics: a definite provider rejection posts the
reversing entries (settlement_reversal, then reserve_reversal) and
lands FAILED with every balance back where it started; an ambiguous
outcome lands UNKNOWN with NOTHING unwound and nothing resent --
manual recovery only, exactly like the injector core.

Gates, all new and default false: `LEDGER_ENABLED` (the ledger
master gate), `LEDGER_ORCHESTRATOR_ENABLED` (the orchestrator may
drive lifecycles; distinct from the Plaid stage's
`LEDGER_ORCHESTRATION_ENABLED`), `LEDGER_ALLOW_OVERDRAFT`. With
the gates off, nothing in the existing injector changes: no module
imports this package, no entry is written, no state exists.
Persistence follows the existing store style: the journal writes
through the same append/list/last methods on both store classes
(a `journal_entries` table in Postgres), and each stored entry is
mirrored into the existing audit trail (`ledger_entry_posted`,
detail = the entry's hash).

Honest scope: this ledger records and orchestrates Blaze-side
funds -- it is the bookkeeping origin of every movement inside
Blaze, and the orchestrator's state machine is what drives an
injection from reserve to completion. A journal posting is not
bank money and does not move any: external movement still settles
over an approved rail / bank leg (an approved provider rail, or the
ODFI leg the Nacha module stages files for), and the existing
gates, caps, and settled-evidence rules still govern every real
movement, unchanged.

## Dwolla alternative pull rail (default OFF)

Plaid Transfer is not available to sole proprietorships in Plaid's
onboarding flow, so the pull stage has a second, selectable provider:
**Plaid Auth + Dwolla** (`PULL_PROVIDER=dwolla`, client in
`injector/dwolla.py`). The documented examination behind this choice
is in the Blaze goal files (`rails-no-deposit-examination.md`): of
the rails examined, Dwolla is the compliant alternative that supports
sole proprietorships with no beneficial-owner blocker and a
self-serve sandbox. Everything downstream of the pull -- settlement
evidence, the authoritative worker, the justified seed, the Mercury
push to Chase ••9804 -- is unchanged. Only the pull stage differs:

    POST /v1/1-push-and-go     (same command, same master key)
      -> gates: DWOLLA_ENABLED + DWOLLA_PULL_ENABLED (both default
         false) instead of the Plaid Transfer gates; same $1 caps,
         recorded ACH consent, Chase ••9804 binding check
      -> NO pre-pull balance check: Dwolla cannot read the external
         account's balance (see honest limits)
      -> ONE Dwolla transfer (pull key as Dwolla's Idempotency-Key
         header): Meg's bank funding source -> her Dwolla balance.
         Dwolla ORIGINATES the ACH debit itself; Meg never deposits
         or prefunds anything -- the balance is a pass-through
         settlement stage funded by the pull itself   = PULL_PENDING
      -> status tracked read-only: pending -> processed (Dwolla waits
         out the common return window, ~3-4 business days standard
         ACH) = settled evidence; failed/cancelled = PULL_RETURNED,
         never seeded or pushed

    Background worker, Dwolla stage (replaces the Ledger stage for
    Dwolla records; the write is gated by DWOLLA_PULL_ENABLED):
      -> Dwolla balance read: processed amount must show in the
         balance funding source (a pending debit is not in it)
      -> ONE Dwolla transfer (credit key derived from the master
         key): Dwolla balance -> the external funding source holding
         Meg's Mercury account details (ACH credit, ~1-2 business
         days); status tracked read-only to processed
      -> the credit transfer id becomes the seed's sweep reference;
         the justification also carries the Dwolla balance evidence
         and the credit id/status
      -> real Mercury available balance recheck -> ONE justified
         seed -> the existing push, unchanged

Failure semantics are identical to the Plaid legs: definite 4xx =
`REJECTED`; timeout/409/429/5xx/malformed success on a write =
blocking `UNKNOWN` (stage `pull` or `dwolla_credit`), never blindly
resent -- the derived Idempotency-Key makes even a manual recovery
replay the same Dwolla operation. Host-only settings: `DWOLLA_KEY`,
`DWOLLA_SECRET`, `DWOLLA_ENV` (default `sandbox`),
`DWOLLA_CUSTOMER_ID`, `DWOLLA_FUNDING_SOURCE_ID` (the bank funding
source created at enrollment) or `DWOLLA_PLAID_PROCESSOR_TOKEN`
(create that source from a Plaid Auth processor token instead),
`DWOLLA_BALANCE_FUNDING_SOURCE_ID` (blank = resolved read-only from
the Customer's funding sources), `DWOLLA_MERCURY_FUNDING_SOURCE_ID`.

What is automated vs what remains Meg's / enrollment:
- Automated here: OAuth token, funding-source creation from a Plaid
  processor token, the debit, status tracking, the balance read, the
  credit to the Mercury funding source, and all worker stages.
- Meg's steps, outside this code: the Dwolla account signup itself
  (sandbox is self-serve and free, email only; production onboarding
  is sales/contract-led per the examination, with no published
  timeline and no published pricing), creating and verifying her
  Business Verified Customer (Dwolla supports
  `businessType: soleProprietorship` with no Controller or
  beneficial-owner collection and an optional EIN), linking the
  Mercury account as an external funding source, and the Plaid side:
  enabling the Dwolla integration in the Plaid Dashboard and
  connecting her bank through Link so a processor token can be
  minted (that uses Plaid **Auth** -- the product already in the
  production request under Plaid review -- not Transfer).

Honest limits:
- No pre-pull balance check exists on this rail (Dwolla cannot read
  the external account's balance), so an underfunded debit is only
  known when it returns failed -- the operation then ends
  PULL_RETURNED and nothing seeds or pushes. The seed still requires
  the processed credit plus a real Mercury balance, as on every rail.
- End to end is slower than the Plaid Ledger model: ~3-4 business
  days for the debit plus ~1-2 for the credit (~4-6 total) before
  the Mercury push. The debit delay is itself the return-window
  wait, which strengthens the settled-evidence standard.
- A Dwolla "processed" credit is Dwolla's evidence the ACH credit
  was sent, not proof it landed in Mercury -- which is why the
  Mercury real-balance recheck still gates every seed.
- In the Dwolla sandbox, ACH transfers do not clear on a schedule;
  the sandbox dashboard's "Process bank transfers" control advances
  them to `processed` during the proof.

## Straddle alternative pull rail (default OFF)

A third selectable pull provider: **Quiltt + Straddle**
(`PULL_PROVIDER=straddle`, client in `injector/straddle.py`).
Quiltt links and verifies Meg's bank account and issues a Straddle
processor token; Straddle's Bridge API turns that token into a
PAYKEY -- the reusable token binding her verified identity to her
bank account -- and Straddle originates both charges (pull) and
payouts (push) on that paykey. Straddle expressly supports sole
proprietors, needs no prefunding or minimum balance, and its sandbox
is self-serve. Everything downstream of the pull -- the authoritative
worker, the justified seed, the push to Chase ••9804 -- is unchanged.
Only the pull stage and its settlement evidence differ:

    POST /v1/1-push-and-go     (same command, same master key)
      -> gates: STRADDLE_ENABLED + STRADDLE_PULL_ENABLED (both
         default false) instead of the Plaid Transfer gates; same
         $1 caps, recorded ACH consent, Chase ••9804 binding check
      -> NO pre-pull balance check: Straddle cannot read the bank
         account's balance before a charge (see honest limits)
      -> ONE Straddle charge (pull key as Straddle's Idempotency-Key
         header AND as the charge's external_id) on Meg's own
         host-configured paykey. Straddle ORIGINATES the ACH debit
         itself; Meg never deposits or prefunds anything
         = PULL_PENDING
      -> status tracked read-only: created -> scheduled -> pending
         -> paid = the debit funded; failed / reversed / cancelled
         = PULL_RETURNED, never seeded or pushed

    Background worker, Straddle stage (replaces the Ledger/Dwolla
    stage for Straddle records; READ-ONLY -- Straddle generates the
    funding event itself, so the stage has no write):
      -> funding-event evidence: the charge_deposit funding event
         the charge itself references (funding_ids), reconciled by
         listing the event's payments and confirming this charge is
         inside it; a bundled deposit for other charges is never
         accepted as evidence
      -> the funding event id becomes the seed's sweep reference;
         the justification also carries the funding event id/status
      -> real Mercury available balance recheck (Straddle settles
         charges to Mercury, its linked funding account) -> ONE
         justified seed -> the existing push, unchanged -- or, with
         ASSIGNED_ACCOUNT_ENABLED on, the assigned-account push: ONE
         Straddle payout on the same paykey token binding

Failure semantics are identical to the other legs: definite 4xx =
`REJECTED`; timeout/409/429/5xx/malformed success on a write =
blocking `UNKNOWN` (stage `pull` or `push`), never blindly resent --
the derived Idempotency-Key plus external_id make even a manual
recovery replay the same Straddle operation. Host-only settings:
`STRADDLE_API_KEY`, `STRADDLE_ENV` (default `sandbox`),
`STRADDLE_CUSTOMER_ID` (Meg's own Straddle Customer),
`STRADDLE_PAYKEY` (the paykey TOKEN value -- a host-only secret; the
store holds only the paykey id), `STRADDLE_CONSENT_TYPE` (default
`internet`), `STRADDLE_DEVICE_IP` (blank = not sent).

What is automated vs what remains Meg's / enrollment:
- Automated here: customer creation, Bridge sessions, paykey
  creation from a Quiltt (or Plaid) processor token, the charge,
  status tracking, funding-event reconciliation, and all worker
  stages.
- Meg's steps, outside this code: the Straddle account signup and
  production business verification (she enters EIN/identity details
  herself on Straddle's page), enabling the Straddle integration in
  her Quiltt account, linking her Chase account through Quiltt
  Connector so a processor token can be minted, setting Mercury as
  Straddle's linked funding account, and placing the sandbox/
  production API key and the paykey token in host settings herself.

Honest limits:
- No pre-pull balance check exists on this rail, so an underfunded
  debit is only known when the charge fails -- the operation then
  ends PULL_RETURNED and nothing seeds or pushes. The seed still
  requires the paid funding event plus a real Mercury balance, as
  on every rail.
- A Straddle "paid" charge can still reverse afterwards (a return
  after funding); that is exactly why the charge status alone never
  seeds -- the funding event plus the Mercury balance recheck gate
  every seed.
- Funding events bundle a day's payments into one ACH transfer to
  Mercury; the reconciliation step (this charge must be inside the
  event's payment list) is what ties the deposit to this operation.
- Production requires Straddle's business verification and
  approval; the sandbox account and keys prove the integration only.

## Assigned account push (default OFF)

Meg's settled push design, in her terms: **an assigned account is
created, and the rail token bound to that assigned account is what
pushes the money.** Gate `ASSIGNED_ACCOUNT_ENABLED` (default false);
while it is off, the push leg is the Mercury push exactly as before.

- One assigned account per rail, stored as identifiers only
  (`assigned_accounts`: provider, provider customer/account id,
  funding-source id, status, timestamps). For Dwolla it is the
  TubeForge Digital Verified Customer plus its funding source; for
  Plaid it is the authorized linked account slot. Creation goes
  through the provider client interface (`Injector.create_assigned_account`,
  gated, enrollment payload operator-supplied -- no business or
  personal data in code).
- The rail token lives ONLY in host config: Dwolla key/secret (the
  client fetches, caches and refreshes the OAuth token) or Plaid's
  access token. Token values are never hardcoded, logged, stored or
  returned; `/health` exposes only `assigned_account_configured` and
  `assigned_account_enabled` (booleans).
- With the gate on, the push leg runs ONLY through the assigned
  account's token binding (`injector/assigned.py`), on a SEEDED
  record only -- settled pool funds, after the worker's justified
  seed; pull, Ledger, sweep and seeder logic are unchanged. The
  executor refuses (clear error, no provider write) with no assigned
  account, an inactive one, no token binding, a gate off, or an
  amount over the per-transfer cap. The provider write carries the
  stable push key derived from the master key: one master key, at
  most one push; a replay returns the original record. Definite 4xx
  = REJECTED; ambiguous = UNKNOWN (stage `push`), never resent.
  There is no silent fallback to the Mercury push while the gate is
  on -- a refusal holds the seeded operation for recovery.

## Nacha origination via moov-io/ach + achgateway (default OFF)

The file-building half of ACH origination, with no money-movement
vendor in it. Two open-source components from the moov-io project,
both under the **Apache License 2.0** -- this is Moov's open-source
code, self-hosted; it is NOT Moov Financial's hosted platform, takes
no Moov account or API keys, and by itself moves no money:

- **moov-io/ach** (https://github.com/moov-io/ach) -- the Nacha file
  reader/writer/validator, run as its official HTTP service (Docker
  image `moov/ach`; `docker-compose.nacha.yml` runs it locally).
  `injector/nacha/client.py` uses its documented API
  (`POST /files/{id}`, `GET /files/{id}/validate`,
  `GET /files/{id}/contents`); the server recalculates the batch and
  file control records, so no totals are hand-computed here.
- **moov-io/achgateway** (https://github.com/moov-io/achgateway) --
  the event-driven gateway that merges staged files and uploads
  them to an ODFI over SFTP on the ODFI's cutoff schedule, and
  downloads return files. This build implements only the staging
  side of that handoff; it contains no SFTP client and uploads
  nothing.

What the module does (`injector/nacha/`, gate `NACHA_ENABLED`,
default false): for one injection it composes ONE Nacha file with
two batches -- a debit batch (service class 225) for the pull leg
against Meg's own authorized account and a credit batch (220) for
the push leg to Chase ••9804 -- has moov-ach build and validate it,
renders the 94-character-record file, records its SHA-256 in the
audit trail (`nacha_file_staged`, the same `injection_audit` log the
other rails use), and stages it into `NACHA_OUTBOUND_DIR` for an
achgateway-style uploader. Generation is keyed by the master
idempotency key: the file id and trace numbers derive from it, a
repeat call returns the original record and builds nothing new, and
the same key with a different amount is refused. A staged file is
inert: **only an ODFI submitting it to the ACH network moves
money.**

Configuration is host-only env (none in code; intentionally not
added to `render.yaml` by this change): `NACHA_ENABLED`,
`NACHA_TEST_MODE` (fixtures-only local proofs, public test values),
`MOOV_ACH_BASE_URL`, `NACHA_COMPANY_NAME`, `NACHA_COMPANY_ID`,
`NACHA_ODFI_ROUTING`, `NACHA_ODFI_NAME`, `NACHA_ORIGIN_ID`,
`NACHA_SEC_CODE` (explicit, never defaulted -- it records how the
debit was authorized), `NACHA_ENTRY_DESCRIPTION`,
`NACHA_OUTBOUND_DIR`, the pull/push leg routing + account + type +
name (`NACHA_PULL_*`, `NACHA_PUSH_*`; account numbers are host-only
secrets, never logged or returned), and the achgateway SFTP surface
(`NACHA_GATEWAY_SFTP_HOST` / `_USERNAME` / `_REMOTE_DIR`, blank =
no upload destination configured).

**What is still required before any live use -- external, not
code:** an ACH origination agreement with an ODFI (a bank, or a
bank-sponsored originator) that accepts Nacha file uploads, the
ODFI's SFTP endpoint and cutoff schedule for achgateway, the
ODFI-assigned origin identification, and recorded Nacha
authorization for the debit leg -- then the same exact go-live
approval as every other rail. Until an ODFI exists, `NACHA_ENABLED`
stays off and this module generates nothing live.

## Push-only mode (default OFF)

Meg's settled design (2026-12-28): the injector is **taga-tulak,
hindi taga-hatak** — it pushes only, and never pulls. The switch is
one host-only env flag, `PUSH_ONLY_MODE` (default `false`). With it
off, every behavior in this codebase is exactly as before. With it
on:

- **No pull is ever initiated.** The core command
  (`POST /v1/1-push-and-go`, which starts a pull) refuses with
  `push_only_mode` before any record is created or any provider is
  called, and the double-entry ledger orchestrator's `authorize()`
  and `begin_pull()` refuse the same way, before any provider call
  or journal posting. No new operation can enter the pull lifecycle.
- **The worker executes only the push leg.** It never polls a pull
  and never seeds in this mode; a claimed record is pushed only if
  it already carries a justified seed from before the mode was
  enabled, and every other record is held untouched.
- **The push runs only against settled funds.** Settlement arrives
  by a rail/account's own settlement — Blaze does not pull it in —
  and is recorded in the double-entry ledger through the existing
  evidence-gated replenishment posting
  (`Ledger.record_replenishment`, settled evidence required, once
  per master key). The ledger orchestrator's
  `execute_settled_push()` is then the injector's only action: one
  push to Chase ••9804 through the injected rail, idempotency-keyed
  and audit-hashed, with the usual UNKNOWN semantics (an ambiguous
  outcome is never resent). A push larger than the settled pool
  balance derived from the journal is refused
  (`insufficient_settled_balance`) before anything is posted or
  called.
- **Nacha files are credit-only.** Composition produces only the
  220 credit batch (the push to Chase ••9804); composing a debit
  (225) batch in this mode is refused, and the pull leg's bank
  details are neither required nor read.

The mode is visible in `GET /health` (`push_only_mode`) and in
`GET /v1/worker/status`. Every other gate still applies and still
defaults off: the ledger and orchestrator gates must be on for the
push-only push to run at all, and enabling this mode is itself a
go-live step that needs Meg's exact approval, like every other
gate.

## Hyperswitch payout rail (default OFF)

[Hyperswitch](https://github.com/juspay/hyperswitch) is Juspay's
open-source (Apache License 2.0) payments orchestrator — the #1
pick of the 2026-12-28 open-source/open-API payment sweep because
it is fully self-hostable, API-first with idempotency and webhooks,
and has a genuine Payouts API to bank destinations.
`injector/hyperswitch/` drives that API from Blaze:

- **Flow.** In push-only mode, the ledger orchestrator's settled
  push routes through the Hyperswitch rail adapter:
  orchestrator → `HyperswitchRailAdapter.push()` →
  `POST /payouts/create` (with `confirm: true` +
  `auto_fulfill: true`, which collapse Hyperswitch's documented
  create → confirm → fulfill lifecycle into one call) → status
  tracked by `GET /payouts/{payout_id}`, with Hyperswitch webhook
  events (`payout_*`) routed into that same authoritative GET —
  a webhook is a notification, never evidence. Hyperswitch routes
  the payout through whichever payout provider account is
  connected inside it; the provider settles to the destination.
- **Destination.** Chase ••9804 is referenced ONLY by a
  `payout_token` held in Hyperswitch's vault
  (`HYPERSWITCH_DESTINATION_TOKEN`) plus a label
  (`HYPERSWITCH_DESTINATION_LABEL`). No bank account or routing
  number exists in this codebase for this rail.
- **Idempotency.** One payout per master key: the service replays
  the original record with no new HTTP call, and the
  `Idempotency-Key` header sent to Hyperswitch derives
  deterministically from the master key (`core.derive_key`), so a
  cold restart replays the same Hyperswitch operation. A definite
  rejection lands the operation FAILED; an ambiguous outcome
  (timeout / 5xx / malformed success) lands UNKNOWN and is never
  resent — Hyperswitch's own retry guidance is the same: retrieve
  the payout, never create a new one for the same operation.
- **Status mapping.** `success` → SUCCEEDED;
  `failed` / `cancelled` / `expired` / `not_permitted` /
  `reversed` → FAILED; every lifecycle state in between
  (`requires_*`, `initiated`, `pending`, `processing`) → PENDING.

Gates and env (all host-only, all default off/blank):
`HYPERSWITCH_ENABLED` (rail master gate) and
`HYPERSWITCH_PUSH_ENABLED` (write gate) — while either is false,
every entry point refuses before any HTTP call;
`HYPERSWITCH_BASE_URL` (a self-hosted instance, or
`https://sandbox.hyperswitch.io` for sandbox),
`HYPERSWITCH_API_KEY`, `HYPERSWITCH_PROFILE_ID` (optional),
`HYPERSWITCH_CUSTOMER_ID` (optional; the customer that owns the
destination token), `HYPERSWITCH_DESTINATION_TOKEN`. The gates
are visible in `GET /health` (`hyperswitch_enabled`,
`hyperswitch_push_enabled`, `hyperswitch_configured`).

**Sandbox setup** (proof environment only; see
`~/workspace/hyperswitch-sandbox/` for the runnable setup):
stand up Hyperswitch Community from its official Docker Compose,
create a merchant account and an api key in its dashboard/admin
API, connect a TEST payout connector, create a customer and a
payout token for a TEST destination, then point the env above at
the local instance with those test credentials and run one
end-to-end payout through Blaze's adapter with the gates on in
that environment only.

**Standing note.** Hyperswitch orchestrates payouts; it does not
hold or originate funds. Connecting a REAL payout provider
account inside Hyperswitch (a Wise / Stripe / Adyen-class account
in Meg's name) is a separate, later decision for Meg — until she
makes it, both gates stay off and this rail makes no calls.

## Parallel push design (default OFF)

Meg's design instruction (2026-12-28): make the push design
PARALLEL so no single blocked rail can stop the machine from
running. The router (`injector/push_router/`) is the push path for
the ledger orchestrator's settled push when `PUSH_ONLY_MODE` and
`PUSH_ROUTER_ENABLED` are both on; with the router gate off, the
previous single-rail behavior is unchanged.

```
settled pool balance (double-entry ledger)
  -> parallel push router (one push, one master idempotency key)
       [ Straddle | Moov | Plaid | Hyperswitch connectors | Nacha/ODFI ]
  -> Chase ••9804
```

Every push-capable rail that exists in this codebase registers
with its gates, its host-config readiness (evaluated with NO
network call), the transfer methods it can actually execute, and
its per-transfer limits. For one settled push:

- Rails are tried in `PUSH_RAIL_ORDER` (blank = `straddle, moov,
  plaid, hyperswitch, nacha`).
- A rail that is not ready, whose amount limits do not fit the
  push, or that does not offer the configured
  `PUSH_PREFERRED_METHOD` (default `fastest`) is **skipped** —
  recorded in the audit trail — and never blocks the push.
- A **definite** failure (a refusal/decline before or at
  submission) falls through to the next ready rail.
- An **ambiguous** outcome (UNKNOWN: the submission state is
  unclear) **stops everything**. No other rail fires for that key;
  the record lands UNKNOWN for manual recovery. Parallel NEVER
  creates a double send.
- The first success wins. The transfer record stores the carrying
  rail (`carried_by`), the executed method (`method`), and the
  rail-reported effective/settlement date (`effective_date`) when
  the rail reports one — a slower settlement is recorded as the
  date the rail gave, never presented as instant. Method choice is
  real where the rail supports it: Moov's adapter rebuilds its
  client with the chosen `MOOV_PUSH_METHOD` value, so the recorded
  method is the method that executed.
- If no rail can take the push, one refusal (`no_ready_rail`,
  503) lists every rail and why it was skipped, raised before any
  provider call. If every ready rail declined, the push lands
  FAILED with nothing posted, as a single-rail definite failure
  does today.

**Status refresh.** `PushRouter.refresh_carried_records()` extends
the codebase's status-refresh pattern to router-carried records:
for each non-final record whose carrying rail offers a status read
(Hyperswitch, Moov), the rail is queried once and the transition is
applied to the record exactly once; a record that reached a final
status is never re-queried, and UNKNOWN records are never queried
(manual recovery only). The journal is append-only and is never
rewritten by a refresh: a payout learned to have FAILED after
acceptance is flagged on the record (`refresh_failed`) and in the
audit trail for manual recovery.

**Visibility.** `GET /health` and `GET /v1/worker/status` report
`push_router_enabled`, the routing order, the preferred method,
and the per-rail readiness table (`push_rails`: rail, enabled,
configured, ready, reason) — computed from config/store state
only, never a provider call.

Gates (all default OFF): `PUSH_ROUTER_ENABLED`, plus
`PUSH_RAIL_ORDER` and `PUSH_PREFERRED_METHOD` (plain settings, not
gates). The router changes only WHICH rail a settled push rides;
it moves no money by itself, and every rail behind it keeps its
own gates.

## API
- `GET /health` (no auth; gates/caps only)
- `POST /v1/1-push-and-go` (Bearer operator token + Idempotency-Key header,
  amount only, rate-limited 10/min/IP)
- `GET /v1/injections/{master_key}`
- `POST /v1/injections/{master_key}/advance` · `.../recover`
- `GET /v1/worker/status` (no seed endpoint exists)

Secrets/IDs/consent reference are host-only env (see .env.example
names); none in code. If Mercury does not expose a recipient last4, the
host-bound recipient ID is the binding and must be verified as ••9804
at go-live.

## Tests (mock only, socket-guarded)
`python3 -m unittest discover -s tests -v` — gates default off,
end-to-end with replay at each stage (pending, settled, submitted),
insufficient authorized account (nothing pulled or pushed), returned
pull never pushes, settled-but-short / push-gate-off holds, wrong
recipient and caps before any pull, UNKNOWN pull/push blocking and
recovery, derived leg keys in both provider calls, worker/seeder
gates, justified seed exactly once across restart, returned/no-sweep/
short never seeds, manual seed refused and only worker.py seeds,
UNKNOWN blocking, cycle lock, lease/backoff, status/graceful stop,
and a local HTTP mock-provider integration (one debit, one justified
seed, one push, replays write nothing). Ledger orchestration adds:
new gates default off, orchestration off = old behavior with the
Ledger never touched, orchestration on + sweep off = read-only
tracking (no write, no seed), Ledger balance short = no sweep/no
seed, sweep initiated exactly once across replay/restart with the
derived sweep key, sweep failed/returned never seeds or pushes,
sweep settled + Mercury covers = justified seed carrying the Ledger
evidence (hash verified), withdrawal UNKNOWN blocks the worker and
is never resent, definite 4xx = REJECTED, and the Ledger client
against the documented endpoints only. The double-entry ledger
adds: chart contents (including that no deposit/prefunding account
exists), balanced-entry enforcement (unbalanced, unknown-account,
and malformed postings refused with nothing stored), hash-chain
integrity and tamper detection, idempotent posting (replay returns
the original; same key + type with different postings = 409),
derived balances, pool-overdraft refusal (and the explicit
overdraft flag), settled-evidence-gated replenishment, a
store-backed journal with its audit mirror, gate-off no-op
behavior, the full reserve -> settled -> pushed -> completed
lifecycle with per-stage balances (pool replenished at settle,
destination payable cleared at push, net-zero pool over a cycle),
a fee posting, definite pull/push failures unwound by reversing
entries only, and an ambiguous pull landing UNKNOWN with nothing
unwound or resent. 19 tests. The Dwolla rail adds: new
gates default off and the command refused while they are off, token
fetch (a token failure is a pre-write Refusal, never UNKNOWN),
funding-source creation from a Plaid processor token, debit
initiation carrying the derived pull Idempotency-Key, replay with
no second debit, credit UNKNOWN blocking the worker and never
resent, definite 4xx = REJECTED, a failed/cancelled debit and a
failed credit never seeding or pushing, Dwolla balance short = no
credit/no seed, credit gate off = read-only tracking, and one
end-to-end mock worker cycle (debit processed -> credit processed
-> justified seed carrying the Dwolla evidence, hash verified ->
one push). The assigned-account push adds: gate default off and
/health exposing only the two booleans, creation through the mock
provider (refused with the gate off or without a token binding),
Dwolla OAuth token fetch/cache/refresh against a mock transport,
Plaid assigned-account bind as a read-only verification and its
credit push carrying the derived push key, a push executed through
the assigned binding with the Mercury push untouched, refusals with
no assigned account / no token binding / gates off / over cap (zero
provider writes), replay with no second push, ambiguous push ->
UNKNOWN never resent, definite 4xx -> REJECTED, gate off = the
Mercury push path unchanged, and a Dwolla end-to-end mock cycle
(debit -> credit -> seed -> assigned push). The Straddle rail adds:
new gates default off and the command refused while they are off,
cap refusal before any write, charge creation carrying the derived
pull Idempotency-Key (header and external_id) with integer-cent
amounts, replay with no second charge, pull UNKNOWN blocking and
never resent, definite 4xx = REJECTED, a failed/reversed/cancelled
charge never seeding or pushing, no funding event yet = no seed, a
failed funding event never seeding or pushing, funding-evidence
reconciliation (a deposit event not containing this charge is not
evidence), customer/Bridge-session/paykey-from-Quiltt-token client
calls, the assigned-account payout through the paykey binding with
the Mercury push untouched, and one end-to-end mock worker cycle
(charge paid -> funding event paid -> justified seed carrying the
Straddle evidence, hash verified -> one push). The Nacha module
adds: gates default off with every host field blank and /health
exposing only the two booleans, live generation refused while the
gate is off or the config is incomplete (zero HTTP calls), fixture
generation refused without NACHA_TEST_MODE, the composed file's
structure (debit batch 225 / credit batch 220, checking and savings
transaction codes, RDFI/check-digit split, deterministic file id and
trace numbers per master key), bad-input refusals (amount, SEC code,
routing, date), a mocked moov-ach flow that builds, validates and
stages the golden Nacha file with its SHA-256 in the audit trail,
idempotent regeneration (no second build), the server's
"already exists" treated as the same file, a validation failure
staging nothing, malformed contents refused, and the achgateway
upload plan refused until an SFTP destination is configured. 206
tests.

## Go-live inputs (each its own exact approval)
Plaid Transfer production ACH-debit approval and sandbox proof, Link
enrollment of Meg's own account with recorded Nacha consent, host-only
credentials/IDs/SEC class, Mercury Send Money token + IP whitelist,
Ledger sweep procedure, deployment and cost, then Meg's exact approval
naming gates, caps, amount and idempotency key. For the Dwolla rail
instead: Meg's own Dwolla sandbox signup and sandbox proof, the
sales-led Dwolla production agreement, Plaid Auth production approval
(already in the submitted request), the Dwolla integration enabled in
the Plaid Dashboard, host-only Dwolla credentials/IDs, then the same
exact go-live approval. For the Straddle rail instead: Meg's Straddle
sandbox proof, Straddle production business verification (Meg enters
her details herself), the Straddle integration enabled in her Quiltt
account, Mercury set as Straddle's linked funding account, host-only
Straddle API key / Customer id / paykey token, then the same exact
go-live approval. For the Nacha module instead: an ODFI origination
agreement (bank or bank-sponsored originator) accepting Nacha file
uploads, the ODFI's SFTP endpoint/cutoffs for moov-io/achgateway,
the ODFI-assigned origin identification, recorded Nacha
authorization for the debit leg, host-only Nacha config, then the
same exact go-live approval. Intended later transfer
remains $2,000 exact to Chase ••9804 with a $2,500 cap only by that
later approval; confirm received-amount vs total debit first.
