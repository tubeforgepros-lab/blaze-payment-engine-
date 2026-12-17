# 1 Push and Go — no prefunding, idempotency-key driven, end to end

One command does the whole operation. Meg never funds Mercury manually:
the system pulls her own authorized money itself by ACH, waits for
settlement evidence, then makes one direct push to her Chase ••9804.
A default-off background worker is the authoritative seeder (below);
no aggregator, pool or cron.

Defaults shipped: **all gates OFF** (`DIRECT_INJECTOR_ENABLED`,
`ACH_PULL_ENABLED`, `PUSH_ENABLED`, `WORKER_ENABLED`,
`SEEDER_ENABLED` all false), $1 (100 cents)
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
not Mercury money, and no verified Ledger-withdrawal API is used here.
The Ledger -> Mercury sweep happens outside this code; `advance` records
its reference and still rechecks Mercury's real available balance
before pushing, so the push can never go out short or on Ledger paper.

Ambiguous write outcome (timeout/network/409/429/5xx/malformed success,
or a crash mid-write) = blocking `UNKNOWN` with its stage (`pull` or
`push`): never blindly resent, new commands blocked, manual recovery
only from provider dashboard/support evidence
(`POST /v1/injections/{key}/recover`). Definite rejections are recorded
as `REJECTED`. Push method is host-only and explicit (`ach` or `rtp`),
no fallback; Chase ••9804 had ACH on file when last checked, RTP routing
unconfirmed.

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
seed, one push, replays write nothing). 17 tests.

## Go-live inputs (each its own exact approval)
Plaid Transfer production ACH-debit approval and sandbox proof, Link
enrollment of Meg's own account with recorded Nacha consent, host-only
credentials/IDs/SEC class, Mercury Send Money token + IP whitelist,
Ledger sweep procedure, deployment and cost, then Meg's exact approval
naming gates, caps, amount and idempotency key. Intended later transfer
remains $2,000 exact to Chase ••9804 with a $2,500 cap only by that
later approval; confirm received-amount vs total debit first.
